//! The spending question of a media task, asked again once routing has chosen the
//! key that pays for one of its jobs.

use std::sync::Arc;

use async_trait::async_trait;
use colliculus_core::{
    budget::{Budget, Hold, OwnedId, ReleaseUse, Unanswered},
    jobs::KeyCheck,
    routing::other_key::KeyRefusal,
};
use cortexkit_role_budget::VerdictRequest;
use cortexkit_role_media::errors::{Failure, RefusalClass};

use super::{
    codes::Code,
    gates::TaskGates,
    store::{Task, Tasks},
    verdict::Answer,
};

pub(super) struct TaskKeyCheck {
    budget: Budget,
    tasks: Tasks,
    gates: TaskGates,
    task_id: String,
    /// Keep the original question id so choosing a key won't ask the person
    /// for a second approval.
    request: VerdictRequest,
}

impl TaskKeyCheck {
    pub fn new(budget: Budget, tasks: Tasks, gates: TaskGates, task: &Task) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            budget,
            tasks,
            gates,
            task_id: task.id.clone(),
            request: task.verdict_question()?,
        }))
    }

    /// If no other limit applies, the owner places the hold only now. The task gets
    /// it, and releases it when it ends.
    async fn keep(&self, hold_id: Hold, expires_at_ms: Option<u64>) -> Result<(), Code> {
        // A repeat may return the task's existing hold, shared with another job.
        let reservation = self
            .budget
            .reservation(Some(hold_id.clone()), ReleaseUse::MayHaveBeenSent);
        let _action = self.gates.lock(&self.task_id).await;
        let current = self.tasks.get(&self.task_id)?;
        if let Some(task) = current
            .as_ref()
            .filter(|task| task.hold_id.as_ref() == Some(&hold_id))
        {
            reservation.commit();
            // If the task ended while routing chose a key, its cleanup already
            // owns this hold. Do not send the job or release it twice.
            return if task.status.terminal() {
                Err(Code::TaskUnavailable)
            } else {
                Ok(())
            };
        }
        let mut task = current
            .filter(|task| !task.status.terminal())
            .ok_or(Code::TaskUnavailable)?;
        task.hold_id = Some(hold_id);
        task.run.hold_expires_at_ms = expires_at_ms;
        if !self.tasks.save(&mut task)? {
            return Err(Code::TaskUnavailable);
        }
        reservation.commit();
        Ok(())
    }
}

#[async_trait]
impl KeyCheck for TaskKeyCheck {
    async fn check_paying_key_until(
        &self,
        credential_id: &str,
        until: tokio::time::Instant,
    ) -> Result<bool, KeyRefusal<Failure>> {
        if self.request.credential_id.as_deref() == Some(credential_id) {
            return Ok(false);
        }
        let mut request = self.request.clone().with_credential_id(credential_id);
        request.hold_id = None;
        let hold = self
            .tasks
            .get(&self.task_id)
            .map_err(|code| {
                KeyRefusal::terminal(code.failure(if code == Code::DiskFull {
                    RefusalClass::Permanent
                } else {
                    RefusalClass::Transient
                }))
            })?
            .and_then(|task| task.hold_id);
        let expected_owner = hold.as_ref().map(|hold| hold.owner.as_str());
        let answer = self
            .budget
            .media_verdict_until(request, expected_owner, until)
            .await;
        if matches!(answer, Err(Unanswered::OtherOwner)) {
            let failure = Code::SpendCheckUnavailable.failure(RefusalClass::Permanent);
            return Err(KeyRefusal::terminal(failure.with_detail(
                [("reason".into(), Unanswered::OtherOwner.reason().into())].into(),
            )));
        }
        let own_limit = answer
            .as_ref()
            .is_ok_and(|answer| answer.reply.verdict.is_own_key_limit(credential_id));
        match Answer::from(answer) {
            Answer::Allow(Some(hold), expires_at_ms) => {
                self.keep(hold, expires_at_ms).await.map_err(|code| {
                    KeyRefusal::terminal(if code == Code::DiskFull {
                        code.failure(RefusalClass::Permanent)
                    } else {
                        Code::SpendCheckUnavailable.failure(RefusalClass::Transient)
                    })
                })?
            }
            Answer::Allow(..) => {}
            Answer::Fail(Code::SpendingUnsettled) => {
                // This question reuses the task's request ID: the task releases any hold it
                // already knows, and a new hold from a lost reply expires at the Tracker.
                return Err(KeyRefusal::terminal(
                    Code::SpendingUnsettled.failure(RefusalClass::Transient),
                ));
            }
            Answer::Fail(code) => {
                return Err(KeyRefusal {
                    error: code.failure(RefusalClass::Permanent),
                    own_limit,
                })
            }
            Answer::Wait { owner, .. } => {
                // The person can only approve an order while it is waiting, not after it starts.
                let _ = self
                    .budget
                    .withdraw(&OwnedId {
                        owner,
                        id: self.request.request_id.clone(),
                    })
                    .await;
                return Err(KeyRefusal::terminal(
                    Code::SpendCheckUnavailable.failure(RefusalClass::Permanent),
                ));
            }
            Answer::Deferred(_) => {
                // The task can try the position again without having sent anything.
                return Err(KeyRefusal::terminal(
                    Code::SpendCheckUnavailable.failure(RefusalClass::Transient),
                ));
            }
        }
        Ok(true)
    }
}
