//! The spending question of a media task, asked again once routing has chosen the
//! key that pays for one of its jobs.

use std::sync::Arc;

use async_trait::async_trait;
use colliculus_core::{
    budget::{Budget, Hold},
    jobs::KeyCheck,
};
use cortexkit_role_budget::VerdictRequest;
use cortexkit_role_media::errors::{Failure, RefusalClass};
use tokio::sync::Mutex;

use super::{
    codes::Code,
    store::{Task, Tasks},
    verdict::Answer,
};

pub(super) struct TaskKeyCheck {
    budget: Budget,
    tasks: Tasks,
    actions: Arc<Mutex<()>>,
    task_id: String,
    /// The task's question, exactly as it was asked. It is repeated under the same
    /// id, because a new one would ask the person for a second approval.
    request: VerdictRequest,
}

impl TaskKeyCheck {
    pub fn new(
        budget: Budget,
        tasks: Tasks,
        actions: Arc<Mutex<()>>,
        task: &Task,
    ) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            budget,
            tasks,
            actions,
            task_id: task.id.clone(),
            request: task.verdict_request.clone()?,
        }))
    }

    /// If no other limit applies, the owner places the hold only now. The task gets
    /// it, and releases it when it ends.
    async fn keep(&self, hold_id: Hold, expires_at_ms: Option<u64>) -> Result<(), Code> {
        // Released by being dropped if the job is stopped here or the task is over.
        let reservation = self.budget.reservation(Some(hold_id.clone()));
        let _action = self.actions.lock().await;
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
    async fn check_until(
        &self,
        credential_id: &str,
        until: tokio::time::Instant,
    ) -> Result<bool, Failure> {
        if self.request.credential_id.as_deref() == Some(credential_id) {
            return Ok(false);
        }
        let mut request = self.request.clone().with_credential_id(credential_id);
        request.hold_id = None;
        let hold = self
            .tasks
            .get(&self.task_id)
            .map_err(|code| code.failure(RefusalClass::Transient))?
            .and_then(|task| task.hold_id);
        let expected_owner = hold.as_ref().map(|hold| hold.owner.as_str());
        let answer = Answer::from(
            self.budget
                .media_verdict_until(request, expected_owner, until)
                .await,
        );
        let kept = match answer {
            Answer::Allow(Some(hold), expires_at_ms) => self.keep(hold, expires_at_ms).await,
            Answer::Allow(..) => Ok(()),
            Answer::Fail(Code::SpendingUnsettled) => {
                // This question reuses the task's request ID: the task releases any hold it
                // already knows, and a new hold from a lost reply expires at the Tracker.
                return Err(Code::SpendingUnsettled.failure(RefusalClass::Transient));
            }
            Answer::Fail(code) => return Err(code.failure(RefusalClass::Permanent)),
            Answer::Wait { .. } | Answer::Unknown => Err(Code::SpendCheckUnavailable),
        };
        // Nothing of a Fonso's order is sent without an answer. The task makes this
        // job again after a pause, for as long as it has time.
        kept.map_err(|_| Code::SpendCheckUnavailable.failure(RefusalClass::Transient))?;
        Ok(true)
    }
}
