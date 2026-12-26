use cortexkit_role_media::jobs::{CancelRequest, JobStatus};
use tokio::time::{timeout_at, Instant};

use super::{
    admission::{MediaTools, PEER_BOUND, RETENTION_MS},
    codes::Code,
    delivery,
    runner::RunLane,
    store::{PositionOutcome, Status, Task},
    verdict,
};
use colliculus_core::jobs::TOOL_PRINCIPAL;

const SYNC_RETRY_MS: u64 = 30_000;
const STEP_RETRY_MS: u64 = 5_000;

pub(super) enum Child {
    Recorded,
    Unsubmitted,
    Live(String),
    Done(String),
    Outcome(PositionOutcome),
}

impl RunLane {
    pub(super) fn children(&self, task: &Task) -> Result<Vec<Child>, Code> {
        task.positions()
            .iter()
            .map(|pos| {
                if pos.outcome.is_some() {
                    return Ok(Child::Recorded);
                }
                let Some((id, status)) = self
                    .jobs
                    .lookup_tool_job(pos.client_job_id)
                    .map_err(|_| Code::TaskUnavailable)?
                else {
                    return Ok(Child::Unsubmitted);
                };
                Ok(match status.status {
                    JobStatus::Done => Child::Done(id),
                    JobStatus::Running | JobStatus::Queued => Child::Live(id),
                    JobStatus::Cancelled => Child::Outcome(PositionOutcome::Cancelled),
                    _ => Child::Outcome(PositionOutcome::Failed(
                        if status
                            .failure
                            .is_some_and(|failure| failure.code == "module_restarted")
                        {
                            Code::Interrupted
                        } else {
                            Code::EngineFailed
                        },
                    )),
                })
            })
            .collect()
    }
}

impl MediaTools {
    pub(in crate::service) async fn recover(&self) -> Result<(), Code> {
        let _gate = self.actions.lock().await;
        let now = self.clock.now_ms();
        let rows = self.tasks.all()?;
        let need_sync = rows.iter().any(|task| task.open_attempted);
        for mut task in rows {
            if let Err(code) = self.recover_task(&mut task, now).await {
                self.step_failed(&task.id, code).await;
            }
        }
        if self.lane.is_some() && need_sync {
            self.sync_recovered().await?;
        }
        for mut task in self.tasks.all()?.into_iter().filter(|task| {
            !task.status.visible() && self.task_due(task).is_some_and(|due| due <= now)
        }) {
            if let Err(code) = self.clean_internal(&mut task).await {
                self.step_failed(&task.id, code).await;
            }
        }
        Ok(())
    }

    async fn recover_task(&self, task: &mut Task, now: u64) -> Result<(), Code> {
        if task.status.terminal() && !task.effect_done() && now >= delivery::deadline(task) {
            delivery::abandon(task, "terminal_resend_expired");
            task.settle(now);
            self.save_task(task)?;
        }
        if task.status == Status::Running {
            // Lane startup marks unfinished children interrupted. Do not
            // recover outputs or routes for tasks that were already stopped.
            if !task.run.cancel_decided && !task.run.gone {
                if let Some(lane) = &self.lane {
                    for (index, child) in lane.children(task)?.into_iter().enumerate() {
                        if let Child::Live(id) = child {
                            lane.managed
                                .cancel(TOOL_PRINCIPAL, CancelRequest::new(id))
                                .await
                                .map_err(|error| {
                                    if error.detail.class
                                        == cortexkit_role_media::errors::RefusalClass::Transient
                                    {
                                        Code::TaskUnavailable
                                    } else {
                                        Code::Interrupted
                                    }
                                })?;
                            self.record_outcome(
                                task,
                                index,
                                PositionOutcome::Failed(Code::Interrupted),
                            )
                            .await?;
                        }
                    }
                }
            }
            task.run.next_run_at_ms = None;
            self.save_task(task)?;
        }
        Ok(())
    }

    async fn sync_recovered(&self) -> Result<(), Code> {
        // Sync has module-wide authority, even when no task has a live scope
        // left to carry it. Retry a lost startup sync even if the list is empty.
        let synced = if *self.synced.lock().await {
            true
        } else {
            let deadline = Instant::now() + PEER_BOUND;
            if let Ok(Ok(peer)) = timeout_at(deadline, self.peers.open_sync(PEER_BOUND)).await {
                self.sync(&*peer, deadline).await.is_ok()
            } else {
                false
            }
        };
        *self
            .next_sync_at_ms
            .lock()
            .map_err(|_| Code::TaskUnavailable)? =
            (!synced).then(|| self.clock.now_ms().saturating_add(SYNC_RETRY_MS));
        Ok(())
    }

    fn task_due(&self, task: &Task) -> Option<u64> {
        let due = match task.status {
            Status::Checking | Status::Aborted | Status::Unresolved => Some(
                task.run
                    .next_cleanup_at_ms
                    .unwrap_or_default()
                    .min(task.run.reconcile_until_ms.unwrap_or(u64::MAX)),
            ),
            Status::WaitingApproval => Some(verdict::due(task)),
            Status::Accepted | Status::Running if self.lane.is_some() => {
                Some(task.run.next_run_at_ms.unwrap_or_default())
            }
            status if status.terminal() => task
                .settled_at_ms
                .map(|ms| ms.saturating_add(RETENTION_MS))
                .or_else(|| {
                    delivery::release_due(task)
                        .into_iter()
                        .chain(delivery::withdraw_due(task))
                        .chain(self.lane.as_ref().and_then(|_| delivery::due(task)))
                        .min()
                }),
            _ => None,
        }?;
        let retry = self
            .step_retries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Some(due.max(retry.get(&task.id).copied().unwrap_or_default()))
    }

    pub(in crate::service) fn next_timer(&self) -> Result<Option<u64>, Code> {
        let sync = *self
            .next_sync_at_ms
            .lock()
            .map_err(|_| Code::TaskUnavailable)?;
        Ok(self
            .tasks
            .all()?
            .iter()
            .filter_map(|task| self.task_due(task))
            .chain(sync)
            .min())
    }

    pub(in crate::service) async fn fire_timer(&self, now: u64) -> Result<(), Code> {
        let _gate = self.reasks.lock().await;
        let sync_due = self
            .next_sync_at_ms
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .is_some_and(|due| due <= now);
        if sync_due {
            self.sync_recovered().await?;
        }
        for task in self.tasks.all()? {
            if self.task_due(&task).is_none_or(|due| due > now) {
                continue;
            }
            {
                let mut retry = self
                    .step_retries
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                retry.remove(&task.id);
            }
            if let Err(code) = self.step(&task, now).await {
                let _action = self.actions.lock().await;
                self.step_failed(&task.id, code).await;
            }
        }
        Ok(())
    }

    async fn step(&self, task: &Task, now: u64) -> Result<(), Code> {
        if task.status == Status::WaitingApproval {
            // Cancellation must be able to commit while a verdict is in flight.
            return self.reask(&mut task.clone()).await;
        }
        let _action = self.actions.lock().await;
        let Some(mut current) = self.tasks.get(&task.id)? else {
            return Ok(());
        };
        if self.task_due(&current).is_none_or(|due| due > now) {
            return Ok(());
        }
        if !current.status.visible() {
            self.clean_internal(&mut current).await
        } else if current
            .settled_at_ms
            .is_some_and(|ms| ms.saturating_add(RETENTION_MS) <= now)
        {
            self.tasks.delete(&current).map(|_| ())
        } else if current.status.terminal() {
            self.settle_terminal(&mut current).await
        } else {
            self.advance(current).await
        }
    }

    // Called with actions held. A local store error can prevent even saving a
    // delayed retry; keep that backoff in memory so the timer doesn't spin.
    async fn step_failed(&self, id: &str, code: Code) {
        tracing::warn!(task_id = id, code = code.as_str(), "media task step failed");
        if !code.retryable() {
            if let Ok(Some(mut task)) = self.tasks.get(id) {
                if task.status.visible()
                    && !task.status.terminal()
                    && self
                        .finish_task(&mut task, Status::Failed, Some(code))
                        .await
                        .is_ok()
                {
                    return;
                }
            }
        }
        self.step_retries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                id.to_owned(),
                self.clock.now_ms().saturating_add(STEP_RETRY_MS),
            );
    }
}
