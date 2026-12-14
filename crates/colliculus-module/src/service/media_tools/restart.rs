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
            if task.status.terminal() && !task.effect_done() && now >= delivery::deadline(&task) {
                delivery::abandon(&mut task, "terminal_resend_expired");
                task.settle(now);
                self.save_task(&mut task)?;
            }
            if task.status == Status::Running {
                // The lane's startup already marks unfinished children
                // interrupted. Do not recover outputs or routes for stopped tasks.
                if !task.run.cancel_decided && !task.run.gone {
                    if let Some(lane) = &self.lane {
                        for (index, child) in lane.children(&task)?.into_iter().enumerate() {
                            if let Child::Live(id) = child {
                                lane.managed
                                    .cancel(TOOL_PRINCIPAL, CancelRequest::new(id))
                                    .await
                                    .map_err(|_| Code::TaskUnavailable)?;
                                self.record_outcome(
                                    &mut task,
                                    index,
                                    PositionOutcome::Failed(Code::Interrupted),
                                )?;
                            }
                        }
                    }
                }
                task.run.next_run_at_ms = None;
                self.save_task(&mut task)?;
            }
        }
        if self.lane.is_some() && need_sync {
            self.sync_recovered().await?;
        }
        for task in self
            .tasks
            .all()?
            .into_iter()
            .filter(|task| !task.status.visible())
        {
            self.clean_internal(task).await;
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
        match task.status {
            Status::WaitingApproval => Some(verdict::due(task)),
            Status::Accepted | Status::Running if self.lane.is_some() => {
                Some(task.run.next_run_at_ms.unwrap_or_default())
            }
            _ => task
                .settled_at_ms
                .map(|ms| ms.saturating_add(RETENTION_MS))
                .or_else(|| {
                    if task.status.terminal() && self.lane.is_some() {
                        delivery::due(task)
                    } else {
                        None
                    }
                }),
        }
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
            if task.status == Status::WaitingApproval {
                let mut task = task;
                // Cancellation must be able to commit while a verdict is in flight.
                self.reask(&mut task).await?;
                continue;
            }
            let _action = self.actions.lock().await;
            let Some(mut task) = self.tasks.get(&task.id)? else {
                continue;
            };
            if task
                .settled_at_ms
                .is_some_and(|ms| ms.saturating_add(RETENTION_MS) <= now)
            {
                self.tasks.delete(&task)?;
            } else if task.status.terminal() {
                self.settle_terminal(&mut task).await?;
            } else {
                self.advance(task).await?;
            }
        }
        Ok(())
    }
}
