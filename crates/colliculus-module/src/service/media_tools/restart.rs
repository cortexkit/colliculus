use std::{
    collections::HashMap,
    sync::{atomic::Ordering, MutexGuard},
};

use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    jobs::{CancelRequest, JobStatus},
};
use tokio::time::{timeout_at, Instant};
use uuid::Uuid;

use super::{
    admission::{MediaTools, PEER_BOUND, RETENTION_MS},
    codes::Code,
    delivery,
    runner::RunLane,
    store::{PositionOutcome, Status, Task, Unreadable},
    verdict,
};
use crate::catalog::{UNCHECKED_REASON, WITHDRAWN_REASON};
use colliculus_core::{
    jobs::{is_unsent, TOOL_PRINCIPAL},
    usage::trials::SWITCHED_OFF_REASON,
};

const SYNC_RETRY_MS: u64 = 30_000;
const STEP_RETRY_MS: u64 = 5_000;
/// How often a task with a job under way is looked at although nobody announced
/// the job's end.
const LOOK_MS: u64 = 5_000;

/// What a running task waits for, kept in memory because a restart ends its jobs.
pub(super) struct Look {
    jobs: Vec<Uuid>,
    at_ms: u64,
}

/// When a task has to be looked at next, as far as that must survive a restart.
/// `None` means that only the end of its job moves it on.
pub(super) fn due_ms(task: &Task) -> Option<u64> {
    let run = &task.run;
    match task.status {
        Status::Checking | Status::Aborted | Status::Unresolved => Some(
            run.next_cleanup_at_ms
                .unwrap_or_default()
                .min(run.reconcile_until_ms.unwrap_or(u64::MAX)),
        ),
        Status::WaitingApproval => Some(verdict::due(task)),
        Status::Accepted | Status::Running => {
            if run.cancel_decided || run.gone {
                Some(0)
            } else if run.awaiting_job {
                None
            } else {
                Some(run.next_run_at_ms.unwrap_or_default())
            }
        }
        Status::Succeeded | Status::Failed | Status::Cancelled => match task.settled_at_ms {
            Some(settled) => Some(settled.saturating_add(RETENTION_MS)),
            None => delivery::release_due(task)
                .into_iter()
                .chain(delivery::withdraw_due(task))
                .chain(delivery::due(task))
                .min(),
        },
    }
}

pub(super) enum Child {
    Recorded,
    Unsubmitted,
    Live(String),
    Done(String),
    /// The job failed before anything was sent, for a reason that passes. It may be
    /// made again after this many ms.
    Unsent {
        code: Code,
        wait_ms: u64,
    },
    Outcome(PositionOutcome),
}

fn failed(failure: &Failure) -> Child {
    let reason = failure
        .detail
        .as_ref()
        .and_then(|detail| detail.get("reason"));
    let code = match (failure.code.as_str(), reason.map(String::as_str)) {
        ("module_restarted", _) => Code::Interrupted,
        ("engine_unavailable", Some(SWITCHED_OFF_REASON)) => Code::EngineSwitchedOff,
        ("engine_unavailable", Some(WITHDRAWN_REASON)) => Code::CatalogWithdrawn,
        ("engine_unavailable", Some(UNCHECKED_REASON)) => Code::CatalogUnchecked,
        (code, _) => [
            Code::PriceChanged,
            Code::PriceUnknown,
            Code::CatalogWithdrawn,
            Code::CatalogUnchecked,
            Code::EngineUnavailable,
            Code::DeadlineExceeded,
        ]
        .into_iter()
        .find(|known| known.as_str() == code)
        .unwrap_or(Code::EngineFailed),
    };
    // A withdrawn catalog is final for a job. A task waits until it is back.
    let passes = failure.class == RefusalClass::Transient || code == Code::CatalogWithdrawn;
    if is_unsent(failure) && passes {
        let named = failure.retry_after_ms.unwrap_or_default();
        Child::Unsent {
            code,
            wait_ms: named.max(STEP_RETRY_MS),
        }
    } else {
        Child::Outcome(PositionOutcome::Failed(code))
    }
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
                    _ => status.failure.map_or(
                        Child::Outcome(PositionOutcome::Failed(Code::EngineFailed)),
                        |failure| failed(&failure),
                    ),
                })
            })
            .collect()
    }

    /// Whether one of these jobs has ended, or is gone.
    fn any_ended(&self, jobs: &[Uuid]) -> Result<bool, Code> {
        for job in jobs {
            let found = self
                .jobs
                .lookup_tool_job(*job)
                .map_err(|_| Code::TaskUnavailable)?;
            if !found.is_some_and(|(_, answer)| {
                matches!(answer.status, JobStatus::Queued | JobStatus::Running)
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl MediaTools {
    pub(in crate::service) async fn recover(&self) -> Result<(), Code> {
        let _gate = self.actions.lock().await;
        let now = self.clock.now_ms();
        let mut rows = self.tasks.all()?;
        if self.tasks.unfinished_is_void()? {
            // A failure here fails the start: nothing may go on as if it were new.
            // A task that was already stopped sends nothing, and its cancellation wins.
            for task in rows.iter_mut().filter(|task| {
                !task.status.terminal() && !task.run.cancel_decided && !task.run.gone
            }) {
                self.interrupt(task, now).await?;
            }
        }
        let need_sync = rows.iter().any(|task| task.open_attempted);
        for mut task in rows {
            if let Err(code) = self.recover_task(&mut task, now).await {
                self.step_failed(&task.id, code).await;
                if task.status == Status::Running {
                    // Left as it was, it may wait for a job of the last process.
                    self.look_later(&task.id, Vec::new());
                }
            }
        }
        if self.lane.is_some() && need_sync {
            self.sync_recovered().await?;
        }
        for mut task in self
            .tasks
            .all()?
            .into_iter()
            .filter(|task| !task.status.visible() && due_ms(task).is_some_and(|due| due <= now))
        {
            if let Err(code) = self.clean_internal(&mut task).await {
                self.step_failed(&task.id, code).await;
            }
        }
        Ok(())
    }

    /// End a task that another copy of this store may have finished and paid for.
    /// Its approval may be used up as well, so nobody is asked again either.
    /// Results that are already here are still handed on, which costs nothing.
    async fn interrupt(&self, task: &mut Task, now: u64) -> Result<(), Code> {
        if let Some(lane) = self.lane.as_ref().filter(|_| task.run.checked.is_some()) {
            self.stop_jobs(lane, task).await?;
            for (index, child) in lane.children(task)?.into_iter().enumerate() {
                if !matches!(child, Child::Recorded | Child::Done(_)) {
                    let interrupted = PositionOutcome::Failed(Code::Interrupted);
                    self.record_outcome(task, index, interrupted).await?;
                }
            }
            // Nothing is left that could be sent. The task goes on until its
            // results are delivered, and then ends as after any restart.
            task.input = None;
            task.run.next_run_at_ms = None;
            return self.save_task(task);
        }
        if task.status.visible() {
            let ended = self
                .end_task(task, Status::Failed, Some(Code::Interrupted))
                .await?;
            return ended.then_some(()).ok_or(Code::TaskUnavailable);
        }
        // The agent was never told about this task, so there is no end to report.
        // If the spending check never answered, it may still have asked the person
        // for approval, and that request is taken back.
        task.run.withdraw_card |= task.run.reconcile_until_ms.take().is_some();
        if task.status != Status::Aborted {
            task.end(Status::Aborted, None, now);
        }
        self.save_task(task)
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
                    self.stop_jobs(lane, task).await?;
                }
            }
            // Its jobs are over now. A wait for routing or for a delivery goes on.
            task.run.awaiting_job = false;
            self.save_task(task)?;
        }
        Ok(())
    }

    /// End the jobs that a process before this one left under way.
    async fn stop_jobs(&self, lane: &RunLane, task: &mut Task) -> Result<(), Code> {
        for (index, child) in lane.children(task)?.into_iter().enumerate() {
            if let Child::Live(id) = child {
                lane.managed
                    .cancel(TOOL_PRINCIPAL, CancelRequest::new(id))
                    .await
                    .map_err(|error| match error.detail.class {
                        RefusalClass::Transient => Code::TaskUnavailable,
                        _ => Code::Interrupted,
                    })?;
                let interrupted = PositionOutcome::Failed(Code::Interrupted);
                self.record_outcome(task, index, interrupted).await?;
            }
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

    fn looks(&self) -> MutexGuard<'_, HashMap<String, Look>> {
        self.looks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Look at the task when one of these jobs ends, or after a while.
    pub(super) fn look_later(&self, id: &str, jobs: Vec<Uuid>) {
        let at_ms = self.clock.now_ms().saturating_add(LOOK_MS);
        self.looks().insert(id.to_owned(), Look { jobs, at_ms });
    }

    pub(super) fn forget_look(&self, id: &str) {
        self.looks().remove(id);
    }

    fn holds(&self) -> MutexGuard<'_, HashMap<String, u64>> {
        self.step_retries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Leave the task alone until then, whatever its row says.
    pub(super) fn hold_off(&self, id: &str, until_ms: u64) {
        self.holds().insert(id.to_owned(), until_ms);
    }

    fn held_until(&self, id: &str) -> u64 {
        self.holds().get(id).copied().unwrap_or_default()
    }

    /// The tasks that wait for a job, with the time to look at each: now, if its
    /// job has ended.
    fn look_times(&self) -> Vec<(String, u64)> {
        self.looks()
            .iter()
            .map(|(id, look)| {
                // If the lane can't say, the task is looked at, and that look deals
                // with the error. It must not stop the timer of all the others.
                let ended = self
                    .lane
                    .as_ref()
                    .is_some_and(|lane| lane.any_ended(&look.jobs).unwrap_or(true));
                (id.clone(), if ended { 0 } else { look.at_ms })
            })
            .collect()
    }

    /// The clock was set back. All times that are kept lie ahead by as much, so
    /// each unfinished task is looked at now and finds its next time anew.
    pub(in crate::service) fn look_at_all(&self) -> Result<(), Code> {
        let unfinished = self.tasks.all()?;
        self.engines_from_ms
            .fetch_min(self.clock.now_ms(), Ordering::Relaxed);
        self.holds().clear();
        let mut looks = self.looks();
        looks.clear();
        for task in unfinished.into_iter().filter(|t| !t.status.terminal()) {
            let jobs = Vec::new();
            looks.insert(task.id, Look { jobs, at_ms: 0 });
        }
        Ok(())
    }

    /// Completes when a job of some task has ended since the last call. The
    /// caller then asks for the next timer again.
    pub(in crate::service) async fn job_ended(&self) {
        match &self.lane {
            Some(lane) => lane.jobs.tool_job_ended().await,
            None => std::future::pending().await,
        }
    }

    pub(in crate::service) fn next_timer(&self) -> Result<Option<u64>, Code> {
        let sync = *self
            .next_sync_at_ms
            .lock()
            .map_err(|_| Code::TaskUnavailable)?;
        let looks = self.look_times();
        Ok(self
            .tasks
            .next_due(|id| self.held_until(id))?
            .into_iter()
            .chain(
                looks
                    .iter()
                    .map(|(id, due)| (*due).max(self.held_until(id))),
            )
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
        let mut due = self.tasks.due(now)?;
        for (id, at_ms) in self.look_times() {
            if at_ms <= now && !due.contains(&id) {
                due.push(id);
            }
        }
        for id in due {
            if self.held_until(&id) > now {
                continue;
            }
            self.holds().remove(&id);
            if let Err(code) = self.step(&id, now).await {
                let _action = self.actions.lock().await;
                self.step_failed(&id, code).await;
            }
        }
        Ok(())
    }

    async fn step(&self, id: &str, now: u64) -> Result<(), Code> {
        let action = self.actions.lock().await;
        let mut current = match self.tasks.find(id)? {
            Some(Ok(task)) => task,
            Some(Err(Unreadable)) => {
                tracing::warn!(
                    task_id = id,
                    code = Code::TaskUnavailable.as_str(),
                    "media task record unreadable"
                );
                self.hold_off(id, u64::MAX);
                return Ok(());
            }
            None => {
                self.forget_look(id);
                return Ok(());
            }
        };
        let looked_for = self
            .look_times()
            .iter()
            .any(|(look, at_ms)| look == id && *at_ms <= now);
        if !matches!(current.status, Status::Accepted | Status::Running) {
            // Only a task that works waits for jobs. Any other would be due again
            // at once for as long as this program runs.
            self.forget_look(id);
        }
        if !looked_for && due_ms(&current).is_none_or(|due| due > now) {
            // Another version of this program saved the row without its time.
            return self.save_task(&mut current);
        }
        if current.status == Status::WaitingApproval {
            // Cancellation must be able to commit while a verdict is in flight.
            drop(action);
            return self.reask(&mut current).await;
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
        self.hold_off(id, self.clock.now_ms().saturating_add(STEP_RETRY_MS));
    }
}
