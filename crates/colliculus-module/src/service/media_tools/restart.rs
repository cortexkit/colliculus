use std::{
    collections::{HashMap, HashSet},
    sync::{atomic::Ordering, Arc, MutexGuard},
};

use cortexkit_role_media::{
    errors::{Failure, Refusal, RefusalClass},
    jobs::{CancelRequest, JobStatus},
};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use tokio::time::{timeout_at, Instant};
use uuid::Uuid;

use super::{
    admission::{MediaTools, PEER_BOUND, RETENTION_MS},
    codes::Code,
    delivery,
    runner::RunLane,
    scope::ReportRoute,
    store::{PositionOutcome, Status, Task, Unreadable},
    verdict,
};
use crate::{
    attempt::outcome::is_timed_out,
    catalog::{UNCHECKED_REASON, WITHDRAWN_REASON},
    routing::ScopedRoutingHandle,
};
use colliculus_core::{
    jobs::{is_not_started, is_unsent, ToolCall, TOOL_PRINCIPAL},
    store::Void,
    usage::trials::SWITCHED_OFF_REASON,
};

const SYNC_RETRY_MS: u64 = 30_000;
const STEP_RETRY_MS: u64 = 5_000;
/// How often a task with a job under way is looked at although nobody announced
/// the job's end.
const LOOK_MS: u64 = 5_000;
const MAX_STEPS: usize = 4;

type TimerWork<'a> = BoxFuture<'a, Result<Option<String>, Code>>;

/// Owns the unfinished work for one driver (or one manual timer drain). Dropping
/// it also drops the steps, so none can write to the store after shutdown.
pub(in crate::service) struct MediaTimer<'a> {
    tools: &'a MediaTools,
    work: FuturesUnordered<TimerWork<'a>>,
    running: HashSet<String>,
    syncing: bool,
    driver: Option<tokio::sync::MutexGuard<'a, ()>>,
}

impl MediaTimer<'_> {
    pub(in crate::service) async fn schedule(&mut self, now: u64) -> Result<Option<u64>, Code> {
        let tools = self.tools;
        // A manual drain and the live driver must not run overlapping steps.
        // Don't keep ownership while the driver sleeps with no work in flight.
        if self.driver.is_none() {
            self.driver = Some(tools.timer_driver.lock().await);
        }
        let mut next = None;
        if !self.syncing {
            let sync = tools.next_sync()?;
            if sync.is_some_and(|due| due <= now) {
                self.syncing = true;
                self.work.push(
                    async move {
                        tools.sync_recovered().await?;
                        Ok(None)
                    }
                    .boxed(),
                );
            } else {
                next = sync;
            }
        }

        if self.running.len() < MAX_STEPS {
            let mut next_step = tools.next_step(&self.running)?;
            if next_step.is_some_and(|due| due <= now) {
                let due = tools.due_steps(now, &self.running)?;
                for (_, id) in due.into_iter().take(MAX_STEPS - self.running.len()) {
                    self.running.insert(id.clone());
                    self.work.push(
                        async move {
                            tools.run_step(&id, now).await;
                            Ok(Some(id))
                        }
                        .boxed(),
                    );
                }
                next_step = if self.running.len() == MAX_STEPS {
                    None
                } else {
                    tools.next_step(&self.running)?
                };
            }
            next = next.into_iter().chain(next_step).min();
        }
        if !self.has_work() {
            self.driver = None;
        }
        Ok(next)
    }

    pub(in crate::service) fn has_work(&self) -> bool {
        !self.work.is_empty()
    }

    pub(in crate::service) async fn complete(&mut self) -> Result<(), Code> {
        match self.work.next().await.transpose()? {
            Some(Some(id)) => {
                self.running.remove(&id);
            }
            Some(None) => self.syncing = false,
            None => {}
        }
        Ok(())
    }
}

/// What a running task waits for, kept in memory because a start looks at every task
/// anew.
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
    Diagnosed(Code, super::store::FailureContext),
}

pub(super) fn failed(failure: &Failure) -> Child {
    let detail = |name: &str| {
        let detail = failure.detail.as_ref()?;
        detail.get(name).map(String::as_str)
    };
    let reason = detail("reason");
    match (failure.code.as_str(), reason) {
        ("spend_check_unavailable", Some("other_owner")) => {
            return Child::Diagnosed(
                Code::SpendCheckUnavailable,
                super::store::FailureContext::BudgetOwnerChanged,
            );
        }
        ("attempt_accounting_failed", _) if is_unsent(failure) => {
            return Child::Outcome(PositionOutcome::Failed(Code::EngineFailed));
        }
        ("attempt_accounting_failed", Some("disk_full")) => {
            return Child::Diagnosed(
                Code::ResultNotSaved,
                super::store::FailureContext::ResultDiskFull,
            );
        }
        ("attempt_accounting_failed", _) => {
            return Child::Outcome(PositionOutcome::Failed(Code::ResultNotSaved));
        }
        _ => {}
    }
    let code = match (failure.code.as_str(), reason) {
        ("module_restarted", _) if is_not_started(failure) => Code::NotStarted,
        ("module_restarted", _) => Code::Interrupted,
        ("vendor_unavailable", reason) if is_timed_out(reason) => Code::TookTooLong,
        ("vendor_unavailable", Some("untrusted" | "expired" | "wrong_host")) => {
            Code::ConnectionUntrusted
        }
        ("vendor_unavailable", Some("proxy_unreachable")) => Code::ProxyUnreachable,
        ("vendor_unavailable", Some("proxy_refused")) => Code::ProxyRefused,
        ("vendor_unavailable", Some("proxy_wants_sign_in")) => Code::ProxyWantsSignIn,
        ("vendor_refused", _) if detail("provider_code") == Some("model_not_found") => {
            Code::ModelWithdrawn
        }
        ("vendor_refused", _) if detail("provider_code") == Some("unauthorized") => {
            Code::KeyRefused
        }
        ("engine_unavailable", Some("decommissioned")) => Code::ModelWithdrawn,
        ("credential_missing" | "credential_scope_mismatch", _) => Code::KeyRefused,
        ("credential_unavailable", _) if failure.class == RefusalClass::Permanent => {
            Code::KeyRefused
        }
        ("input_too_large", _) if detail("limit") == Some("max_duration_ms") => Code::TooLong,
        ("engine_unavailable", Some(SWITCHED_OFF_REASON)) => Code::EngineSwitchedOff,
        ("engine_unavailable", Some(WITHDRAWN_REASON)) => Code::CatalogWithdrawn,
        ("engine_unavailable", Some(UNCHECKED_REASON)) => Code::CatalogUnchecked,
        (code, _) => [
            Code::PriceChanged,
            Code::DiskFull,
            Code::PriceUnknown,
            Code::CatalogWithdrawn,
            Code::CatalogUnchecked,
            Code::EngineUnavailable,
            Code::DeadlineExceeded,
            Code::SpendCheckUnavailable,
            Code::SpendingUnsettled,
            Code::SpendLimitReached,
            Code::KeyLimitReached,
            Code::SpendUnsynced,
            Code::SpendRefused,
            Code::Declined,
            Code::NoCredit,
            Code::KeyRefused,
            Code::RateLimited,
            Code::ResultGone,
            Code::ProviderUnavailable,
            Code::TooLarge,
            Code::LanguageUnknown,
        ]
        .into_iter()
        .find(|known| known.as_str() == code)
        .unwrap_or(Code::EngineFailed),
    };
    // A withdrawn catalog is final for a job. A task waits until it is back.
    // The spending check has already waited; only a new order may retry it.
    let passes = (failure.class == RefusalClass::Transient && code != Code::SpendingUnsettled)
        || code == Code::CatalogWithdrawn;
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
                    .map_err(|error| Code::from_local_store(&error))?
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
    pub(in crate::service) async fn recover(&self) -> Result<(), Refusal> {
        let now = self.clock.now_ms();
        let mut rows = self.tasks.all().map_err(Code::startup_refusal)?;
        if let Some(void) = self
            .tasks
            .unfinished_is_void()
            .map_err(Code::startup_refusal)?
        {
            if void == Void::Elsewhere {
                self.restored_old_copy.store(true, Ordering::Release);
            }
            // A failure here fails the start: nothing may go on as if it were new.
            // A task that was already stopped sends nothing, and its cancellation wins.
            // One that its agent was never told about sends nothing either. It is cleaned
            // up as after any start, which also finds out about a hold that Spending
            // Tracker gave it without an answer coming through, and releases it.
            for task in rows.iter_mut().filter(|task| {
                task.status.visible()
                    && !task.status.terminal()
                    && !task.run.cancel_decided
                    && !task.run.gone
            }) {
                let _gate = self.gates.lock(&task.id).await;
                self.interrupt(task, void)
                    .await
                    .map_err(Code::startup_refusal)?;
            }
        }
        let need_sync = rows.iter().any(|task| task.open_attempted);
        for mut task in rows {
            let _gate = self.gates.lock(&task.id).await;
            if let Err(code) = self.recover_task(&mut task, now).await {
                self.step_failed(&task.id, code).await;
                if task.status == Status::Running {
                    // Left as it was, it may wait for a job of the last process.
                    self.look_later(&task.id, Vec::new());
                }
            }
        }
        if let Some(lane) = &self.lane {
            lane.jobs
                .end_unowned_tool_jobs()
                .await
                .map_err(|error| Code::from_local_store(&error).startup_refusal())?;
        }
        if self.lane.is_some() && need_sync {
            self.sync_recovered().await.map_err(Code::startup_refusal)?;
        }
        for mut task in self
            .tasks
            .all()
            .map_err(Code::startup_refusal)?
            .into_iter()
            .filter(|task| !task.status.visible() && due_ms(task).is_some_and(|due| due <= now))
        {
            let _gate = self.gates.lock(&task.id).await;
            if let Err(code) = self.clean_internal(&mut task).await {
                self.step_failed(&task.id, code).await;
            }
        }
        Ok(())
    }

    /// End what this task hasn't sent yet. Another copy of this store may have done and
    /// paid for it, or an older program may do so once the update is undone. The task's
    /// approval may be used up as well, so nobody is asked again either. Results that
    /// are already here, or that a provider is making, are still handed on, which costs
    /// nothing more.
    async fn interrupt(&self, task: &mut Task, void: Void) -> Result<(), Code> {
        let unsent = match void {
            Void::Updated => Code::NotStarted,
            Void::Elsewhere => Code::Interrupted,
        };
        if let Some(lane) = self.lane.as_ref().filter(|_| task.run.checked.is_some()) {
            for (index, child) in lane.children(task)?.into_iter().enumerate() {
                let outcome = match child {
                    Child::Recorded | Child::Done(_) | Child::Live(_) => continue,
                    Child::Unsubmitted | Child::Unsent { .. } => PositionOutcome::Failed(unsent),
                    Child::Outcome(outcome) => outcome,
                    Child::Diagnosed(code, context) => {
                        self.position_mut(task, index)?.failure_context = Some(context);
                        PositionOutcome::Failed(code)
                    }
                };
                self.record_outcome(task, index, outcome).await?;
            }
            // Nothing is left that could be sent. The task goes on until its
            // results are delivered, and then ends as after any restart.
            task.input = None;
            task.run.next_run_at_ms = None;
            return self.save_task(task);
        }
        let ended = self.end_task(task, Status::Failed, Some(unsent)).await?;
        ended.then_some(()).ok_or(Code::TaskUnavailable)
    }

    async fn recover_task(&self, task: &mut Task, now: u64) -> Result<(), Code> {
        if task.status.terminal() && !task.effect_done() && now >= delivery::deadline(task) {
            delivery::abandon(task, "terminal_resend_expired");
            task.settle(now);
            self.save_task(task)?;
        }
        if task.status == Status::Running {
            if let Some(lane) = &self.lane {
                self.take_up_jobs(lane, task).await?;
            }
            // Its next step finds out what it has to wait for.
            task.run.awaiting_job = false;
            self.save_task(task)?;
        }
        Ok(())
    }

    /// Go on with the jobs that providers accepted from a process before this one, and
    /// end the others that it left under way. The jobs of a task that was stopped go on
    /// too: its next step cancels them, and their provider is told if their attempt has
    /// begun by then.
    async fn take_up_jobs(&self, lane: &RunLane, task: &mut Task) -> Result<(), Code> {
        for (index, child) in lane.children(task)?.into_iter().enumerate() {
            let Child::Live(id) = child else { continue };
            let accepted = lane.jobs.accepted_tool_job(&id);
            if let Some(admission) = accepted.map_err(|_| Code::TaskUnavailable)? {
                let route = ReportRoute::new(self.peers.clone(), task, None);
                let router = ScopedRoutingHandle::for_accepted_job(
                    Arc::new(route),
                    self.clock.clone(),
                    &id,
                    &task.model,
                    admission.clone(),
                );
                let position = task.positions()[index].client_job_id;
                let call = ToolCall::new(position.to_string(), Arc::new(router))
                    .with_budget_request_id(task.id.clone());
                lane.jobs.take_up_tool_job(&id, Arc::new(call), &admission);
            } else if !task.run.cancel_decided && !task.run.gone {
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
        if self.checking.lock().unwrap().contains(id) {
            return u64::MAX;
        }
        self.holds().get(id).copied().unwrap_or_default()
    }

    /// The tasks that wait for a job, with the time to look at each: now, if its
    /// job has ended.
    fn look_times(&self) -> Vec<(String, u64)> {
        self.looks()
            .iter()
            .map(|(id, look)| (id.clone(), self.look_time(look)))
            .collect()
    }

    fn look_time(&self, look: &Look) -> u64 {
        // If the lane can't say, the task is looked at, and that look deals
        // with the error. It must not stop the timer of all the others.
        let ended = self
            .lane
            .as_ref()
            .is_some_and(|lane| lane.any_ended(&look.jobs).unwrap_or(true));
        if ended {
            0
        } else {
            look.at_ms
        }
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
        Ok(self
            .next_step(&HashSet::new())?
            .into_iter()
            .chain(self.next_sync()?)
            .min())
    }

    pub(in crate::service) fn timer(&self) -> MediaTimer<'_> {
        MediaTimer {
            tools: self,
            work: FuturesUnordered::new(),
            running: HashSet::new(),
            syncing: false,
            driver: None,
        }
    }

    fn next_sync(&self) -> Result<Option<u64>, Code> {
        self.next_sync_at_ms
            .lock()
            .map(|due| *due)
            .map_err(|_| Code::TaskUnavailable)
    }

    fn available_at(&self, id: &str, running: &HashSet<String>) -> Option<u64> {
        if running.contains(id) {
            return None;
        }
        let held = self.held_until(id);
        (held != u64::MAX).then_some(held)
    }

    fn next_step(&self, running: &HashSet<String>) -> Result<Option<u64>, Code> {
        let looks = self.look_times();
        Ok(self
            .tasks
            .next_due(|id| self.available_at(id, running))?
            .into_iter()
            .chain(
                looks
                    .iter()
                    .filter_map(|(id, due)| Some((*due).max(self.available_at(id, running)?))),
            )
            .min())
    }

    fn due_steps(&self, now: u64, running: &HashSet<String>) -> Result<Vec<(u64, String)>, Code> {
        let mut due = HashMap::new();
        let stored = self.tasks.due(now)?;
        let looks = self.look_times().into_iter().map(|(id, at)| (at, id));
        for (at, id) in stored.into_iter().chain(looks) {
            if let Some(at) = self.available_at(&id, running).map(|hold| at.max(hold)) {
                if at <= now {
                    due.entry(id)
                        .and_modify(|earliest: &mut u64| *earliest = (*earliest).min(at))
                        .or_insert(at);
                }
            }
        }
        let mut due: Vec<_> = due.into_iter().map(|(id, at)| (at, id)).collect();
        due.sort_unstable();
        Ok(due)
    }

    pub(in crate::service) async fn fire_timer(&self, now: u64) -> Result<(), Code> {
        let mut timer = self.timer();
        loop {
            timer.schedule(now).await?;
            if !timer.has_work() {
                return Ok(());
            }
            timer.complete().await?;
        }
    }

    async fn run_step(&self, id: &str, now: u64) {
        if let Err(code) = self.step(id, now).await {
            let _action = self.gates.lock(id).await;
            self.step_failed(id, code).await;
        }
    }

    async fn step(&self, id: &str, now: u64) -> Result<(), Code> {
        let action = self.gates.lock(id).await;
        if self.held_until(id) > now {
            return Ok(());
        }
        self.holds().remove(id);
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
            .looks()
            .get(id)
            .is_some_and(|look| self.look_time(look) <= now);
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

    // Called with the task's gate held. A local store error can prevent even saving a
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
