use std::{
    collections::HashMap,
    iter::once,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use colliculus_core::{
    jobs::{EngineBinding, JobService, Jobs, SendCheck, ToolCall, ToolSubmission, TOOL_PRINCIPAL},
    objects::ObjectService,
    routing::{AdmissionWork, RoutingService},
};
use cortexkit_role_media::{
    bias::MediaPrivacy,
    errors::{Refusal, RefusalClass},
    jobs::JobInput,
};
use cortexkit_role_routing::{
    ops::ROUTE_SELECT,
    select_engine::Privacy,
    select_media::{check_answer, MediaRequirements, SelectMediaAnswer, SelectMediaRequest},
    wire::read_reply,
};
use serde_json::{json, Value};
use uuid::Uuid;

use super::{
    admission::{MediaTools, PEER_BOUND},
    codes::Code,
    key_check::TaskKeyCheck,
    pricing,
    restart::Child,
    scope::{peer_retry, ReportRoute, ScopeError},
    store::{Checked, Input, Position, PositionOutcome, Status, Task, UnfinishedTasks},
};
use crate::{
    catalog::TrustCheck,
    peers::{PeerError, PeerTransport, RoutingClient},
    routing::{ScopedRoutingHandle, ROUTE_UNAVAILABLE},
};
use tokio::time::{timeout, timeout_at};

/// A refusal can name a shorter wait than makes sense to schedule.
const RETRY_MIN_MS: u64 = 100;
const RETRY_MS: u64 = 5_000;
const RUN_MAX_MS: u64 = 24 * 60 * 60 * 1000;
/// How long the engines may take to be declared after a start.
const ENGINES_MS: u64 = 10 * 60 * 1000;
/// Time for the last request to reach the provider before the hold runs out.
const HOLD_MARGIN_MS: u64 = 60_000;
/// How long a finished result is offered at least after the first failed try.
const DELIVER_MIN_MS: u64 = 60 * 60 * 1000;

enum Submission {
    Sent,
    /// Nothing was sent. The same position is tried again after this many ms.
    Retry(u64),
    /// This position is over; the ones after it still get their try.
    Ended(PositionOutcome),
    /// Nothing more of the task can be sent.
    Stop(Code),
}

pub(in crate::service) struct RunLane {
    pub(super) jobs: Arc<Jobs>,
    pub(super) managed: Arc<dyn JobService>,
    pub(super) objects: Arc<dyn ObjectService>,
    /// The routing decision for a position whose job isn't accepted yet, by the
    /// job's client id. Routing counts one job per decision, so each position
    /// asks for its own and only a repeated try uses it again.
    selections: Mutex<HashMap<Uuid, Selected>>,
    /// Whether a scoped route that didn't describe itself was logged already.
    undescribed: AtomicBool,
}

impl RunLane {
    pub(in crate::service) fn new(
        jobs: Arc<Jobs>,
        managed: Arc<dyn JobService>,
        objects: Arc<dyn ObjectService>,
    ) -> Self {
        jobs.bind_readers(Arc::new(UnfinishedTasks));
        Self {
            jobs,
            managed,
            objects,
            selections: Mutex::default(),
            undescribed: AtomicBool::new(false),
        }
    }

    fn selected(&self, position: Uuid, now_ms: u64) -> Option<String> {
        self.selections
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&position)
            .filter(|selected| selected.expires_at_ms > now_ms)
            .map(|selected| selected.decision_id.clone())
    }

    fn keep_selection(&self, position: Uuid, selected: Selected) {
        self.selections
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(position, selected);
    }

    fn forget_selection(&self, position: Uuid) {
        self.selections
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&position);
    }

    /// The reports that routing takes about a paid job. They go over the job's
    /// own route, so that route is asked first. It is asked before the job starts,
    /// because the job's finish must not wait for the answer. If the route doesn't
    /// say in time, routing still takes what it told this module before: a job
    /// that hides a rejected key would send the next one to the same key.
    async fn report_groups(&self, route: Arc<dyn PeerTransport>) -> Option<Vec<String>> {
        let scoped = RoutingClient::new(route);
        if let Ok(Some(groups)) = timeout(PEER_BOUND, scoped.capability_groups()).await {
            return Some(groups);
        }
        if !self.undescribed.swap(true, Ordering::Relaxed) {
            tracing::warn!("routing did not describe itself over the route of a media task");
        }
        timeout(PEER_BOUND, self.jobs.routing_groups())
            .await
            .ok()
            .flatten()
    }
}

type PriceCheck = Arc<dyn Fn() -> Result<(), Code> + Send + Sync>;

struct Selected {
    decision_id: String,
    expires_at_ms: u64,
}

/// When the task stops waiting to be sent. Once its spending hold has run out, the
/// estimate counts as spent, and a request after that would count a second time.
fn send_deadline(task: &Task, started_at: u64) -> u64 {
    let run = started_at.saturating_add(RUN_MAX_MS);
    task.run
        .hold_expires_at_ms
        .map_or(run, |hold| run.min(hold.saturating_sub(HOLD_MARGIN_MS)))
}

/// When a finished result is given up. It is paid for, so a computer that was off
/// until long after the task's time doesn't leave it only one try.
fn delivery_deadline(position: &Position, started_at: u64) -> u64 {
    let run = started_at.saturating_add(RUN_MAX_MS);
    position
        .delivery_failed_at_ms
        .map_or(run, |first| run.max(first.saturating_add(DELIVER_MIN_MS)))
}

/// Whether what the model catalog answers can change without anybody's doing.
fn catalog_may_return(code: Code) -> bool {
    matches!(
        code,
        Code::CatalogWithdrawn
            | Code::CatalogUnchecked
            | Code::EngineUnavailable
            | Code::TaskUnavailable
            | Code::StoreDamaged
    )
}

impl MediaTools {
    pub(super) fn save_task(&self, task: &mut Task) -> Result<(), Code> {
        if self.tasks.save(task)? {
            Ok(())
        } else {
            Err(Code::TaskUnavailable)
        }
    }

    pub(super) fn position_mut<'a>(
        &self,
        task: &'a mut Task,
        index: usize,
    ) -> Result<&'a mut Position, Code> {
        task.run
            .checked
            .as_mut()
            .and_then(|checked| checked.positions.get_mut(index))
            .ok_or(Code::TaskUnavailable)
    }

    fn binding(&self, task: &Task) -> Result<EngineBinding, Code> {
        let binding = self
            .bindings
            .read()
            .map_err(|_| Code::TaskUnavailable)?
            .iter()
            .find(|binding| {
                binding.engine.kind == task.kind.kind()
                    && binding.account_provider == task.provider
                    && binding.engine.model == task.model
                    && binding.engine.local != task.priced
            })
            .cloned();
        // The declaration still has the engine for a moment after the job whose
        // reply switched it off.
        let provider = binding
            .as_ref()
            .map(|binding| binding.engine.provider.as_str());
        if self.tasks.switched_off(provider, &task.model)? {
            return Err(Code::EngineSwitchedOff);
        }
        binding.ok_or_else(|| {
            let reason = self.sets.as_ref().and_then(|sets| {
                let provider = task
                    .run
                    .catalog_provider
                    .as_deref()
                    .unwrap_or(&task.provider);
                let kind = task.kind.kind();
                sets.unoffered_reason(&kind, &task.model, Some(provider))
                    .or_else(|| {
                        // Older orders did not store the catalog provider of OpenAI's platform account.
                        (provider == "openai-platform")
                            .then(|| sets.unoffered_reason(&kind, &task.model, Some("openai")))
                            .flatten()
                    })
            });
            if task.priced
                && matches!(
                    reason,
                    Some((
                        _,
                        crate::vault::CREDENTIAL_UNAVAILABLE_REASON | "credential_scope_mismatch"
                    ))
                )
            {
                Code::KeyRefused
            } else {
                Code::PinUnavailable
            }
        })
    }

    fn check_send(&self, task: &Task) -> Result<EngineBinding, Code> {
        if task.priced && self.privacy(task.kind) != MediaPrivacy::RemoteAllowed {
            return Err(Code::PrivacyLocalOnly);
        }
        let binding = self.binding(task)?;
        self.price_check(task, &binding)?()?;
        Ok(binding)
    }

    /// Compares the price of the whole task with the most that was approved, as
    /// it is each time this is called.
    fn price_check(&self, task: &Task, binding: &EngineBinding) -> Result<PriceCheck, Code> {
        let input = task.input.clone().ok_or(Code::InputUnavailable)?;
        let (priced, count) = (task.priced, task.count);
        let approved = task
            .verdict_request
            .as_ref()
            .and_then(|request| request.max_cost_nanos);
        let engine = binding.engine.clone();
        let catalog = self.catalog.clone();
        Ok(Arc::new(move || -> Result<(), Code> {
            if !priced {
                return Ok(());
            }
            let entry = super::admission::entry(&catalog, &engine.provider, &engine.model)?;
            let quote = pricing::quote_task(entry.as_ref(), &engine, &input, count)
                .map_err(|_| Code::PriceUnknown)?
                .ok_or(Code::PriceUnknown)?;
            if quote.max_cost_nanos > approved.ok_or(Code::PriceUnknown)? {
                return Err(Code::PriceChanged);
            }
            Ok(())
        }))
    }

    /// Whether a task that `check_send` refused waits for the answer to change. The
    /// model catalog and the keys may not be there yet, above all after a start.
    fn waits_for_engine(&self, task: &Task, code: Code, deadline: u64) -> bool {
        let now = self.clock.now_ms();
        let trust = self.catalog.trust();
        // Without the catalog's trust no cloud engine is declared.
        let distrusted = trust.is_withdrawn() || trust == TrustCheck::Unknown;
        let waits = if catalog_may_return(code)
            || (code == Code::PinUnavailable && task.priced && distrusted)
        {
            self.engines_from_ms.fetch_max(now, Ordering::Relaxed);
            true
        } else {
            let unread = || {
                self.binding(task).is_ok_and(|binding| {
                    let engine = binding.engine;
                    matches!(
                        self.catalog.record(&engine.provider, &engine.model),
                        Ok(None)
                    )
                })
            };
            (code == Code::PinUnavailable || (code == Code::PriceUnknown && unread()))
                && now
                    < self
                        .engines_from_ms
                        .load(Ordering::Relaxed)
                        .saturating_add(ENGINES_MS)
        };
        waits && now < deadline
    }

    fn routing_privacy(&self, task: &Task) -> Privacy {
        match self.privacy(task.kind) {
            MediaPrivacy::RemoteAllowed => Privacy::RemoteAllowed,
            _ => Privacy::LocalOnly,
        }
    }

    fn batch_check(&self, task: &Task) -> Result<Checked, Code> {
        let binding = self.check_send(task)?;
        let input = task.input.as_ref().ok_or(Code::InputUnavailable)?;
        let mut request = SelectMediaRequest::new(
            task.kind.consumer(),
            task.kind.kind(),
            match input {
                Input::Job(input) => requirements(input),
                Input::VideoFromImage(input) => requirements(&input.facts()),
                Input::Transcription(input) => {
                    let engine = binding.engine;
                    let mut req = requirements(&input.facts());
                    // Routing treats a requested bound as requiring a declared
                    // limit. The byte cap and measured duration are checked here
                    // even for engines that declare no such limits.
                    if engine.max_input_bytes.is_none() {
                        req.engine.input_bytes = None;
                    }
                    if engine.max_duration_ms.is_none() {
                        req.engine.duration_ms = None;
                    }
                    req
                }
            },
            self.routing_privacy(task),
        );
        request.pin = Some(format!("{}/{}", task.provider, task.model));
        let positions = (0..task.count)
            .map(|_| Position {
                client_job_id: Uuid::new_v4(),
                outcome: None,
                failure_context: None,
                created: None,
                delivery_retry: None,
                delivery_failed_at_ms: None,
                input_copy: None,
                input_copied_at_ms: None,
            })
            .collect();
        Ok(Checked { request, positions })
    }

    pub(super) async fn advance(&self, mut task: Task) -> Result<(), Code> {
        let Some(lane) = &self.lane else {
            // Nothing can run here, and nothing changes until something does.
            self.hold_off(&task.id, self.clock.now_ms().saturating_add(RETRY_MS));
            return Ok(());
        };
        if task.status == Status::Accepted {
            task.status = Status::Running;
            task.run.started_at_ms = Some(self.clock.now_ms());
            if !self.tasks.save(&mut task)? {
                return Ok(());
            }
        }
        if task.status != Status::Running {
            return Ok(());
        }
        // A durable stop takes precedence over checks, selection and delivery,
        // even if the lane has a completed result waiting to be stored.
        if task.run.cancel_decided || task.run.gone {
            return self.finish_stop(&mut task).await;
        }
        // Rows saved before the running deadline existed get a start time once.
        let started_at = match task.run.started_at_ms {
            Some(started_at) => started_at,
            None => {
                let now = self.clock.now_ms();
                task.run.started_at_ms = Some(now);
                self.save_task(&mut task)?;
                now
            }
        };
        let deadline = send_deadline(&task, started_at);
        if task.run.checked.is_none() {
            match self.batch_check(&task) {
                Ok(checked) => {
                    task.run.checked = Some(checked);
                    self.save_task(&mut task)?;
                }
                Err(code @ (Code::TaskUnavailable | Code::StoreDamaged)) => return Err(code),
                Err(code) if self.waits_for_engine(&task, code, deadline) => {
                    return self.wait_to_send(&mut task, RETRY_MS, deadline)
                }
                Err(code) => {
                    return self
                        .finish_task(&mut task, Status::Failed, Some(code))
                        .await
                }
            }
        }

        let mut unsubmitted = Vec::new();
        let mut live = Vec::new();
        // The shortest pause that a position needs before its next try.
        let mut pause: Option<u64> = None;
        let mut wait = |ms: u64| pause = Some(pause.map_or(ms, |pause| pause.min(ms)));
        let mut budget_owner_changed = task.positions().iter().any(|position| {
            position.failure_context == Some(super::store::FailureContext::BudgetOwnerChanged)
        });
        for (index, child) in lane.children(&task)?.into_iter().enumerate() {
            match child {
                Child::Recorded => {}
                Child::Unsubmitted => unsubmitted.push(index),
                Child::Live(_) => live.push(task.positions()[index].client_job_id),
                Child::Outcome(outcome) => {
                    self.record_outcome(&mut task, index, outcome).await?;
                }
                Child::Diagnosed(code, context) => {
                    budget_owner_changed |=
                        context == super::store::FailureContext::BudgetOwnerChanged;
                    self.position_mut(&mut task, index)?.failure_context = Some(context);
                    self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                        .await?;
                }
                Child::Unsent { code, wait_ms } => {
                    let again = self.clock.now_ms().saturating_add(wait_ms);
                    if budget_owner_changed {
                        self.record_outcome(
                            &mut task,
                            index,
                            PositionOutcome::Failed(Code::SpendCheckUnavailable),
                        )
                        .await?;
                    } else if task.input.is_none() || again >= deadline {
                        self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                            .await?;
                    } else {
                        // The lane takes no id twice, and the job that has failed
                        // keeps this one. It is saved together with the pause.
                        self.position_mut(&mut task, index)?.client_job_id = Uuid::new_v4();
                        wait(wait_ms);
                    }
                }
                Child::Done(id) => {
                    let position = &task.positions()[index];
                    if let Some(code) = position.delivery_retry {
                        if self.clock.now_ms() >= delivery_deadline(position, started_at) {
                            self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                                .await?;
                            continue;
                        }
                    }
                    let delivered = match lane.output(task.kind, id).await {
                        Ok(output) => {
                            self.deliver_output(&mut task, index, &output, &*lane.objects)
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    match delivered {
                        Ok(()) => self.let_go(&task.positions()[index]).await,
                        Err(ScopeError::Gone) => return self.mark_gone(&mut task).await,
                        Err(ScopeError::Store(code)) => return Err(code),
                        Err(error) => {
                            let code = match error {
                                ScopeError::Unavailable | ScopeError::Refused => {
                                    Code::ScopeUnavailable
                                }
                                ScopeError::Unreadable => Code::EngineFailed,
                                _ => Code::ArtifactUnavailable,
                            };
                            let now = self.clock.now_ms();
                            let position = self.position_mut(&mut task, index)?;
                            position.delivery_failed_at_ms.get_or_insert(now);
                            if retry_delivery(&error)
                                && now < delivery_deadline(position, started_at)
                            {
                                position.delivery_retry = Some(code);
                                wait(RETRY_MS);
                            } else {
                                self.record_outcome(
                                    &mut task,
                                    index,
                                    PositionOutcome::Failed(code),
                                )
                                .await?;
                            }
                        }
                    }
                }
            }
        }
        if budget_owner_changed {
            // The accepted order belongs to its original owner. Keep delivering
            // results, but never start another position, even if that owner returns.
            for index in unsubmitted.drain(..) {
                self.record_outcome(
                    &mut task,
                    index,
                    PositionOutcome::Failed(Code::SpendCheckUnavailable),
                )
                .await?;
            }
        }
        if let Some(pause) = pause {
            return self.schedule_run(&mut task, pause);
        }
        if !live.is_empty() {
            if task.run.awaiting_job {
                self.look_later(&task.id, live);
                return Ok(());
            }
            return self.await_jobs(&mut task, live);
        }
        // Finish each position before starting the next one so an ended scope
        // discovered during delivery stops the rest.
        let mut unsubmitted = unsubmitted.into_iter();
        while let Some(index) = unsubmitted.next() {
            match self.submit_position(lane, &mut task, index, deadline).await {
                Ok(Submission::Sent) => {
                    let job = task.positions()[index].client_job_id;
                    return self.await_jobs(&mut task, vec![job]);
                }
                Ok(Submission::Retry(delay)) => {
                    return self.wait_to_send(&mut task, delay, deadline)
                }
                Ok(Submission::Ended(outcome)) => {
                    self.record_outcome(&mut task, index, outcome).await?;
                }
                Ok(Submission::Stop(code)) => {
                    for index in once(index).chain(unsubmitted.by_ref()) {
                        self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                            .await?;
                    }
                }
                Err(ScopeError::Gone) => return self.mark_gone(&mut task).await,
                Err(ScopeError::Store(code)) => return Err(code),
                Err(error) => match self.wait_for(&error, deadline) {
                    Some(delay) => return self.wait_to_send(&mut task, delay, deadline),
                    None => {
                        self.record_outcome(
                            &mut task,
                            index,
                            PositionOutcome::Failed(reopen_code(&error)),
                        )
                        .await?;
                    }
                },
            }
        }
        let (status, code) = if budget_owner_changed {
            (Status::Failed, Some(Code::SpendCheckUnavailable))
        } else if task.artifact_ids().is_empty() {
            let code = match task.positions().iter().find_map(|pos| pos.outcome.as_ref()) {
                Some(PositionOutcome::Failed(code)) => Some(*code),
                Some(PositionOutcome::SubmitRefused(_)) => None,
                Some(PositionOutcome::Cancelled) => Some(Code::Interrupted),
                _ => Some(Code::EngineFailed),
            };
            (Status::Failed, code)
        } else {
            (Status::Succeeded, None)
        };
        self.finish_task(&mut task, status, code).await
    }

    /// The task goes on when one of these jobs ends. This writes it once. The
    /// looks in between are kept in memory.
    fn await_jobs(&self, task: &mut Task, jobs: Vec<Uuid>) -> Result<(), Code> {
        self.look_later(&task.id, jobs);
        task.run.awaiting_job = true;
        task.run.next_run_at_ms = None;
        self.save_task(task)
    }

    /// The next try to send comes after `delay`. At the deadline, if that is
    /// earlier, the task says that its time is over.
    fn wait_to_send(&self, task: &mut Task, delay: u64, deadline: u64) -> Result<(), Code> {
        let left = deadline.saturating_sub(self.clock.now_ms());
        self.schedule_run(task, delay.min(left))
    }

    /// Wait for a time that has to survive a restart.
    fn schedule_run(&self, task: &mut Task, delay: u64) -> Result<(), Code> {
        task.run.awaiting_job = false;
        task.run.next_run_at_ms = Some(self.clock.now_ms().saturating_add(delay));
        self.save_task(task)?;
        self.forget_look(&task.id);
        Ok(())
    }

    /// How long to wait before a peer is asked again. `None` if it refused for good,
    /// or if the time it names comes too late for this task. Then the task ends now,
    /// and the agent that asked for it can choose another model.
    pub(super) fn wait_for(&self, error: &ScopeError, deadline: u64) -> Option<u64> {
        let now = self.clock.now_ms();
        match error {
            ScopeError::Unavailable | ScopeError::Busy => Some(RETRY_MS),
            ScopeError::Peer(error) => peer_retry(error, now, RETRY_MS),
            _ => None,
        }
        .map(|delay| delay.max(RETRY_MIN_MS))
        .filter(|delay| *delay <= RETRY_MS || now.saturating_add(*delay) < deadline)
    }

    pub(super) async fn record_outcome(
        &self,
        task: &mut Task,
        index: usize,
        outcome: PositionOutcome,
    ) -> Result<(), Code> {
        let position = self.position_mut(task, index)?;
        position.outcome = Some(outcome);
        position.delivery_retry = None;
        self.save_task(task)?;
        self.let_go(&task.positions()[index]).await;
        Ok(())
    }

    /// The position is over: nothing reads its job's result, its copy of the
    /// recording or its routing decision again. If that can't be recorded, the
    /// job's files are kept until the job itself is deleted, and the copy for an
    /// hour.
    async fn let_go(&self, position: &Position) {
        let Some(lane) = &self.lane else { return };
        lane.forget_selection(position.client_job_id);
        let released = lane.jobs.release_tool_output(position.client_job_id).await;
        let discarded = match &position.input_copy {
            Some(copy) => lane.objects.discard(TOOL_PRINCIPAL, copy).await,
            None => Ok(()),
        };
        if let Err(error) = released.and(discarded) {
            tracing::warn!(code = %error.code, "could not let go of a media task's result");
        }
    }

    /// Record that the task is over. False means that it has changed meanwhile.
    pub(super) async fn end_task(
        &self,
        task: &mut Task,
        status: Status,
        code: Option<Code>,
    ) -> Result<bool, Code> {
        let left: Vec<_> = task
            .positions()
            .iter()
            .filter(|position| position.outcome.is_none())
            .cloned()
            .collect();
        if task.run.gone {
            task.run.checked = None;
        }
        task.end(status, code, self.clock.now_ms());
        if !self.tasks.save(task)? {
            return Ok(false);
        }
        self.forget_look(&task.id);
        for position in &left {
            self.let_go(position).await;
        }
        Ok(true)
    }

    pub(super) async fn finish_task(
        &self,
        task: &mut Task,
        status: Status,
        code: Option<Code>,
    ) -> Result<(), Code> {
        if self.end_task(task, status, code).await? {
            self.settle_terminal(task).await?;
        }
        Ok(())
    }

    async fn select(
        &self,
        lane: &RunLane,
        task: &mut Task,
        position: Uuid,
    ) -> Result<String, ScopeError> {
        if let Some(decision) = lane.selected(position, self.clock.now_ms()) {
            return Ok(decision);
        }
        let checked = task
            .run
            .checked
            .as_ref()
            .ok_or(ScopeError::Store(Code::TaskUnavailable))?;
        let mut request = checked.request.clone();
        request.privacy = self.routing_privacy(task);
        let answer: SelectMediaAnswer = self
            .scoped(task, "striatum", |peer, deadline| {
                let request = request.clone();
                async move {
                    let params =
                        serde_json::to_value(request).map_err(|_| PeerError::InvalidReply)?;
                    let wire = timeout_at(deadline, peer.call(ROUTE_SELECT, params))
                        .await
                        .map_err(|_| PeerError::Unavailable)??;
                    read_reply(&wire).map_err(|_| PeerError::InvalidReply)
                }
            })
            .await?;
        if check_answer(&request, &answer).is_err()
            || answer.engine.local == task.priced
            || (!answer.engine.caller_local
                && answer.engine.module.as_deref() != Some("colliculus"))
        {
            return Err(ScopeError::Peer(PeerError::InvalidReply));
        }
        lane.keep_selection(
            position,
            Selected {
                decision_id: answer.decision_id.clone(),
                expires_at_ms: answer.expires_at_ms,
            },
        );
        Ok(answer.decision_id)
    }

    async fn submit_position(
        &self,
        lane: &RunLane,
        task: &mut Task,
        index: usize,
        deadline: u64,
    ) -> Result<Submission, ScopeError> {
        if self.clock.now_ms() >= deadline {
            return Ok(Submission::Stop(Code::DeadlineExceeded));
        }
        let binding = match self.check_send(task) {
            Ok(binding) => binding,
            Err(code @ (Code::TaskUnavailable | Code::StoreDamaged)) => {
                return Err(ScopeError::Store(code))
            }
            Err(code) if self.waits_for_engine(task, code, deadline) => {
                return Ok(Submission::Retry(RETRY_MS))
            }
            Err(code) => return Ok(Submission::Stop(code)),
        };
        // A full lane refuses the job in any case, so it is asked before routing
        // decides anything and before an artifact is read and stored again.
        if let Err(refusal) = lane.jobs.room_for(&task.kind.kind()) {
            return match refusal.code.as_str() {
                "queue_full" | "lane_paused" => Ok(retry_refused(&refusal)),
                _ => Err(ScopeError::Store(Code::TaskUnavailable)),
            };
        }
        let client_id = task.positions()[index].client_job_id;
        let decision_id = match self.select(lane, task, client_id).await {
            Ok(decision) => decision,
            Err(error @ (ScopeError::Gone | ScopeError::Store(_))) => return Err(error),
            Err(error) if self.wait_for(&error, deadline).is_some() => return Err(error),
            Err(error) => {
                if let ScopeError::Peer(PeerError::Refused(refusal)) = &error {
                    tracing::warn!(
                        task_id = task.id,
                        provider = task.provider,
                        model = task.model,
                        code = refusal["code"].as_str().unwrap_or_default(),
                        reason = refusal["detail"]["reason"].as_str().unwrap_or_default(),
                        "routing refused the engine of a media task"
                    );
                }
                return Ok(Submission::Stop(reopen_code(&error)));
            }
        };
        let input = task
            .input
            .clone()
            .ok_or(ScopeError::Store(Code::InputUnavailable))?;
        let input = match input {
            Input::Job(input) => input,
            Input::VideoFromImage(input) => match self
                .reread_start_image(task, index, &input, &*lane.objects, deadline)
                .await?
            {
                Ok(input) => input,
                Err(code) => return Ok(Submission::Ended(PositionOutcome::Failed(code))),
            },
            Input::Transcription(input) => match self
                .reread_transcription(
                    task,
                    index,
                    &input,
                    &binding.engine,
                    &*lane.objects,
                    deadline,
                )
                .await?
            {
                Ok(input) => input,
                Err(code) => return Ok(Submission::Ended(PositionOutcome::Failed(code))),
            },
        };
        let route = self.reopen(task, "striatum").await?;
        let groups = if task.priced {
            lane.report_groups(route.clone()).await
        } else {
            None
        };
        // Reading the artifact and asking routing can take a while.
        if self.clock.now_ms() >= deadline {
            return Ok(Submission::Ended(PositionOutcome::Failed(
                Code::DeadlineExceeded,
            )));
        }
        let binding = match self.check_send(task) {
            Ok(binding) => binding,
            Err(code @ (Code::TaskUnavailable | Code::StoreDamaged)) => {
                return Err(ScopeError::Store(code))
            }
            Err(code) if self.waits_for_engine(task, code, deadline) => {
                return Ok(Submission::Retry(RETRY_MS))
            }
            Err(code) => return Ok(Submission::Ended(PositionOutcome::Failed(code))),
        };
        let price_check = self
            .price_check(task, &binding)
            .map_err(ScopeError::Store)?;
        let clock = self.clock.clone();
        let send_check: SendCheck = Arc::new(move || {
            // The job can have waited behind others for longer than the task had.
            let checked = if clock.now_ms() < deadline {
                price_check()
            } else {
                Err(Code::DeadlineExceeded)
            };
            checked.map_err(|code| {
                let class = if catalog_may_return(code) {
                    RefusalClass::Transient
                } else {
                    RefusalClass::Permanent
                };
                code.failure(class)
            })
        });
        let work: Arc<dyn AdmissionWork> = lane.jobs.clone();
        let router = ScopedRoutingHandle::new(
            Arc::new(ReportRoute::new(self.peers.clone(), task, Some(route))),
            self.clock.clone(),
            Some(Arc::downgrade(&work)),
            self.config.renewal_retry_ms,
            groups,
        );
        let mut call = ToolCall::new(client_id.to_string(), Arc::new(router))
            .with_budget_request_id(task.id.clone())
            .with_send_check(send_check);
        if let Some(project) = &task.owner.project {
            call = call.with_budget_project(project.clone());
        }
        let (budget, tasks) = (self.budget.clone(), self.tasks.clone());
        if let Some(check) = TaskKeyCheck::new(budget, tasks, self.gates.clone(), task) {
            call = call.with_key_check(check);
        }
        let call = Arc::new(call);
        let result = lane
            .jobs
            .submit_tool(
                &call,
                ToolSubmission::from_input(
                    client_id,
                    task.owner.agent.clone(),
                    Some(decision_id),
                    binding,
                    input,
                ),
            )
            .await;
        // A refused reply can race an insert. Only a position with no lane
        // row gets a submit failure, and it keeps its original client id.
        let accepted = || {
            lane.jobs
                .lookup_tool_job(client_id)
                .map(|found| found.is_some())
                .map_err(|_| ScopeError::Store(Code::TaskUnavailable))
        };
        let refusal = match result {
            Err(refusal) if !accepted()? => refusal,
            _ => {
                lane.forget_selection(client_id);
                return Ok(Submission::Sent);
            }
        };
        match refusal.code.as_str() {
            "queue_full" | "lane_paused" => return Ok(retry_refused(&refusal)),
            ROUTE_UNAVAILABLE => {}
            _ => {
                return Ok(Submission::Ended(PositionOutcome::SubmitRefused(
                    refusal.code,
                )))
            }
        }
        // The lane gives every refusal of routing the same code. This is the one
        // that routing itself gave.
        let detail = &refusal.detail;
        let code = detail.members.get("routing_code").and_then(Value::as_str);
        let code = match code {
            // Routing didn't answer. It may still know the decision.
            None | Some("routing_unavailable") => return Ok(retry_refused(&refusal)),
            Some(code) => code.to_owned(),
        };
        // It answered, and won't take this decision again.
        lane.forget_selection(client_id);
        if matches!(code.as_str(), "unknown_decision" | "admission_lapsed") {
            // Only the decision was refused: routing has started again since, or its
            // answer came too late.
            return Ok(Submission::Retry(RETRY_MS));
        }
        let mut members = json!(detail.members);
        if let Some(ms) = detail.retry_after_ms {
            members["retry_after_ms"] = json!(ms);
        }
        let answer = PeerError::Refused(json!({"code": code, "detail": members}));
        Ok(match self.wait_for(&answer.into(), deadline) {
            Some(delay) => Submission::Retry(delay),
            None => Submission::Ended(PositionOutcome::SubmitRefused(code)),
        })
    }
}

fn retry_refused(refusal: &Refusal) -> Submission {
    let delay = refusal.detail.retry_after_ms.unwrap_or(RETRY_MS);
    Submission::Retry(delay.max(RETRY_MIN_MS))
}

fn reopen_code(error: &ScopeError) -> Code {
    match error {
        ScopeError::Unavailable | ScopeError::Refused => Code::ScopeUnavailable,
        ScopeError::Artifact => Code::ArtifactUnavailable,
        _ => Code::PinUnavailable,
    }
}

fn retry_delivery(error: &ScopeError) -> bool {
    matches!(
        error,
        ScopeError::Unavailable
            | ScopeError::Refused
            | ScopeError::Busy
            | ScopeError::Peer(PeerError::Unavailable)
    )
}

fn requirements(input: &JobInput) -> MediaRequirements {
    let mut req = MediaRequirements::default();
    match input {
        JobInput::Image(image) => {
            req.engine.size.clone_from(&image.size);
            req.engine.resolution.clone_from(&image.resolution);
            req.engine.format.clone_from(&image.format);
            // No aspect ratio, here and below: routing knows ratios only for video
            // engines, and there it compares the text, so that "16:9" isn't "1280:720".
            // It would refuse engines that can do it. The order was checked against the
            // ratios of the pinned engine when it came in.
        }
        JobInput::Video(video) => {
            req.engine.resolution.clone_from(&video.resolution);
            req.engine.format.clone_from(&video.format);
            req.output_duration_ms = Some(video.duration_s.saturating_mul(1000));
            // Every engine can make a silent video, but routing takes `false` as a demand
            // for one without sound and refuses all the others.
            req.audio = video.audio.filter(|&wanted| wanted);
            if let Some(references) = &video.references {
                req.engine.input_bytes = Some(
                    references
                        .iter()
                        .fold(0u64, |total, file| total.saturating_add(file.bytes)),
                );
            }
        }
        JobInput::Synthesize(speech) => {
            req.engine.voice = (!speech.voice.is_empty()).then(|| speech.voice.clone());
            req.engine.format = Some(speech.format.clone());
            req.input_characters = Some(speech.text.chars().count() as u64);
        }
        JobInput::Transcribe(transcription) => {
            req.engine.language.clone_from(&transcription.language);
            req.engine.format = Some(transcription.audio.mime.clone());
            req.engine.duration_ms = transcription.audio.duration_ms;
            req.engine.input_bytes = Some(transcription.audio.bytes);
        }
        _ => {}
    }
    req
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_id_is_short_and_easy_to_copy() {
        let mint = crate::service::media_tools::store::mint_task_id;
        let ids: std::collections::BTreeSet<_> = (0..100).map(|_| mint()).collect();
        assert_eq!(ids.len(), 100);
        for id in ids {
            let random = id.strip_prefix("media-").unwrap();
            assert_eq!(random.len(), 8, "{id}");
            assert!(!random.contains(['0', '1', 'i', 'l', 'o']), "{id}");
        }
    }

    #[test]
    fn a_silent_video_doesnt_ask_for_an_engine_without_sound() {
        for (audio, asked) in [(None, None), (Some(false), None), (Some(true), Some(true))] {
            let mut video = cortexkit_role_media::jobs::VideoInput::new("shape".into(), 3);
            video.audio = audio;
            assert_eq!(requirements(&JobInput::Video(video)).audio, asked);
        }
    }

    #[test]
    fn an_aspect_ratio_isnt_asked_of_routing() {
        let mut image = cortexkit_role_media::jobs::ImageInput::new("shape".into())
            .with_aspect_ratio("16:9".into());
        image.resolution = Some("1k".into());
        let asked = serde_json::to_value(requirements(&JobInput::Image(image))).unwrap();
        assert_eq!(asked, json!({"resolution": "1k"}));

        let mut video = cortexkit_role_media::jobs::VideoInput::new("shape".into(), 3);
        video.aspect_ratio = Some("16:9".into());
        let asked = serde_json::to_value(requirements(&JobInput::Video(video))).unwrap();
        assert_eq!(asked, json!({"output_duration_ms": 3000}));
    }

    use crate::{
        catalog::{CatalogClient, CatalogService},
        config::Config,
        peers::{PeerTransport, RoutingPeer},
        service::{
            image_tool::Peers,
            media_tools::{
                admission::{Inputs, Subject},
                scope::ScopeDescription,
                MediaKind,
            },
            Handler, Services,
        },
    };
    use async_trait::async_trait;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use colliculus_core::{
        budget::{Budget, Hold, LimitVerdict, Owner, ReleaseUse, Unanswered},
        clock::Clock,
        context::StubContext,
        jobs::{mark_unsent, LaneOptions},
        objects::{not_implemented, Objects},
        routing::{RoutingService, StubRouting},
        store::Store,
        usage::{Usage, UsageService},
    };
    use cortexkit_role_budget::{
        MediaSpend, MediaUse, ReleaseReply, Verdict, VerdictReply, VerdictRequest,
    };
    use cortexkit_role_media::{
        describe::{Engine, Kind, LatencyClass},
        errors::{Failure, Refusal},
        jobs::{
            ImageInput, ImageOutput, JobOutput, JobStatus, StatusRequest, SubmitRequest,
            TranscribeOutput,
        },
        objects::MediaValue,
        CHUNK_MAX, MESSAGE_MAX,
    };
    use cortexkit_role_routing::{
        describe::RoleDescribe, select_engine::SelectedEngine, wire::reply_body,
    };
    use serde_json::{json, Value};
    use sha2::{Digest, Sha256};
    use std::{
        collections::VecDeque,
        future::Future,
        sync::{
            atomic::{AtomicU64, Ordering},
            RwLock,
        },
        time::Duration,
    };
    use subc_client_rs::CatalogEntry;
    use subc_protocol::{
        scope::{ScopeSelector, ScopeStatus},
        Principal,
    };

    #[derive(Default)]
    struct TestClock(AtomicU64);
    impl Clock for TestClock {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[derive(Default)]
    struct Script {
        calls: Vec<(String, Value)>,
        opens: Vec<(String, Option<u64>)>,
        descriptions: VecDeque<ScopeDescription>,
        errors: VecDeque<(&'static str, PeerError)>,
        open_errors: VecDeque<(&'static str, PeerError)>,
        /// So many routes open before the next open error comes.
        good_opens: usize,
        decisions: usize,
        releases: Vec<String>,
        release_uses: Vec<ReleaseUse>,
        /// The hold that Spending Tracker allows with, if it answers.
        hold: Option<&'static str>,
        artifacts: usize,
    }
    struct Peer {
        script: Mutex<Script>,
        engine: Engine,
    }

    fn refused(code: &str) -> PeerError {
        PeerError::Refused(json!({"code":code}))
    }

    #[async_trait]
    impl Peers for Arc<Peer> {
        async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError> {
            Ok(vec![])
        }
        async fn open(
            &self,
            module: &str,
            scope: ScopeSelector,
            _: Duration,
        ) -> Result<Arc<dyn PeerTransport>, PeerError> {
            let mut script = self.script.lock().unwrap();
            script.opens.push((module.into(), scope.scope_epoch));
            if script.good_opens > 0 {
                script.good_opens -= 1;
                return Ok(self.clone());
            }
            if script
                .open_errors
                .front()
                .is_some_and(|(target, _)| *target == module)
            {
                return Err(script.open_errors.pop_front().unwrap().1);
            }
            Ok(self.clone())
        }
        async fn describe(&self, scope: &ScopeSelector) -> Result<ScopeDescription, PeerError> {
            assert_eq!(scope.scope_ref, "media-head");
            self.script
                .lock()
                .unwrap()
                .descriptions
                .pop_front()
                .ok_or(PeerError::Unavailable)
        }
        async fn open_sync(&self, _: Duration) -> Result<Arc<dyn PeerTransport>, PeerError> {
            Ok(self.clone())
        }
    }

    #[async_trait]
    impl PeerTransport for Peer {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
            let mut script = self.script.lock().unwrap();
            script.calls.push((method.into(), params.clone()));
            if script.errors.front().is_some_and(|(m, _)| *m == method) {
                return Err(script.errors.pop_front().unwrap().1);
            }
            let reply = match method {
                ROUTE_SELECT => {
                    script.decisions += 1;
                    return Ok(reply_body(&SelectMediaAnswer::new(
                        format!("decision-{}", script.decisions),
                        u64::MAX,
                        SelectedEngine::new("colliculus", &self.engine),
                    ))
                    .unwrap());
                }
                "route.account_observe" => {
                    let id = &params["event_id"];
                    let observation = json!({"id":id,"duplicate":false,"bound":true,"effects":[]});
                    return Ok(reply_body(&json!({"observation":observation})).unwrap());
                }
                "artifact.create" => {
                    script.artifacts += 1;
                    let id = format!("art_{:016x}", script.artifacts);
                    if params.get("size").is_some() {
                        json!({"result":{"artifact_id":id,"chunk_bytes":1_048_576}})
                    } else {
                        json!({"result":{"artifact_id":id,"sealed":true}})
                    }
                }
                "artifact.append" => json!({"result":{"landed_offset":params["offset"]}}),
                "artifact.seal" => {
                    json!({"result":{"artifact_id":params["artifact_id"],"sealed":true}})
                }
                "awaited_work.sync" => json!({"lost":[],"unknown":[]}),
                "awaited_work.finish" | "awaited_work.cancel" => {
                    let state = if method.ends_with("cancel") {
                        "cancelled"
                    } else {
                        params["outcome"].as_str().unwrap()
                    };
                    json!({"item":{"key":params["key"],"label":"Media","state":state,"opened_at_ms":0}})
                }
                _ => panic!("unexpected call {method}"),
            };
            Ok(serde_json::to_vec(&reply).unwrap())
        }
    }

    #[async_trait]
    impl Owner for Peer {
        async fn verdict(
            &self,
            _: VerdictRequest,
            _: Option<&Hold>,
        ) -> Result<LimitVerdict<Verdict>, Unanswered> {
            panic!("unexpected lane verdict")
        }
        async fn media_verdict(
            &self,
            request: VerdictRequest,
            _: Option<&str>,
        ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
            let mut script = self.script.lock().unwrap();
            let id = json!(request.request_id);
            script.calls.push(("budget.verdict".into(), id));
            let hold = script.hold.ok_or(Unanswered::Unavailable)?;
            Ok(LimitVerdict::legacy(VerdictReply::new(
                Verdict::allow_with_hold(hold, 1_000_000),
            )))
        }
        async fn release(
            &self,
            hold: &Hold,
            usage: ReleaseUse,
        ) -> Result<ReleaseReply, Unanswered> {
            let mut script = self.script.lock().unwrap();
            script.releases.push(hold.id.clone());
            script.release_uses.push(usage);
            Ok(ReleaseReply::new(true))
        }
    }

    /// Services with nothing to recover.
    struct Idle;
    #[async_trait]
    impl RoutingService for Idle {
        async fn startup(&self) -> Result<(), Refusal> {
            Ok(())
        }
        async fn settle(&self) -> Result<(), Refusal> {
            Ok(())
        }
    }
    #[async_trait]
    impl RoutingPeer for Idle {
        async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
            Err(not_implemented("role.describe"))
        }
    }
    #[async_trait]
    impl UsageService for Idle {
        async fn startup(&self) -> Result<(), Refusal> {
            Ok(())
        }
    }

    struct Fixture {
        store: Arc<Mutex<Store>>,
        clock: Arc<TestClock>,
        peer: Arc<Peer>,
        jobs: Arc<Jobs>,
        objects: Arc<Objects>,
        bindings: Arc<RwLock<Vec<EngineBinding>>>,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_options(LaneOptions::default())
        }

        fn with_options(options: LaneOptions) -> Self {
            Self::with_routing(options, Arc::new(StubRouting))
        }

        fn with_routing(options: LaneOptions, routing: Arc<dyn RoutingService>) -> Self {
            Self::on(Store::in_memory().unwrap(), options, routing)
        }

        fn on(store: Store, options: LaneOptions, routing: Arc<dyn RoutingService>) -> Self {
            let store = Arc::new(Mutex::new(store));
            for migrations in [
                colliculus_core::jobs::migrations(),
                colliculus_core::objects::migrations(),
                colliculus_core::routing::migrations(),
                colliculus_core::usage::migrations(),
                colliculus_core::catalog::migrations(),
            ] {
                store.lock().unwrap().migrate(migrations).unwrap();
            }
            let clock = Arc::new(TestClock::default());
            let engine = Engine::new(
                Kind::Image,
                "fixture".into(),
                "example".into(),
                true,
                vec!["image/png".into()],
                LatencyClass::Interactive,
            )
            .with_sizes(vec!["512x512".into()]);
            let bindings = Arc::new(RwLock::new(vec![EngineBinding::from(engine.clone())]));
            let peer = Arc::new(Peer {
                engine,
                script: Mutex::default(),
            });
            let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
            let jobs = Arc::new(Jobs::with_shared_engines(
                store.clone(),
                clock.clone(),
                bindings.clone(),
                options,
                objects.clone(),
                routing,
                None,
            ));
            Self {
                store,
                clock,
                peer,
                jobs,
                objects,
                bindings,
            }
        }

        fn tools(&self) -> MediaTools {
            let mut tools = MediaTools::new(
                Inputs {
                    config: Config::default(),
                    clock: self.clock.clone(),
                    store: self.store.clone(),
                    budget: Budget::new(self.peer.clone()),
                    bindings: self.bindings.clone(),
                    known_engines: vec![self.peer.engine.clone()],
                    inventory: Default::default(),
                    catalog: Arc::new(CatalogService::new(
                        self.store.clone(),
                        Arc::new(CatalogClient::new(self.peer.clone())),
                        crate::catalog::fake::ScriptedTrust::verified(),
                    )),
                    context: Arc::new(colliculus_core::context::StubContext),
                },
                Arc::new(self.peer.clone()),
            )
            .unwrap();
            tools.lane = Some(RunLane::new(
                self.jobs.clone(),
                self.jobs.clone(),
                self.objects.clone(),
            ));
            tools
        }

        fn seed(&self, tools: &MediaTools, count: u64) -> Task {
            let task = Task {
                id: Uuid::new_v4().to_string(),
                revision: 0,
                owner: Subject {
                    scope: ScopeSelector::new(
                        Principal::Reserved {
                            module_id: "prefrontal".into(),
                        },
                        "media-head",
                        Some(7),
                    ),
                    agent: "fixture-agent".into(),
                    project: None,
                    from_program: false,
                },
                kind: MediaKind::Image,
                provider: "fixture".into(),
                model: "example".into(),
                input: Some(Input::Job(JobInput::Image(
                    ImageInput::new("sample drawing".into()).with_size("512x512".into()),
                ))),
                count,
                priced: false,
                verdict_request: None,
                output_facts: None,
                status: Status::Accepted,
                card_id: None,
                approval_owner: None,
                tracker_wait: None,
                hold_id: None,
                release_sent: false,
                open_attempted: true,
                visible_at_ms: Some(0),
                next_reask_at_ms: None,
                terminal_at_ms: None,
                effect_acknowledged: false,
                settled_at_ms: None,
                code: None,
                run: Default::default(),
            };
            tools.tasks.insert(&task).unwrap();
            task
        }

        async fn tick(&self, tools: &MediaTools, now: u64) {
            self.clock.0.store(now, Ordering::SeqCst);
            tools.fire_timer(now).await.unwrap();
        }

        fn calls(&self, method: &str) -> Vec<Value> {
            self.peer
                .script
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|(m, _)| m == method)
                .map(|(_, p)| p.clone())
                .collect()
        }

        /// Finish the job with a result too large to stay inline.
        async fn done_with_file(&self, id: Uuid) -> Vec<u8> {
            let bytes: Vec<u8> = (0..CHUNK_MAX + 1).map(|i| (i % 251) as u8).collect();
            let image = MediaValue::new(
                "image/png".into(),
                bytes.len() as u64,
                format!("{:x}", Sha256::digest(&bytes)),
            )
            .with_data(STANDARD.encode(&bytes));
            self.done_with(id, JobOutput::Image(ImageOutput::new(vec![image])))
                .await;
            bytes
        }

        /// Finish the job the way an attempt does, which stores what is large.
        async fn done_with(&self, id: Uuid, output: JobOutput) {
            let (id, _) = self.jobs.lookup_tool_job(id).unwrap().unwrap();
            let output = self
                .objects
                .prepare_output(TOOL_PRINCIPAL, &id, output)
                .await
                .unwrap();
            self.jobs.finish(&id, Ok(output)).await.unwrap();
        }

        /// The bytes of the only artifact that was made.
        fn artifact(&self) -> Vec<u8> {
            let created = self.calls("artifact.create");
            let [created] = created.as_slice() else {
                panic!("expected one artifact")
            };
            let parts = match created.get("bytes_b64") {
                Some(_) => vec![created.clone()],
                None => self.calls("artifact.append"),
            };
            let decode = |part: &Value| {
                STANDARD
                    .decode(part["bytes_b64"].as_str().unwrap())
                    .unwrap()
            };
            parts.iter().flat_map(decode).collect()
        }

        fn opens(&self, module: &str) -> usize {
            let script = self.peer.script.lock().unwrap();
            script.opens.iter().filter(|(to, _)| to == module).count()
        }

        /// The routing decision of every job, in the order they were submitted.
        fn decisions(&self) -> Vec<String> {
            let store = self.store.lock().unwrap();
            let mut statement = store
                .connection()
                .prepare("SELECT json_extract(request, '$.decision_id') FROM jobs ORDER BY rowid")
                .unwrap();
            let rows = statement.query_map([], |row| row.get(0)).unwrap();
            rows.map(Result::unwrap).collect()
        }

        async fn done(&self, id: Uuid) {
            let (id, status) = self.jobs.lookup_tool_job(id).unwrap().unwrap();
            assert_eq!(status.status, cortexkit_role_media::jobs::JobStatus::Queued);
            let data = b"media output";
            let image = MediaValue::new(
                "image/png".into(),
                data.len() as u64,
                format!("{:x}", Sha256::digest(data)),
            )
            .with_data(STANDARD.encode(data))
            .with_width(512)
            .with_height(512);
            self.jobs
                .finish(&id, Ok(JobOutput::Image(ImageOutput::new(vec![image]))))
                .await
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_is_kept_until_its_task_has_ended() {
        const DAY_MS: u64 = 86_400_000;
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        let id = running.positions()[0].client_job_id;
        f.done(id).await;

        // The task has not collected the result yet, as after a long outage.
        f.clock.0.store(DAY_MS, Ordering::SeqCst);
        f.jobs.fire_timer(DAY_MS).await.unwrap();
        assert!(f.jobs.lookup_tool_job(id).unwrap().is_some());

        f.tick(&tools, DAY_MS).await;
        let ended = tools.tasks.get(&task.id).unwrap().unwrap();
        assert!(ended.status.terminal());
        let recheck = f.jobs.next_timer_ms().await.unwrap().unwrap();
        assert!(recheck > DAY_MS);
        f.clock.0.store(recheck, Ordering::SeqCst);
        f.jobs.fire_timer(recheck).await.unwrap();
        assert!(f.jobs.lookup_tool_job(id).unwrap().is_none());
    }

    const HOUR_MS: u64 = 3_600_000;

    #[tokio::test(start_paused = true)]
    async fn a_file_survives_an_outage_until_its_task_has_delivered_it() {
        for closed_at_the_jobs_end in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let running = tools.tasks.get(&task.id).unwrap().unwrap();
            let id = running.positions()[0].client_job_id;
            let bytes = f.done_with_file(id).await;
            assert_eq!(f.objects.next_timer_ms().await.unwrap(), None);
            if closed_at_the_jobs_end {
                // Stores exist in which the job's end closed every reference.
                let (job, _) = f.jobs.lookup_tool_job(id).unwrap().unwrap();
                f.objects.job_ended(&job, 0).await.unwrap();
                assert_eq!(f.objects.next_timer_ms().await.unwrap(), Some(HOUR_MS));
            }
            drop(tools);

            f.clock.0.store(2 * HOUR_MS, Ordering::SeqCst);
            let tools = Arc::new(f.tools());
            let handler = Handler::new(Services {
                calls: None,
                streams: None,
                objects: f.objects.clone(),
                jobs: f.jobs.clone(),
                usage: Arc::new(Idle),
                context: Arc::new(StubContext),
                routing: Arc::new(Idle),
                clock: f.clock.clone(),
            })
            .with_media_tools(tools.clone());
            handler.recover().await.unwrap();
            f.tick(&tools, 2 * HOUR_MS).await;

            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(ended.status, Status::Succeeded);
            assert!(
                f.artifact() == bytes,
                "the artifact holds the original bytes"
            );
            assert_eq!(f.calls("artifact.seal").len(), 1);
            assert_eq!(f.calls(ROUTE_SELECT).len(), 1, "nothing was made again");
            assert_eq!(f.objects.next_timer_ms().await.unwrap(), Some(3 * HOUR_MS));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_file_goes_over_one_route_until_the_scope_changes_or_the_route_is_gone() {
        const MIB: u64 = 1_048_576;
        for lost in [None, Some("scope_changed"), Some("unknown_channel")] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let running = tools.tasks.get(&task.id).unwrap().unwrap();
            f.done_with_file(running.positions()[0].client_job_id).await;
            if let Some(code) = lost {
                let mut script = f.peer.script.lock().unwrap();
                script.errors.push_back(("artifact.append", refused(code)));
            }
            assert_eq!(f.opens("prefrontal"), 0);
            f.tick(&tools, 100).await;
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(ended.status, Status::Succeeded);
            let offsets: Vec<_> = f
                .calls("artifact.append")
                .iter()
                .map(|call| call["offset"].as_u64().unwrap())
                .collect();
            // The report that the task has ended needs a route of its own.
            if lost.is_none() {
                assert_eq!(offsets, [0, MIB, 2 * MIB]);
                assert_eq!(f.opens("prefrontal"), 1 + 1);
            } else {
                // The refused piece went again over a second route.
                assert_eq!(offsets, [0, 0, MIB, 2 * MIB]);
                assert_eq!(f.opens("prefrontal"), 2 + 1);
            }
            assert_eq!(f.calls("artifact.seal").len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_damaged_file_is_never_sealed() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        f.done_with_file(running.positions()[0].client_job_id).await;
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE object_chunks SET bytes=zeroblob(length(bytes)) WHERE start=0",
                [],
            )
            .unwrap();
        f.tick(&tools, 100).await;
        let ended = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(ended.status, Status::Failed);
        assert_eq!(ended.code, Some(Code::EngineFailed));
        assert!(f.calls("artifact.seal").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_transcript_stored_as_one_json_object_becomes_its_text() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let mut running = tools.tasks.get(&task.id).unwrap().unwrap();
        running.kind = MediaKind::Transcription;
        tools.save_task(&mut running).unwrap();
        let text = "spoken ".repeat(MESSAGE_MAX / 6);
        let output = TranscribeOutput::new(text.clone(), vec![], false);
        f.done_with(
            running.positions()[0].client_job_id,
            JobOutput::Transcribe(output),
        )
        .await;
        f.tick(&tools, 100).await;
        let ended = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(ended.status, Status::Succeeded);
        assert_eq!(f.calls("artifact.create")[0]["mime"], "text/plain");
        assert!(f.artifact() == text.as_bytes());
    }

    /// A whole start on this store, with the parts that recovery needs.
    async fn started(path: &std::path::Path) -> (Fixture, Arc<MediaTools>) {
        let f = Fixture::on(
            Store::open(path).unwrap(),
            LaneOptions::default(),
            Arc::new(StubRouting),
        );
        let tools = Arc::new(f.tools());
        let handler = Handler::new(Services {
            calls: None,
            streams: None,
            objects: f.objects.clone(),
            jobs: f.jobs.clone(),
            usage: Arc::new(Usage::new(f.store.clone(), "reader".into())),
            context: Arc::new(StubContext),
            routing: Arc::new(Idle),
            clock: f.clock.clone(),
        })
        .with_media_tools(tools.clone());
        handler.recover().await.unwrap();
        (f, tools)
    }

    /// What Spending Tracker is asked about an order.
    fn asks_first(task: &mut Task) {
        task.priced = true;
        let spend = MediaSpend::new(
            MediaKind::Image.budget_kind(),
            MediaUse::Alfonso,
            "fixture",
            "example",
            "1 image",
        );
        task.verdict_request = Some(
            VerdictRequest::new(&task.id, cortexkit_role_budget::Kind::Media, 10)
                .with_max_cost_nanos(10)
                .with_agent_id("fixture-agent")
                .with_media(spend),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_older_copy_of_the_store_ends_its_open_work_and_a_start_or_an_update_goes_on() {
        for case in [
            "restart",
            "raised",
            "copy",
            "copy twice",
            "copy and a stop",
            "raised and put back",
            "first public version",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("media.sqlite");
            let backup = dir.path().join("backup.sqlite");
            let (f, tools) = started(&path).await;
            let queue = |f: &Fixture, id: &str| {
                let input = ImageInput::new("sample drawing".into()).with_size("512x512".into());
                let request = SubmitRequest::new(
                    id.into(),
                    Kind::Image,
                    JobInput::Image(input),
                    "example".into(),
                );
                let jobs = f.jobs.clone();
                async move { jobs.submit("alice", request).await.unwrap().job_id }
            };
            let job = queue(&f, "waiting").await;
            let accepted = f.seed(&tools, 2);
            let mut asked = f.seed(&tools, 1);
            asked.status = Status::WaitingApproval;
            asks_first(&mut asked);
            asked.next_reask_at_ms = Some(0);
            tools.save_task(&mut asked).unwrap();
            drop((f, tools));
            let as_an_older_version_left_it = |sql: &str| {
                let store = Store::open(&path).unwrap();
                store.connection().execute_batch(sql).unwrap();
            };
            if case.starts_with("raised") {
                as_an_older_version_left_it(
                    "DROP INDEX media_tasks_due;
                     ALTER TABLE media_tasks DROP COLUMN due_at_ms;
                     DELETE FROM colliculus_migrations
                         WHERE module='media_tasks' AND version=2;",
                );
            }
            std::fs::copy(&path, &backup).unwrap();

            if case == "first public version" {
                as_an_older_version_left_it(
                    "DROP TABLE engine_trials;
                     ALTER TABLE usage_attempts DROP COLUMN sent;
                     ALTER TABLE usage_feed_identity DROP COLUMN paid_attempts;
                     ALTER TABLE usage_feed_identity DROP COLUMN unfinished_void;
                     DELETE FROM colliculus_migrations WHERE module='usage' AND version>4;",
                );
            } else if case == "raised and put back" {
                // Nothing is paid or recorded between the update and its undoing.
                drop(started(&path).await);
                std::fs::copy(&backup, &path).unwrap();
            } else if case.starts_with("copy") {
                // Paid work leaves a record, and the record leaves a mark beside
                // the store. Then the copy takes the store's place.
                let store = Arc::new(Mutex::new(Store::open(&path).unwrap()));
                let usage = Usage::new(store, "reader".into());
                usage.seed_usage_entry(vec![0xff]).await.unwrap();
                drop(usage);
                std::fs::copy(&backup, &path).unwrap();
            }
            if case == "copy twice" {
                drop(started(&path).await);
                std::fs::copy(&backup, &path).unwrap();
            }
            if case == "copy and a stop" {
                // This start gives the feed its new id and gets no further.
                let store = Arc::new(Mutex::new(Store::open(&path).unwrap()));
                Usage::new(store, "reader".into()).startup().await.unwrap();
            }

            let (f, tools) = started(&path).await;
            let job_status = |f: &Fixture, id: &str| {
                let request = StatusRequest::new(id.into());
                let jobs = f.jobs.clone();
                async move { jobs.status("alice", request).await.unwrap() }
            };
            let status = job_status(&f, &job).await;
            f.tick(&tools, 1).await;
            let accepted = tools.tasks.get(&accepted.id).unwrap().unwrap();
            let asked = tools.tasks.get(&asked.id).unwrap().unwrap();
            if matches!(case, "restart" | "raised") {
                assert_eq!(status.status, JobStatus::Queued, "{case}");
                assert_eq!(accepted.status, Status::Running, "{case}");
                assert_eq!(asked.status, Status::WaitingApproval, "{case}");
                assert_eq!(f.calls("budget.verdict").len(), 1);
                assert_eq!(f.calls(ROUTE_SELECT).len(), 1);
                continue;
            }
            assert_eq!(status.status, JobStatus::Failed, "{case}");
            assert_eq!(status.failure.unwrap().code, "module_restarted");
            for task in [&accepted, &asked] {
                assert_eq!(task.status, Status::Failed, "{case}");
                let code = if case == "first public version" {
                    // Nothing of it was sent, and no other copy worked on it.
                    Code::NotStarted
                } else {
                    Code::Interrupted
                };
                assert_eq!(task.code, Some(code), "{case}");
                assert!(task.effect_acknowledged);
            }
            assert!(f.calls("budget.verdict").is_empty());
            assert!(f.calls(ROUTE_SELECT).is_empty());
            let told = f.calls("awaited_work.finish");
            assert_eq!(told.len(), 2);
            assert!(told.iter().all(|call| call["outcome"] == "failed"));

            // Only what the copy held is void. New work survives a restart again.
            let job = queue(&f, "later").await;
            drop((f, tools));
            let (f, _tools) = started(&path).await;
            assert_eq!(job_status(&f, &job).await.status, JobStatus::Queued);
        }
    }

    /// What a start finds in an older copy of the store.
    const COPY: i64 = 1;
    /// What it finds after the update from the first public version.
    const FIRST_UPDATE: i64 = 2;

    fn mark_void(path: &std::path::Path, void: i64) {
        Store::open(path)
            .unwrap()
            .connection()
            .execute("UPDATE usage_feed_identity SET unfinished_void=?1", [void])
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_without_an_answer_is_asked_about_again_and_its_hold_is_released() {
        for (void, status) in [
            (COPY, Status::Checking),
            (COPY, Status::Unresolved),
            (FIRST_UPDATE, Status::Checking),
            (FIRST_UPDATE, Status::Unresolved),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("media.sqlite");
            let (f, tools) = started(&path).await;
            let mut order = f.seed(&tools, 1);
            asks_first(&mut order);
            order.status = status;
            order.open_attempted = false;
            order.visible_at_ms = None;
            order.run.next_cleanup_at_ms = Some(10);
            order.run.reconcile_until_ms = Some(1_000);
            tools.save_task(&mut order).unwrap();
            drop((f, tools));
            mark_void(&path, void);

            let (f, tools) = started(&path).await;
            let kept = tools.tasks.get(&order.id).unwrap().unwrap();
            assert!(kept.status == status, "the start ended it");
            f.peer.script.lock().unwrap().hold = Some("forgotten-hold");
            f.tick(&tools, 10).await;
            assert_eq!(f.calls("budget.verdict"), [json!(order.id)]);
            assert_eq!(f.peer.script.lock().unwrap().releases, ["forgotten-hold"]);
            assert!(tools.tasks.get(&order.id).unwrap().is_none());
            assert!(f.calls(ROUTE_SELECT).is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_older_copy_delivers_what_is_finished_and_ends_only_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let (f, tools) = started(&path).await;
        let task = f.seed(&tools, 4);
        f.tick(&tools, 0).await;
        let ids = |tools: &MediaTools| -> Vec<Uuid> {
            let task = tools.tasks.get(&task.id).unwrap().unwrap();
            task.positions().iter().map(|p| p.client_job_id).collect()
        };
        let jobs = ids(&tools);
        f.done(jobs[0]).await;
        f.tick(&tools, 1).await;
        // The second one is finished, but nobody has collected it yet.
        f.done(jobs[1]).await;
        let mut cancelled = f.seed(&tools, 1);
        cancelled.status = Status::Running;
        cancelled.run.cancel_decided = true;
        tools.save_task(&mut cancelled).unwrap();
        drop((f, tools));
        mark_void(&path, COPY);

        let (f, tools) = started(&path).await;
        f.tick(&tools, 2).await;
        let ended = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(ended.status, Status::Succeeded);
        assert_eq!(ended.artifact_ids().len(), 2);
        assert_eq!(f.calls("artifact.create").len(), 1);
        for position in &ended.positions()[2..] {
            assert!(matches!(
                position.outcome,
                Some(PositionOutcome::Failed(Code::Interrupted))
            ));
        }
        assert_eq!(ids(&tools), jobs);
        assert!(f.calls(ROUTE_SELECT).is_empty());
        let told = f.calls("awaited_work.finish");
        assert_eq!(told.len(), 1);
        assert_eq!(told[0]["outcome"], "done");
        let cancelled = tools.tasks.get(&cancelled.id).unwrap().unwrap();
        assert_eq!(cancelled.status, Status::Cancelled);
        assert_eq!(f.calls("awaited_work.cancel").len(), 1);
    }

    /// As the last process left a job that its provider has accepted.
    fn accepted_by_the_provider(f: &Fixture, client_job_id: Uuid) -> String {
        let (job, _) = f.jobs.lookup_tool_job(client_job_id).unwrap().unwrap();
        let admission = json!({
            "admission":{"id":format!("{job}/1"),"state":"active"},
            "account":{"provider":"fixture","account_id":"account-fixture","credential_id":"fixture-credential","method":"api_key"},
            "pin":{"id":"pin-fixture","generation":1,"affinity_expires_at_ms":0,"admission_valid_until_ms":0,"lease_valid_until_ms":0,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"decision-fixture","policy_version":"1","quota_age_band":"fresh"}
        });
        let store = f.store.lock().unwrap();
        let connection = store.connection();
        connection
            .execute(
                "UPDATE jobs SET status='running', lane_slot='single' WHERE id=?1",
                [&job],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO vendor_jobs VALUES (?1,'{}','https://vendor.invalid',?2,0)",
                [&job, &admission.to_string()],
            )
            .unwrap();
        job
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_goes_on_with_the_accepted_job_and_the_first_update_ends_what_never_began() {
        for updated in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("media.sqlite");
            let (f, tools) = started(&path).await;
            let task = f.seed(&tools, 2);
            f.tick(&tools, 0).await;
            let ids: Vec<_> = tools
                .tasks
                .get(&task.id)
                .unwrap()
                .unwrap()
                .positions()
                .iter()
                .map(|position| position.client_job_id)
                .collect();
            let job = accepted_by_the_provider(&f, ids[0]);
            drop((f, tools));
            if updated {
                mark_void(&path, FIRST_UPDATE);
            }

            let (f, tools) = started(&path).await;
            f.tick(&tools, 1).await;
            let status = f.jobs.lookup_tool_job(ids[0]).unwrap().unwrap().1;
            assert_eq!(status.status, JobStatus::Running);
            assert!(f.jobs.tool_call(&job).is_some());
            assert!(f.calls("route.account_for").is_empty());

            let data = b"made meanwhile";
            let sha256 = format!("{:x}", Sha256::digest(data));
            let image = MediaValue::new("image/png".into(), data.len() as u64, sha256)
                .with_data(STANDARD.encode(data));
            f.done_with(ids[0], JobOutput::Image(ImageOutput::new(vec![image])))
                .await;
            tokio::time::sleep(Duration::from_millis(1)).await;
            let reports = f.calls("route.account_observe");
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0]["kind"], "run_finished");
            assert_eq!(reports[0]["admission_id"], format!("{job}/1"));

            f.tick(&tools, 2).await;
            let task = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(task.artifact_ids().len(), 1);
            assert!(f.artifact() == data);
            if updated {
                assert_eq!(task.status, Status::Succeeded);
                assert!(matches!(
                    task.positions()[1].outcome,
                    Some(PositionOutcome::Failed(Code::NotStarted))
                ));
                assert!(f.calls(ROUTE_SELECT).is_empty());
            } else {
                assert_eq!(task.status, Status::Running);
                assert_eq!(
                    f.calls(ROUTE_SELECT).len(),
                    1,
                    "the second image is ordered"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_provider_job_of_a_task_that_is_gone_is_ended_at_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let (f, tools) = started(&path).await;
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let task = tools.tasks.get(&task.id).unwrap().unwrap();
        let id = task.positions()[0].client_job_id;
        accepted_by_the_provider(&f, id);
        assert!(tools.tasks.delete(&task).unwrap());
        drop((f, tools));
        let (f, _tools) = started(&path).await;
        let status = f.jobs.lookup_tool_job(id).unwrap().unwrap().1;
        assert_eq!(status.failure.unwrap().code, "module_restarted");
    }

    #[test]
    fn a_failed_job_says_what_a_person_can_do() {
        use super::super::restart::failed;
        let failure = |code: &str, detail: Option<(&str, &str)>| {
            let failure = Failure::new(code.into(), RefusalClass::Permanent, "fixture".into());
            match detail {
                Some((name, value)) => failure.with_detail([(name.into(), value.into())].into()),
                None => failure,
            }
        };
        for (failure, expected) in [
            (failure("vendor_billing", None), Code::NoCredit),
            (failure("credential_invalid", None), Code::KeyRefused),
            (failure("credential_missing", None), Code::KeyRefused),
            (failure("credential_unavailable", None), Code::KeyRefused),
            (failure("vendor_rate_limited", None), Code::RateLimited),
            (
                failure("vendor_unavailable", None),
                Code::ProviderUnavailable,
            ),
            (
                failure("vendor_unavailable", Some(("reason", "proxy_unreachable"))),
                Code::ProxyUnreachable,
            ),
            (
                failure("vendor_unavailable", Some(("reason", "expired"))),
                Code::ConnectionUntrusted,
            ),
            (
                failure("vendor_unavailable", Some(("reason", "timed_out"))),
                Code::TookTooLong,
            ),
            (
                failure("engine_unavailable", Some(("reason", "decommissioned"))),
                Code::ModelWithdrawn,
            ),
            (
                failure("vendor_refused", Some(("provider_code", "model_not_found"))),
                Code::ModelWithdrawn,
            ),
            (
                failure("vendor_refused", Some(("provider_code", "unauthorized"))),
                Code::KeyRefused,
            ),
            (
                failure("module_restarted", Some(("reason", "not_started"))),
                Code::NotStarted,
            ),
            (failure("module_restarted", None), Code::Interrupted),
            (
                failure("input_too_large", Some(("limit", "max_duration_ms"))),
                Code::TooLong,
            ),
            (
                failure("input_too_large", Some(("limit", "max_input_bytes"))),
                Code::TooLarge,
            ),
            (
                failure("spend_limit_reached", None),
                Code::SpendLimitReached,
            ),
            (failure("key_limit_reached", None), Code::KeyLimitReached),
            (failure("spend_totals_unsynced", None), Code::SpendUnsynced),
            (
                failure("spend_check_unavailable", None),
                Code::SpendCheckUnavailable,
            ),
            (failure("something_new", None), Code::EngineFailed),
        ] {
            assert!(
                matches!(
                    failed(&failure),
                    Child::Outcome(PositionOutcome::Failed(code)) if code == expected
                ),
                "{failure:?}"
            );
        }
        assert!(Code::ALL
            .iter()
            .all(|code| !code.message().contains("pin ")));
    }

    #[tokio::test(start_paused = true)]
    #[cfg(feature = "test-fakes")]
    async fn an_accepted_order_distinguishes_a_lost_key_from_a_missing_model() {
        use crate::{
            catalog::{fake::RecordingCatalog, CatalogAnswer, CatalogValue},
            peers::fake::{RecordingVault, VaultListReply},
            service::{EngineSets, UnsupportedPublisher},
            vault::{ListedKey, ScopedVault},
        };

        let f = Fixture::new();
        let row = colliculus_engines::rows::compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.kind == Kind::Image && !row.engine.local)
            .unwrap();
        let source = Arc::new(RecordingCatalog::default());
        source.set(
            &row.engine.provider,
            &row.engine.model,
            CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(10),
                value: CatalogValue::Entry(crate::catalog::CatalogEntry {
                    pricing: Default::default(),
                    price_states: row
                        .rate_keys
                        .iter()
                        .map(|rate| (rate.clone(), "priced".into()))
                        .collect(),
                    decommissioned: false,
                    wire_api: Some("https://provider.example".into()),
                }),
            },
        );
        let catalog = Arc::new(
            CatalogService::new(
                f.store.clone(),
                source,
                crate::catalog::fake::ScriptedTrust::verified(),
            )
            .with_rows(std::slice::from_ref(&row)),
        );
        catalog.refresh(&row).await.unwrap();
        let vault = Arc::new(RecordingVault::new());
        let scoped = Arc::new(ScopedVault::new(vault.clone()));
        let sets = Arc::new(EngineSets::new(
            vec![row.clone()],
            scoped.clone(),
            catalog,
            Arc::new(UnsupportedPublisher),
        ));
        let tools = f.tools().with_engine_sets(sets.clone());
        let mut task = f.seed(&tools, 1);
        task.model = row.engine.model.clone();
        task.run.catalog_provider = Some(row.engine.provider.clone());
        task.priced = true;
        let binding = EngineBinding {
            engine: row.engine.clone(),
            account_provider: task.provider.clone(),
            video_reference_count: row.video_reference_count,
        };
        *f.bindings.write().unwrap() = vec![binding];
        assert!(tools.binding(&task).is_ok());
        f.bindings.write().unwrap().clear();
        assert_eq!(tools.binding(&task).err(), Some(Code::PinUnavailable));

        for usable in [false, true] {
            vault.script_list(vec![VaultListReply::Entries(vec![ListedKey {
                credential_id: "invented-credential".into(),
                provider_ids: vec![task.provider.clone()],
                fusiform_provider_id: Some(row.engine.provider.clone()),
                usable,
                hosts: Some(vec!["elsewhere.example".into()]),
            }])]);
            assert!(sets.inventory.refresh(scoped.as_ref()).await);
            assert_eq!(tools.binding(&task).err(), Some(Code::KeyRefused));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_sent_result_that_cannot_be_saved_has_a_distinct_terminal_message() {
        for (disk_full, unsent, expected_code, expected_message) in [
            (false, false, "result_not_saved", "The provider answered, but Voice and Media couldn't save the result. The provider has probably charged for it. Ask before you try again."),
            (true, false, "result_not_saved", "The provider answered, but Voice and Media couldn't save the result. The provider has probably charged for it. The disk is full. Ask before you try again."),
            (true, true, "engine_failed", "The media engine could not complete the request."),
        ] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let running = tools.tasks.get(&task.id).unwrap().unwrap();
            let (job, _) = f.jobs.lookup_tool_job(running.positions()[0].client_job_id).unwrap().unwrap();
            let mut failure = Failure::new("attempt_accounting_failed".into(), RefusalClass::Transient, "fixture failure".into());
            if disk_full {
                failure = failure.with_detail([("reason".into(), "disk_full".into())].into());
            }
            if unsent {
                colliculus_core::jobs::mark_unsent(&mut failure);
            }
            f.jobs.finish(&job, Err(failure)).await.unwrap();
            f.tick(&tools, 100).await;
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(ended.status, Status::Failed);
            assert_eq!(ended.failure_reason(), Some((expected_code, expected_message)));
        }
        assert!(!Code::ResultNotSaved.retryable());
    }

    #[tokio::test(start_paused = true)]
    async fn a_partly_finished_order_names_the_failure_of_the_missing_part() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        task = tools.tasks.get(&task.id).unwrap().unwrap();
        for code in Code::ALL {
            tools.position_mut(&mut task, 0).unwrap().outcome =
                Some(PositionOutcome::Failed(*code));
            assert_eq!(
                task.failures().collect::<Vec<_>>(),
                [(code.as_str(), code.message())]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_task_store_reports_disk_full_as_not_retryable() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        let store = f.store.lock().unwrap();
        let db = store.connection();
        db.execute_batch(
            "CREATE TABLE fixture_pages (body BLOB);
            CREATE TRIGGER consume_pages BEFORE INSERT ON media_tasks
            BEGIN INSERT INTO fixture_pages VALUES (zeroblob(1048576)); END;",
        )
        .unwrap();
        let pages: i64 = db
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        db.pragma_update(None, "max_page_count", pages).unwrap();
        drop(store);
        task.id = Uuid::new_v4().to_string();

        let code = tools.tasks.insert(&task).unwrap_err();
        assert_eq!(code.as_str(), "disk_full");
        assert_eq!(code.message(), "The disk of this computer is full, so Voice and Media can't save anything. Ask the person to make room, then try again.");
        assert!(!code.retryable());
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_failed_task_names_what_was_made() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 2);
        f.tick(&tools, 0).await;
        let mut running = tools.tasks.get(&task.id).unwrap().unwrap();
        tools.position_mut(&mut running, 0).unwrap().outcome =
            Some(PositionOutcome::Sealed("art_000000000000abcd".into()));
        running.end(Status::Failed, Some(Code::Interrupted), 1);
        tools.save_task(&mut running).unwrap();
        f.tick(&tools, 1).await;
        assert_eq!(
            f.calls("awaited_work.finish")[0]["summary"],
            format!(
                "interrupted: {} Already made: art_000000000000abcd",
                Code::Interrupted.message()
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_delivered_file_expires_while_the_task_still_works_on_the_next_one() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 2);
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        f.done_with_file(running.positions()[0].client_job_id).await;
        assert_eq!(f.objects.next_timer_ms().await.unwrap(), None);
        f.tick(&tools, 101).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(running.status, Status::Running);
        assert_eq!(running.artifact_ids().len(), 1);
        assert_eq!(
            f.objects.next_timer_ms().await.unwrap(),
            Some(HOUR_MS + 101)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_that_ends_without_delivery_lets_go_of_its_file() {
        for gone in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let mut running = tools.tasks.get(&task.id).unwrap().unwrap();
            f.done_with_file(running.positions()[0].client_job_id).await;
            assert_eq!(f.objects.next_timer_ms().await.unwrap(), None);
            running.run.cancel_decided = !gone;
            running.run.gone = gone;
            running.run.effect_abandoned = gone;
            tools.save_task(&mut running).unwrap();
            f.tick(&tools, 500).await;
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert!(ended.status.terminal());
            assert!(f.calls("artifact.create").is_empty());
            assert_eq!(
                f.objects.next_timer_ms().await.unwrap(),
                Some(HOUR_MS + 500)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn restart_delivers_done_child_and_rechecks_privacy_with_the_same_ids() {
        for refuse_pin in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 3);
            f.tick(&tools, 0).await;
            let first = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(first.status, Status::Running);
            let ids: Vec<_> = first
                .positions()
                .iter()
                .map(|pos| pos.client_job_id)
                .collect();
            f.done(ids[0]).await;
            drop(tools);
            let mut tools = f.tools();
            tools.config.privacy.insert(
                Kind::Image,
                cortexkit_role_media::bias::PrivacyRule::new(MediaPrivacy::LocalOnly, false),
            );
            if refuse_pin {
                f.peer
                    .script
                    .lock()
                    .unwrap()
                    .errors
                    .push_back((ROUTE_SELECT, refused("pin_unavailable")));
            }
            tools.recover().await.unwrap();
            f.tick(&tools, 1).await;
            let selects = f.calls(ROUTE_SELECT);
            assert_eq!(selects.len(), 2);
            assert_eq!(selects[0]["privacy"], "remote_allowed");
            assert_eq!(selects[1]["privacy"], "local_only");
            assert_eq!(selects[1]["requirements"]["size"], "512x512");
            assert_eq!(selects[1]["pin"], "fixture/example");
            if !refuse_pin {
                f.done(ids[1]).await;
                f.tick(&tools, 101).await;
                f.done(ids[2]).await;
                f.tick(&tools, 201).await;
                // Routing counts one job per decision, so each image asks for its own.
                assert_eq!(f.calls(ROUTE_SELECT).len(), 3);
            }
            let result = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(result.status, Status::Succeeded);
            assert_eq!(
                result.reply()["failed_count"],
                if refuse_pin { 2 } else { 0 }
            );
            assert_eq!(result.artifact_ids().len(), if refuse_pin { 1 } else { 3 });
            assert!(result.input.is_none());
            assert_eq!(
                result
                    .positions()
                    .iter()
                    .map(|p| p.client_job_id)
                    .collect::<Vec<_>>(),
                ids
            );
            assert_eq!(f.calls("artifact.create")[0]["title"], "Image 1 of 3");
            assert_eq!(f.calls("awaited_work.finish").len(), 1);
            assert!(result.effect_acknowledged);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_task_that_could_not_be_saved_at_the_start_is_not_looked_at_for_ever() {
        const DAY_MS: u64 = 86_400_000;
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.end(Status::Failed, Some(Code::EngineFailed), 0);
        tools.save_task(&mut task).unwrap();
        let sql = |sql: &str| {
            let store = f.store.lock().unwrap();
            store.connection().execute_batch(sql).unwrap();
        };
        sql(
            "CREATE TEMP TRIGGER fixture_busy BEFORE UPDATE ON media_tasks
             BEGIN SELECT RAISE(FAIL, 'fixture busy'); END;",
        );
        f.clock.0.store(DAY_MS, Ordering::SeqCst);
        let tools = f.tools();
        tools.recover().await.unwrap();
        sql("DROP TRIGGER fixture_busy;");
        let again = DAY_MS + 5_000;
        assert_eq!(tools.next_timer().unwrap(), Some(again));
        // Not even a look that some other way left behind keeps it due.
        tools.look_later(&task.id, Vec::new());
        f.tick(&tools, again).await;
        let settled = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(settled.settled_at_ms, Some(again));
        assert_eq!(tools.next_timer().unwrap(), Some(again + DAY_MS));
        f.tick(&tools, again + DAY_MS).await;
        assert!(tools.tasks.get(&task.id).unwrap().is_none());
        assert_eq!(tools.next_timer().unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_task_is_written_once_and_goes_on_as_soon_as_its_job_ends() {
        let f = Fixture::new();
        let tools = f.tools();
        // Records that this version can't read. Reading one would hold it off.
        for n in 0..1_000 {
            f.store
                .lock()
                .unwrap()
                .connection()
                .execute(
                    "INSERT INTO media_tasks(id, revision, record) VALUES (?1, 0, ?2)",
                    (format!("later-{n}"), r#"{"due_at_ms":600000}"#),
                )
                .unwrap();
        }
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let written = tools.tasks.get(&task.id).unwrap().unwrap();
        for now in (5_000..=60_000).step_by(5_000) {
            assert_eq!(tools.next_timer().unwrap(), Some(now));
            f.tick(&tools, now).await;
        }
        let waiting = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(waiting.revision, written.revision);
        assert!(tools.step_retries.lock().unwrap().is_empty());

        // The end is noticed whether it comes before or while somebody listens.
        let mut ended = std::pin::pin!(tools.job_ended());
        std::future::poll_fn(|cx| {
            assert!(ended.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        f.done(written.positions()[0].client_job_id).await;
        tokio::time::timeout(Duration::from_secs(1), ended)
            .await
            .unwrap();
        assert_eq!(tools.next_timer().unwrap(), Some(0));
        f.tick(&tools, 60_001).await;
        let done = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(done.status, Status::Succeeded);
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_saved_without_its_time_is_looked_at_once_and_an_unreadable_one_never_again() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.end(Status::Failed, Some(Code::EngineFailed), 0);
        task.effect_acknowledged = true;
        task.settled_at_ms = Some(0);
        tools.save_task(&mut task).unwrap();
        let retained = Some(86_400_000);
        assert_eq!(tools.next_timer().unwrap(), retained);
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(
                r#"UPDATE media_tasks SET record=json_remove(record, '$.due_at_ms');
                   INSERT INTO media_tasks(id, revision, record) VALUES ('a', 0, '{'), ('b', 0, '{}');"#,
            )
            .unwrap();
        assert_eq!(tools.next_timer().unwrap(), Some(0));
        f.tick(&tools, 1).await;
        assert_eq!(tools.next_timer().unwrap(), retained);
        assert!(tools.tasks.get(&task.id).unwrap().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_code_of_a_newer_version_leaves_the_task_and_its_result_readable() {
        use colliculus_core::jobs::JobReaders;

        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let set = |field: &str| {
            let store = f.store.lock().unwrap();
            let sql = "UPDATE media_tasks SET record=json_set(record, ?1, 'invented_later')";
            assert_eq!(store.connection().execute(sql, [field]).unwrap(), 1);
        };
        set("$.checked.positions[0].delivery_retry");
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        let job = running.positions()[0].client_job_id.to_string();
        let unread = UnfinishedTasks
            .unread(f.store.lock().unwrap().connection())
            .unwrap();
        assert!(unread.contains(&job), "its result has to be kept");

        let mut ended = running;
        ended.end(Status::Failed, Some(Code::EngineFailed), 0);
        tools.save_task(&mut ended).unwrap();
        set("$.code");
        let reply = tools.tasks.get(&task.id).unwrap().unwrap().reply();
        assert_eq!(reply["status"], "failed");
        assert_eq!(reply["code"], "unknown");
        assert_eq!(reply["message"], Code::Unknown.message());
    }

    #[tokio::test(start_paused = true)]
    async fn an_approval_waits_while_the_chat_cannot_be_reached() {
        let f = Fixture::new();
        *f.peer.script.lock().unwrap() = Script {
            open_errors: [("prefrontal", PeerError::Unavailable)].into(),
            hold: Some("approved-hold"),
            ..Script::default()
        };
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.status = Status::WaitingApproval;
        asks_first(&mut task);
        task.next_reask_at_ms = Some(0);
        tools.save_task(&mut task).unwrap();

        f.tick(&tools, 0).await;
        let waiting = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(waiting.status, Status::WaitingApproval);
        assert!(f.calls("budget.verdict").is_empty());
        assert_eq!(tools.next_timer().unwrap(), Some(30_000));

        f.tick(&tools, 30_000).await;
        let approved = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(approved.status, Status::Running);
        assert_eq!(approved.hold_id, Some(Hold::legacy("approved-hold")));
        assert_eq!(f.calls("budget.verdict").len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_approved_task_waits_for_routing_and_the_wait_survives_a_restart() {
        let named =
            |code: &str, detail: Value| PeerError::Refused(json!({"code":code, "detail":detail}));
        let select = |error| Script {
            errors: [(ROUTE_SELECT, error)].into(),
            ..Script::default()
        };
        let open = |good_opens, error| Script {
            open_errors: [("striatum", error)].into(),
            good_opens,
            ..Script::default()
        };
        for (script, again) in [
            (
                select(named("routing_not_ready", json!({"retry_after_ms":7_000}))),
                7_000,
            ),
            (
                select(named("catalog_withdrawn", json!({"state":"withdrawn"}))),
                5_000,
            ),
            (
                select(named(
                    "account_selection_unavailable",
                    json!({"retry_after_s":3}),
                )),
                3_000,
            ),
            (
                select(named("pin_unavailable", json!({"reset_at_ms":9_000}))),
                9_000,
            ),
            (select(PeerError::Unavailable), 5_000),
            (open(0, PeerError::Unavailable), 5_000),
            (open(0, refused("target_unavailable")), 5_000),
            (open(1, refused("module_warming")), 5_000),
        ] {
            for cancel in [false, true] {
                let f = Fixture::new();
                *f.peer.script.lock().unwrap() = Script {
                    errors: script.errors.clone(),
                    open_errors: script.open_errors.clone(),
                    good_opens: script.good_opens,
                    ..Script::default()
                };
                let tools = f.tools();
                let task = f.seed(&tools, 1);
                f.tick(&tools, 0).await;
                assert_eq!(tools.next_timer().unwrap(), Some(again));
                let asked = f.calls(ROUTE_SELECT).len();
                let tools = f.tools();
                tools.recover().await.unwrap();
                assert_eq!(tools.next_timer().unwrap(), Some(again));
                f.tick(&tools, again - 1).await;
                let waiting = tools.tasks.get(&task.id).unwrap().unwrap();
                assert_eq!(waiting.status, Status::Running);
                assert_eq!(f.calls(ROUTE_SELECT).len(), asked);
                if cancel {
                    let owner = waiting.owner.clone();
                    let reply = tools.cancel(&owner, waiting).await.unwrap();
                    assert_eq!(reply["status"], "cancelled");
                    continue;
                }
                f.tick(&tools, again).await;
                let id = waiting.positions()[0].client_job_id;
                assert!(f.jobs.lookup_tool_job(id).unwrap().is_some());
            }
        }
        for (script, code) in [
            (select(named("no_route", json!({}))), Code::PinUnavailable),
            // It comes back, but only after this task has run out of time.
            (
                select(named("pin_unavailable", json!({"reset_at_ms":RUN_MAX_MS}))),
                Code::PinUnavailable,
            ),
            (select(PeerError::InvalidReply), Code::PinUnavailable),
            (
                open(0, refused("scope_not_carrier")),
                Code::ScopeUnavailable,
            ),
        ] {
            let f = Fixture::new();
            *f.peer.script.lock().unwrap() = script;
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(ended.status, Status::Failed);
            assert_eq!(ended.code, Some(code));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_accepted_task_waits_after_a_start_until_its_engine_is_declared() {
        let f = Fixture::new();
        let declared = std::mem::take(&mut *f.bindings.write().unwrap());
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        tools.recover().await.unwrap();
        f.tick(&tools, 0).await;
        assert_eq!(tools.next_timer().unwrap(), Some(RETRY_MS));
        f.tick(&tools, ENGINES_MS - 1).await;
        let waiting = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(waiting.status, Status::Running);
        assert!(f.calls(ROUTE_SELECT).is_empty());
        *f.bindings.write().unwrap() = declared;
        f.tick(&tools, ENGINES_MS - 1 + RETRY_MS).await;
        assert_eq!(f.decisions(), ["decision-1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_job_that_failed_before_anything_was_sent_is_made_again_after_a_pause() {
        let failure = |code: &str, class: &RefusalClass, unsent| {
            let mut failure = Failure::new(code.into(), class.clone(), "fixture".into());
            if unsent {
                mark_unsent(&mut failure);
            }
            failure
        };
        let (permanent, transient) = (RefusalClass::Permanent, RefusalClass::Transient);
        for (failure, code) in [
            (failure("credential_unavailable", &transient, true), None),
            (failure("catalog_withdrawn", &permanent, true), None),
            (
                failure("price_changed", &permanent, true),
                Some(Code::PriceChanged),
            ),
            // It may have reached the provider.
            (
                failure("vendor_unavailable", &transient, false),
                Some(Code::ProviderUnavailable),
            ),
            (
                failure("module_restarted", &transient, false),
                Some(Code::Interrupted),
            ),
        ] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            let position = |tools: &MediaTools| {
                let task = tools.tasks.get(&task.id).unwrap().unwrap();
                task.positions()[0].client_job_id
            };
            let fail = |id: Uuid| {
                let (job, _) = f.jobs.lookup_tool_job(id).unwrap().unwrap();
                let (jobs, failure) = (f.jobs.clone(), failure.clone());
                async move { jobs.finish(&job, Err(failure)).await.unwrap() }
            };
            f.tick(&tools, 0).await;
            let mut now = 0;
            let mut jobs = vec![position(&tools)];
            for again in 1..=2 {
                fail(jobs[again - 1]).await;
                now += 1;
                f.tick(&tools, now).await;
                if let Some(code) = code {
                    let ended = tools.tasks.get(&task.id).unwrap().unwrap();
                    assert_eq!(ended.status, Status::Failed);
                    assert_eq!(ended.code, Some(code));
                    assert_eq!(f.decisions().len(), 1);
                    break;
                }
                // Each time it waits first, also the second time in a row.
                assert_eq!(f.decisions().len(), again);
                assert_eq!(tools.next_timer().unwrap(), Some(now + RETRY_MS));
                now += RETRY_MS;
                f.tick(&tools, now).await;
                assert_eq!(f.decisions().len(), again + 1);
                jobs.push(position(&tools));
                assert_ne!(jobs[again], jobs[again - 1]);
            }
            if code.is_none() {
                f.done(jobs[2]).await;
                f.tick(&tools, now + 1).await;
                let ended = tools.tasks.get(&task.id).unwrap().unwrap();
                assert_eq!(ended.status, Status::Succeeded);
                assert!(ended.input.is_none());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_stops_waiting_before_its_hold_runs_out_but_still_delivers() {
        const LAST_MS: u64 = HOUR_MS - HOLD_MARGIN_MS;
        for made in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let mut task = f.seed(&tools, 1);
            task.hold_id = Some(Hold::legacy("fixture-hold"));
            task.run.hold_expires_at_ms = Some(HOUR_MS);
            tools.save_task(&mut task).unwrap();
            if !made {
                let mut script = f.peer.script.lock().unwrap();
                let absent = (ROUTE_SELECT, PeerError::Unavailable);
                script.errors.extend([absent.clone(), absent]);
            }
            f.tick(&tools, 0).await;
            if made {
                let running = tools.tasks.get(&task.id).unwrap().unwrap();
                f.done(running.positions()[0].client_job_id).await;
            } else {
                f.tick(&tools, LAST_MS - 1_000).await;
                assert_eq!(tools.next_timer().unwrap(), Some(LAST_MS));
            }
            let asked = f.calls(ROUTE_SELECT).len();
            f.tick(&tools, LAST_MS).await;
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(f.calls(ROUTE_SELECT).len(), asked);
            assert_eq!(f.peer.script.lock().unwrap().releases, ["fixture-hold"]);
            if made {
                assert_eq!(ended.status, Status::Succeeded);
            } else {
                assert_eq!(ended.status, Status::Failed);
                assert_eq!(ended.code, Some(Code::DeadlineExceeded));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_result_is_read_again_after_a_passing_error() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        let bytes = f.done_with_file(running.positions()[0].client_job_id).await;
        let sql = |sql: &str| {
            let store = f.store.lock().unwrap();
            store.connection().execute_batch(sql).unwrap();
        };
        sql(
            "CREATE TEMP TRIGGER fixture_busy BEFORE UPDATE ON object_values
             BEGIN SELECT RAISE(FAIL, 'fixture busy'); END;",
        );
        f.tick(&tools, 100).await;
        sql("DROP TRIGGER fixture_busy;");
        assert!(f.calls("artifact.create").is_empty());
        assert_eq!(tools.next_timer().unwrap(), Some(100 + RETRY_MS));
        f.tick(&tools, 100 + RETRY_MS).await;
        let ended = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(ended.status, Status::Succeeded);
        assert!(f.artifact() == bytes);
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_result_gets_an_hour_of_tries_after_the_first_that_failed() {
        for gives_up in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let running = tools.tasks.get(&task.id).unwrap().unwrap();
            f.done(running.positions()[0].client_job_id).await;
            // The computer was off for longer than the task had.
            let back = 3 * RUN_MAX_MS;
            let fail = || {
                let mut script = f.peer.script.lock().unwrap();
                script
                    .errors
                    .push_back(("artifact.create", PeerError::Unavailable));
            };
            fail();
            f.tick(&tools, back).await;
            assert_eq!(tools.next_timer().unwrap(), Some(back + RETRY_MS));
            if gives_up {
                fail();
                f.tick(&tools, back + HOUR_MS - 1).await;
                f.tick(&tools, back + HOUR_MS - 1 + RETRY_MS).await;
            } else {
                f.tick(&tools, back + RETRY_MS).await;
            }
            let ended = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(f.calls("artifact.create").len(), 2);
            if gives_up {
                assert_eq!(ended.status, Status::Failed);
                assert_eq!(ended.code, Some(Code::ArtifactUnavailable));
            } else {
                assert_eq!(ended.status, Status::Succeeded);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn each_image_has_its_own_decision_and_only_a_repeated_try_uses_it_again() {
        let f = Fixture::new();
        let tools = f.tools();
        // The first image gets a decision, but then the route for its job fails.
        {
            let mut script = f.peer.script.lock().unwrap();
            script.good_opens = 1;
            script
                .open_errors
                .push_back(("striatum", PeerError::Unavailable));
        }
        let task = f.seed(&tools, 2);
        f.tick(&tools, 0).await;
        assert_eq!(f.calls(ROUTE_SELECT).len(), 1);
        assert!(f.decisions().is_empty());
        f.tick(&tools, 5_000).await;
        assert_eq!(f.calls(ROUTE_SELECT).len(), 1);
        assert_eq!(f.decisions(), ["decision-1"]);
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        f.done(running.positions()[0].client_job_id).await;
        f.tick(&tools, 5_001).await;
        assert_eq!(f.decisions(), ["decision-1", "decision-2"]);
        let selects = f.calls(ROUTE_SELECT);
        assert_eq!(selects[0]["pin"], selects[1]["pin"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_does_not_describe_itself_leaves_what_routing_said_before() {
        struct Silent;
        #[async_trait]
        impl PeerTransport for Silent {
            async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, PeerError> {
                std::future::pending().await
            }
        }
        struct Known;
        #[async_trait]
        impl RoutingService for Known {
            async fn capability_groups(&self) -> Option<Vec<String>> {
                Some(vec!["account_observe_failure".into()])
            }
        }
        let f = Fixture::with_routing(LaneOptions::default(), Arc::new(Known));
        let tools = f.tools();
        let lane = tools.lane.as_ref().unwrap();
        for _ in 0..2 {
            assert_eq!(
                lane.report_groups(Arc::new(Silent)).await,
                Some(vec!["account_observe_failure".to_owned()])
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_an_order_with_its_child_still_queued_releases_an_unused_hold() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.hold_id = Some(Hold::legacy("fixture-hold"));
        tools.save_task(&mut task).unwrap();
        f.tick(&tools, 0).await;
        let task = tools.tasks.get(&task.id).unwrap().unwrap();
        let (_, child) = f
            .jobs
            .lookup_tool_job(task.positions()[0].client_job_id)
            .unwrap()
            .unwrap();
        assert_eq!(child.status, JobStatus::Queued);
        let reply = tools.cancel(&task.owner.clone(), task).await.unwrap();
        assert_eq!(reply["status"], "cancelled");
        let script = f.peer.script.lock().unwrap();
        assert_eq!(script.releases, ["fixture-hold"]);
        assert_eq!(script.release_uses, [ReleaseUse::NothingSent]);
    }

    #[tokio::test(start_paused = true)]
    async fn durable_cancel_wins_before_checks_and_before_delivery_of_a_done_child() {
        for done_child in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let mut task = f.seed(&tools, 2);
            if done_child {
                f.tick(&tools, 0).await;
                task = tools.tasks.get(&task.id).unwrap().unwrap();
                f.done(task.positions()[0].client_job_id).await;
            } else {
                task.status = Status::Running;
                // Checks would fail if restart ignored the cancel marker.
                task.input = None;
            }
            task.hold_id = Some(Hold::legacy("fixture-hold"));
            task.run.cancel_decided = true;
            tools.save_task(&mut task).unwrap();
            let tools = f.tools();
            tools.recover().await.unwrap();
            f.tick(&tools, 1).await;
            let result = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(result.status, Status::Cancelled);
            assert_eq!(f.calls(ROUTE_SELECT).len(), usize::from(done_child));
            assert!(f.calls("artifact.create").is_empty());
            assert!(f.calls("awaited_work.finish").is_empty());
            assert_eq!(f.calls("awaited_work.cancel").len(), 1);
            let script = f.peer.script.lock().unwrap();
            assert_eq!(script.releases, ["fixture-hold"]);
            assert_eq!(
                script.release_uses,
                [if done_child {
                    ReleaseUse::MayHaveBeenSent
                } else {
                    ReleaseUse::NothingSent
                }]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn scope_ended_refreshes_epoch_and_a_gone_alfonso_discards_sealed_ids() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 2);
        {
            let mut script = f.peer.script.lock().unwrap();
            script.open_errors.extend([
                ("striatum", refused("scope_changed")),
                ("striatum", refused("scope_ended")),
                ("striatum", refused("scope_ended")),
            ]);
            script.descriptions.extend([
                ScopeDescription {
                    status: ScopeStatus::NotLive,
                    owner_synced: false,
                    epoch: None,
                    agent: None,
                    project: None,
                },
                ScopeDescription {
                    status: ScopeStatus::Live,
                    owner_synced: true,
                    epoch: Some(8),
                    agent: Some("fixture-agent".into()),
                    project: None,
                },
            ]);
        }
        f.tick(&tools, 0).await;
        let mut running = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(running.scope().scope_epoch, Some(8));
        running.hold_id = Some(Hold::legacy("fixture-hold"));
        tools.save_task(&mut running).unwrap();
        let second = running.positions()[1].client_job_id;
        f.done(running.positions()[0].client_job_id).await;
        f.peer
            .script
            .lock()
            .unwrap()
            .open_errors
            .push_back(("striatum", refused("scope_not_live")));
        f.tick(&tools, 100).await;
        assert!(f.jobs.lookup_tool_job(second).unwrap().is_none());
        let result = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(result.status, Status::Failed);
        assert_eq!(result.code, Some(Code::ScopeUnavailable));
        assert!(result.artifact_ids().is_empty());
        assert!(result.run.effect_abandoned);
        assert_eq!(result.settled_at_ms, Some(100));
        assert!(f.calls("awaited_work.finish").is_empty());
        assert_eq!(f.calls("artifact.create").len(), 1);
        let tools = f.tools();
        tools.recover().await.unwrap();
        assert_eq!(
            f.calls("awaited_work.sync").last().unwrap()["open"],
            json!([])
        );
        assert_eq!(f.peer.script.lock().unwrap().releases, ["fixture-hold"]);
        f.tick(&tools, 86_400_100).await;
        assert!(tools.tasks.get(&task.id).unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_retry_keeps_payload_and_deadline_across_restart() {
        for expired in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let mut task = f.seed(&tools, 1);
            task.end(Status::Failed, Some(Code::PinUnavailable), 10);
            tools.save_task(&mut task).unwrap();
            f.peer
                .script
                .lock()
                .unwrap()
                .errors
                .push_back(("awaited_work.finish", PeerError::Unavailable));
            f.tick(&tools, 10).await;
            let before = f.calls("awaited_work.finish");
            assert_eq!(before.len(), 1);
            f.tick(&tools, 30_009).await;
            assert_eq!(f.calls("awaited_work.finish"), before);
            let now = if expired { 86_400_010 } else { 30_010 };
            f.clock.0.store(now, Ordering::SeqCst);
            let tools = f.tools();
            tools.recover().await.unwrap();
            let sync = f.calls("awaited_work.sync");
            assert_eq!(
                sync.last().unwrap()["open"],
                if expired { json!([]) } else { json!([task.id]) }
            );
            f.tick(&tools, now).await;
            let calls = f.calls("awaited_work.finish");
            assert_eq!(calls.len(), if expired { 1 } else { 2 });
            assert!(calls.iter().all(|call| *call == before[0]));
            let result = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(result.code, Some(Code::PinUnavailable));
            assert_eq!(result.terminal_at_ms, Some(10));
            assert_eq!(result.settled_at_ms, Some(now));
            assert_eq!(result.run.effect_abandoned, expired);
            assert_eq!(result.effect_acknowledged, !expired);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn restart_recreates_unsealed_output_without_selecting_a_withdrawn_engine() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let mut running = tools.tasks.get(&task.id).unwrap().unwrap();
        f.done(running.positions()[0].client_job_id).await;
        tools.position_mut(&mut running, 0).unwrap().created = Some("art_000000000000abcd".into());
        tools.save_task(&mut running).unwrap();
        assert!(running.artifact_ids().is_empty());
        f.bindings.write().unwrap().clear();
        let tools = f.tools();
        tools.recover().await.unwrap();
        f.tick(&tools, 1).await;
        let result = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(f.calls(ROUTE_SELECT).len(), 1);
        assert_eq!(f.calls("artifact.create")[0]["title"], "Image");
        assert_eq!(result.status, Status::Succeeded);
        assert_eq!(result.artifact_ids(), ["art_0000000000000001"]);
    }

    #[tokio::test(start_paused = true)]
    async fn withdrawn_binding_fails_unsent_position_without_discarding_the_output() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 2);
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        f.done(running.positions()[0].client_job_id).await;
        f.bindings.write().unwrap().clear();
        // Long enough after the start for every engine to be declared.
        f.tick(&tools, ENGINES_MS).await;
        let done = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(done.status, Status::Succeeded);
        assert_eq!(done.artifact_ids(), ["art_0000000000000001"]);
        assert!(matches!(
            done.positions()[1].outcome,
            Some(PositionOutcome::Failed(Code::PinUnavailable))
        ));
        assert!(f
            .jobs
            .lookup_tool_job(done.positions()[1].client_job_id)
            .unwrap()
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn paid_artifact_delivery_retries_with_backoff_but_not_after_the_deadline() {
        for expire in [false, true] {
            let f = Fixture::new();
            let tools = f.tools();
            let task = f.seed(&tools, 1);
            f.tick(&tools, 0).await;
            let running = tools.tasks.get(&task.id).unwrap().unwrap();
            f.done(running.positions()[0].client_job_id).await;
            f.peer
                .script
                .lock()
                .unwrap()
                .errors
                .push_back(("artifact.create", PeerError::Unavailable));
            f.tick(&tools, 100).await;
            let pending = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(pending.status, Status::Running);
            assert!(pending.positions()[0].outcome.is_none());
            f.tick(&tools, 100 + RETRY_MS - 1).await;
            assert_eq!(f.calls("artifact.create").len(), 1);
            f.tick(&tools, if expire { RUN_MAX_MS } else { 100 + RETRY_MS })
                .await;
            let done = tools.tasks.get(&task.id).unwrap().unwrap();
            if expire {
                assert_eq!(done.status, Status::Failed);
                assert_eq!(done.code, Some(Code::ArtifactUnavailable));
                assert_eq!(f.calls("artifact.create").len(), 1);
            } else {
                assert_eq!(done.status, Status::Succeeded);
                assert_eq!(done.artifact_ids(), ["art_0000000000000001"]);
                assert_eq!(f.calls("artifact.create").len(), 2);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queue_full_retries_the_same_position_within_its_deadline() {
        let f = Fixture::with_options(LaneOptions {
            queue_depth: 1,
            queue_full_retry_ms: 725,
            ..LaneOptions::default()
        });
        let tools = f.tools();
        let first = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let second = f.seed(&tools, 1);
        f.tick(&tools, 0).await;
        let row = tools.tasks.get(&second.id).unwrap().unwrap();
        assert_eq!(row.status, Status::Running);
        let client_id = row.positions()[0].client_job_id;
        assert!(row.positions()[0].outcome.is_none());
        assert!(f.jobs.lookup_tool_job(client_id).unwrap().is_none());
        f.done(tools.tasks.get(&first.id).unwrap().unwrap().positions()[0].client_job_id)
            .await;
        f.tick(&tools, 724).await;
        assert!(f.jobs.lookup_tool_job(client_id).unwrap().is_none());
        f.tick(&tools, 725).await;
        assert!(f.jobs.lookup_tool_job(client_id).unwrap().is_some());
        f.done(client_id).await;
        f.tick(&tools, 825).await;
        assert_eq!(
            tools.tasks.get(&second.id).unwrap().unwrap().status,
            Status::Succeeded
        );
    }

    #[tokio::test(start_paused = true)]
    async fn restart_never_retries_a_recorded_insert_refusal_and_distinguishes_interruption() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 3);
        f.tick(&tools, 0).await;
        let first = tools.tasks.get(&task.id).unwrap().unwrap();
        let ids: Vec<_> = first
            .positions()
            .iter()
            .map(|pos| pos.client_job_id)
            .collect();
        f.done(ids[0]).await;
        f.store.lock().unwrap().connection().execute_batch(&format!(
            "CREATE TEMP TRIGGER fixture_insert_refusal BEFORE INSERT ON jobs WHEN NEW.client_job_id='{}' BEGIN SELECT RAISE(FAIL, 'fixture insert refusal'); END;", ids[1]
        )).unwrap();
        f.tick(&tools, 100).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        assert!(matches!(
            running.positions()[1].outcome,
            Some(PositionOutcome::SubmitRefused(ref code)) if code == "job_store_unavailable"
        ));
        assert!(f.jobs.lookup_tool_job(ids[1]).unwrap().is_none());
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch("DROP TRIGGER fixture_insert_refusal;")
            .unwrap();
        f.jobs.startup().await.unwrap();
        let tools = f.tools();
        tools.recover().await.unwrap();
        f.tick(&tools, 101).await;
        let result = tools.tasks.get(&task.id).unwrap().unwrap();
        assert!(matches!(
            result.positions()[1].outcome,
            Some(PositionOutcome::SubmitRefused(ref code)) if code == "job_store_unavailable"
        ));
        assert!(matches!(
            result.positions()[2].outcome,
            Some(PositionOutcome::Failed(Code::NotStarted))
        ));
        assert!(f.jobs.lookup_tool_job(ids[1]).unwrap().is_none());
        assert_eq!(result.reply()["failed_count"], 2);
        // One decision for each of the three images, and none after the restart.
        assert_eq!(f.calls(ROUTE_SELECT).len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn budget_other_key_media_order_keeps_its_refusal_or_stores_the_rebound_hold() {
        use crate::budget::tests::{key_limit, Fake, OtherKeyDenial as Denial};
        use colliculus_core::{jobs::KeyCheck, routing::other_key};
        use cortexkit_role_routing::account::{AccountForAnswer, AccountForRequest};

        struct Router(bool);
        #[async_trait]
        impl RoutingService for Router {
            async fn capability_groups(&self) -> Option<Vec<String>> {
                Some(if self.0 {
                    vec!["media_other_key".into()]
                } else {
                    vec![]
                })
            }
        }
        let grant = |id: &str, key: &str| {
            serde_json::from_value::<AccountForAnswer>(json!({
            "admission":{"id":id,"state":"active"},
            "account":{"provider":"fixture","account_id":"fixture-account","credential_id":key,"method":"api_key"},
            "pin":{"id":"fixture-pin","generation":1,"affinity_expires_at_ms":1000,"admission_valid_until_ms":1000,"lease_valid_until_ms":1000,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"fixture-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap()
        };
        let mut baseline = None;
        for (offered, denial) in std::iter::once((true, None))
            .chain(Denial::CASES.map(|(offered, denial)| (offered, Some(denial))))
        {
            let f = Fixture::new();
            let verdicts = denial.map_or_else(
                || {
                    vec![
                        Verdict::Refuse {
                            limit: key_limit("first-reference"),
                        },
                        Verdict::allow_with_hold("moving-order-hold", 60_000),
                    ]
                },
                |denial| denial.verdicts("first-reference"),
            );
            let peer = Fake::new(verdicts);
            peer.capabilities
                .lock()
                .unwrap()
                .push(cortexkit_role_budget::BUDGET_MEDIA_CAPABILITY);
            let mut tools = f.tools();
            tools.budget = peer.client();
            let mut task = f.seed(&tools, 1);
            asks_first(&mut task);
            tools.save_task(&mut task).unwrap();
            let mut check: Arc<dyn KeyCheck> = TaskKeyCheck::new(
                tools.budget.clone(),
                tools.tasks.clone(),
                tools.gates.clone(),
                &task,
            )
            .unwrap();
            let mut admission = grant("initial", "first-reference");
            let original = AccountForRequest::new("fixture", "example", &task.id, "initial");
            let mut routed = 0;
            let result = other_key::check(
                &mut check,
                &Router(offered),
                f.clock.as_ref(),
                &mut admission,
                tokio::time::Instant::now() + Duration::from_secs(1),
                |replacement| {
                    routed += 1;
                    if routed == 2 {
                        assert_eq!(
                            replacement.limited_keys,
                            ["first-reference", "second-reference"]
                        );
                        return std::future::ready(None);
                    }
                    assert_eq!(replacement.limited_keys, ["first-reference"]);
                    let question = replacement.question(&original);
                    std::future::ready(Some(grant(
                        question.admission_id.as_str(),
                        "second-reference",
                    )))
                },
                |_, _, _| std::future::ready(()),
            )
            .await;
            let stored = tools.tasks.get(&task.id).unwrap().unwrap();
            let asked = peer.asked();
            if let Some(denial) = denial {
                let failure = result.unwrap_err();
                let (routes, checks) = denial.questions(offered);
                assert_eq!(routed, routes - 1);
                assert_eq!(asked.len(), checks);
                assert!(stored.hold_id.is_none());
                match (offered, denial) {
                    (false, _) => baseline = Some(serde_json::to_vec(&failure).unwrap()),
                    (true, Denial::Exhausted) => {
                        assert_eq!(Some(serde_json::to_vec(&failure).unwrap()), baseline)
                    }
                    (_, Denial::Wider) => assert_eq!(failure.code, "spend_limit_reached"),
                    (_, Denial::Pending) => assert_eq!(failure.code, "spend_check_unavailable"),
                }
                continue;
            }
            assert!(result.unwrap());
            assert_eq!(routed, 1);
            assert_eq!(admission.account.credential_id, "second-reference");
            assert_eq!(stored.hold_id, Some(Hold::legacy("moving-order-hold")));
            assert_eq!(stored.run.hold_expires_at_ms, Some(60_000));
            assert_eq!(asked.len(), 2);
            let mut repeat = asked[0].clone();
            repeat["credential_id"] = json!("second-reference");
            assert_eq!(asked[1], repeat);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn budget_hold_owner_change_completes_a_fonso_orders_release() {
        use super::super::verdict::{self, Answer};

        let f = Fixture::new();
        let peer =
            crate::budget::tests::Fake::new([Verdict::allow_with_hold("order-hold", 60_000)]);
        peer.capabilities
            .lock()
            .unwrap()
            .push(cortexkit_role_budget::BUDGET_MEDIA_CAPABILITY);
        let mut tools = f.tools();
        tools.budget = peer.client();
        let mut task = f.seed(&tools, 1);
        asks_first(&mut task);
        task.status = Status::WaitingApproval;
        tools.save_task(&mut task).unwrap();
        let answer = Answer::from(
            tools
                .budget
                .media_verdict(task.verdict_question().unwrap())
                .await,
        );
        verdict::apply(&tools, &mut task, answer).await.unwrap();
        let mut task = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(task.hold_id, Some(Hold::legacy("order-hold")));

        peer.replace_owner();
        tools.budget.catalog_changed().await;
        task.end(Status::Failed, Some(Code::EngineFailed), 0);
        task.effect_acknowledged = true;
        tools.save_task(&mut task).unwrap();
        f.tick(&tools, 200).await;
        let row = tools.tasks.get(&task.id).unwrap().unwrap();
        assert!(row.hold_id.is_none());
        assert!(row.release_sent);
        assert!(row.run.next_release_at_ms.is_none());
        assert_eq!(row.settled_at_ms, Some(200));
        assert!(peer.releases.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledged_finish_with_unsent_release_is_settled_after_restart() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.end(Status::Failed, Some(Code::EngineFailed), 0);
        task.hold_id = Some(Hold::legacy("fixture-hold"));
        task.effect_acknowledged = true;
        tools.save_task(&mut task).unwrap();
        let tools = f.tools();
        tools.recover().await.unwrap();
        f.tick(&tools, 200).await;
        assert_eq!(f.peer.script.lock().unwrap().releases, ["fixture-hold"]);
        assert!(f.calls("awaited_work.finish").is_empty());
        assert_eq!(
            tools.tasks.get(&task.id).unwrap().unwrap().settled_at_ms,
            Some(200)
        );
        f.tick(&tools, 86_400_199).await;
        assert!(tools.tasks.get(&task.id).unwrap().is_some());
        f.tick(&tools, 86_400_200).await;
        assert!(tools.tasks.get(&task.id).unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn closed_terminal_item_is_abandoned_without_changing_status_or_repeating() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.end(Status::Failed, Some(Code::PriceChanged), 0);
        tools.save_task(&mut task).unwrap();
        f.peer
            .script
            .lock()
            .unwrap()
            .errors
            .push_back(("awaited_work.finish", refused("closed_item")));
        f.tick(&tools, 0).await;
        f.tick(&tools, 30_000).await;
        assert_eq!(f.calls("awaited_work.finish").len(), 1);
        let result = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(result.status, Status::Failed);
        assert_eq!(result.code, Some(Code::PriceChanged));
        assert!(result.run.effect_abandoned);
        assert_eq!(result.settled_at_ms, Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn restart_starts_an_accepted_local_row_written_before_runner_fields_existed() {
        let f = Fixture::new();
        let tools = f.tools();
        let task = f.seed(&tools, 1);
        let mut wire = serde_json::to_value(&task).unwrap();
        for field in [
            "checked",
            "cancel_decided",
            "gone",
            "effect_abandoned",
            "next_effect_at_ms",
            "next_run_at_ms",
        ] {
            wire.as_object_mut().unwrap().remove(field);
        }
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE media_tasks SET record=?1 WHERE id=?2",
                (wire.to_string(), &task.id),
            )
            .unwrap();
        let tools = f.tools();
        tools.recover().await.unwrap();
        f.tick(&tools, 0).await;
        let running = tools.tasks.get(&task.id).unwrap().unwrap();
        assert_eq!(running.status, Status::Running);
        assert!(running.reply().get("est_cost_nanos").is_none());
        f.done(running.positions()[0].client_job_id).await;
        f.tick(&tools, 100).await;
        assert_eq!(
            tools.tasks.get(&task.id).unwrap().unwrap().status,
            Status::Succeeded
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unchecked_running_row_rechecks_privacy_and_price_before_routing() {
        use colliculus_core::catalog::{
            self, CatalogAnswer, CatalogEntry, CatalogValue, Pricing, Rate,
        };
        for (price, local_only, expected) in [
            (Some(125), false, Code::PriceChanged),
            (None, false, Code::PriceUnknown),
            (None, true, Code::PrivacyLocalOnly),
        ] {
            let f = Fixture::new();
            f.bindings.write().unwrap()[0].engine.local = false;
            // The catalog has read the model, with or without a price. One that it
            // hasn't read yet would be waited for.
            let rate = |units| {
                let rate = Rate {
                    units,
                    exponent: 9,
                    per: 1,
                };
                ("rate.output_image.per_image".to_owned(), rate)
            };
            catalog::apply(
                &f.store.lock().unwrap(),
                "fixture",
                "example",
                &CatalogAnswer {
                    trust_id: None,
                    resolved_at_ms: None,
                    value: CatalogValue::Entry(CatalogEntry {
                        decommissioned: false,
                        wire_api: None,
                        price_states: Default::default(),
                        pricing: Pricing {
                            usd: price.into_iter().map(rate).collect(),
                            ..Pricing::default()
                        },
                    }),
                },
            )
            .unwrap();
            let mut tools = f.tools();
            let mut task = f.seed(&tools, 2);
            task.status = Status::Running;
            task.priced = true;
            task.verdict_request = Some(
                VerdictRequest::new(&task.id, cortexkit_role_budget::Kind::Media, 10)
                    .with_max_cost_nanos(10),
            );
            task.hold_id = Some(Hold::legacy("fixture-hold"));
            tools.save_task(&mut task).unwrap();
            if local_only {
                tools.config.privacy.insert(
                    Kind::Image,
                    cortexkit_role_media::bias::PrivacyRule::new(MediaPrivacy::LocalOnly, false),
                );
            }
            tools.recover().await.unwrap();
            f.tick(&tools, 0).await;
            let result = tools.tasks.get(&task.id).unwrap().unwrap();
            assert_eq!(result.status, Status::Failed);
            assert_eq!(result.code, Some(expected));
            assert!(result.run.checked.is_none());
            assert!(f.calls(ROUTE_SELECT).is_empty());
            assert_eq!(f.peer.script.lock().unwrap().releases, ["fixture-hold"]);
        }
    }
}
