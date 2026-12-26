use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use colliculus_core::{
    jobs::{EngineBinding, JobService, Jobs, ToolCall, ToolSubmission},
    objects::ObjectService,
    routing::{AdmissionWork, RoutingService},
};
use cortexkit_role_media::{bias::MediaPrivacy, jobs::JobInput};
use cortexkit_role_routing::{
    ops::ROUTE_SELECT,
    select_engine::Privacy,
    select_media::{check_answer, MediaRequirements, SelectMediaAnswer, SelectMediaRequest},
    wire::read_reply,
};
use uuid::Uuid;

use super::{
    admission::MediaTools,
    codes::Code,
    pricing,
    restart::Child,
    scope::ScopeError,
    store::{Checked, Input, Position, PositionOutcome, Status, Task, UnfinishedTasks},
};
use crate::{
    peers::{PeerError, RoutingClient},
    routing::ScopedRoutingHandle,
};
use tokio::time::timeout_at;

const POLL_JOB_MS: u64 = 100;
const RETRY_MS: u64 = 5_000;
const RUN_MAX_MS: u64 = 24 * 60 * 60 * 1000;

enum Submission {
    Sent,
    Failed,
    Retry(u64),
}

pub(in crate::service) struct RunLane {
    pub(super) jobs: Arc<Jobs>,
    pub(super) managed: Arc<dyn JobService>,
    pub(super) objects: Arc<dyn ObjectService>,
    selections: Mutex<HashMap<String, Selected>>,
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
        }
    }

    pub(super) fn forget_selection(&self, id: &str) -> Result<(), Code> {
        self.selections
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .remove(id);
        Ok(())
    }
}

#[derive(Clone)]
struct Selected {
    decision_id: String,
    expires_at_ms: u64,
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
        self.bindings
            .read()
            .map_err(|_| Code::TaskUnavailable)?
            .iter()
            .find(|binding| {
                binding.engine.kind == task.kind.kind()
                    && binding.account_provider == task.provider
                    && binding.engine.model == task.model
                    && binding.engine.local != task.priced
            })
            .cloned()
            .ok_or(Code::PinUnavailable)
    }

    fn check_send(&self, task: &Task) -> Result<EngineBinding, Code> {
        if task.priced && self.privacy(task.kind) != MediaPrivacy::RemoteAllowed {
            return Err(Code::PrivacyLocalOnly);
        }
        let input = task.input.as_ref().ok_or(Code::InputUnavailable)?;
        let binding = self.binding(task)?;
        if task.priced {
            let quote = pricing::quote_task(
                self.entry(&binding.engine.provider, &task.model)?.as_ref(),
                &binding.engine,
                input,
                task.count,
            )
            .map_err(|_| Code::PriceUnknown)?
            .ok_or(Code::PriceUnknown)?;
            let approved = task
                .verdict_request
                .as_ref()
                .and_then(|request| request.max_cost_nanos)
                .ok_or(Code::PriceUnknown)?;
            if quote.max_cost_nanos > approved {
                return Err(Code::PriceChanged);
            }
        }
        Ok(binding)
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
                created: None,
                delivery_retry: None,
            })
            .collect();
        Ok(Checked { request, positions })
    }

    pub(super) async fn advance(&self, mut task: Task) -> Result<(), Code> {
        let Some(lane) = &self.lane else {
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
        let deadline = started_at.saturating_add(RUN_MAX_MS);
        if task.run.checked.is_none() {
            match self.batch_check(&task) {
                Ok(checked) => {
                    task.run.checked = Some(checked);
                    self.save_task(&mut task)?;
                }
                Err(Code::TaskUnavailable) => return Err(Code::TaskUnavailable),
                Err(code) => {
                    return self
                        .finish_task(&mut task, Status::Failed, Some(code))
                        .await
                }
            }
        }

        let mut unsubmitted = Vec::new();
        let mut live = false;
        let mut delivery_pending = false;
        for (index, child) in lane.children(&task)?.into_iter().enumerate() {
            match child {
                Child::Recorded => {}
                Child::Unsubmitted => unsubmitted.push(index),
                Child::Live(_) => live = true,
                Child::Outcome(outcome) => {
                    self.record_outcome(&mut task, index, outcome).await?;
                }
                Child::Done(id) => {
                    if let Some(code) = task.positions()[index].delivery_retry {
                        if self.clock.now_ms() >= deadline {
                            self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                                .await?;
                            continue;
                        }
                    }
                    let output = match lane.output(task.kind, id).await {
                        Ok(output) => output,
                        Err(code) => {
                            self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                                .await?;
                            continue;
                        }
                    };
                    let delivered = self
                        .deliver_output(&mut task, index, &output, &*lane.objects)
                        .await;
                    match delivered {
                        Ok(()) => {
                            self.release_output(task.positions()[index].client_job_id)
                                .await;
                        }
                        Err(ScopeError::Gone) => return self.mark_gone(&mut task).await,
                        Err(ScopeError::Store(code)) => return Err(code),
                        Err(error) => {
                            let code = match error {
                                ScopeError::Unavailable => Code::ScopeUnavailable,
                                ScopeError::Unreadable => Code::EngineFailed,
                                _ => Code::ArtifactUnavailable,
                            };
                            if retry_delivery(&error) && self.clock.now_ms() < deadline {
                                self.position_mut(&mut task, index)?.delivery_retry = Some(code);
                                self.save_task(&mut task)?;
                                delivery_pending = true;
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
        if delivery_pending {
            return self.schedule_run(&mut task, RETRY_MS, deadline);
        }
        if live {
            return self.poll_later(&mut task);
        }
        if !unsubmitted.is_empty() {
            let selection = if self.clock.now_ms() >= deadline {
                Err(Code::DeadlineExceeded)
            } else if let Err(code) = self.check_send(&task) {
                Err(code)
            } else {
                match self.select_for_batch(lane, &mut task).await {
                    Ok(selection) => Ok(selection),
                    Err(ScopeError::Gone) => return self.mark_gone(&mut task).await,
                    Err(ScopeError::Store(code)) => return Err(code),
                    Err(error) => Err(reopen_code(&error)),
                }
            };
            match selection {
                Ok(selection) => {
                    // Finish each position before starting the next one so an
                    // ended scope discovered during delivery stops the rest.
                    for (offset, &index) in unsubmitted.iter().enumerate() {
                        match self
                            .submit_position(lane, &mut task, index, &selection, deadline)
                            .await
                        {
                            Ok(Submission::Sent) => {
                                if offset + 1 == unsubmitted.len() {
                                    task.input = None;
                                }
                                return self.poll_later(&mut task);
                            }
                            Ok(Submission::Failed) => {}
                            Ok(Submission::Retry(delay)) => {
                                return self.schedule_run(&mut task, delay, deadline)
                            }
                            Err(ScopeError::Gone) => return self.mark_gone(&mut task).await,
                            Err(ScopeError::Store(code)) => return Err(code),
                            Err(error) => {
                                self.record_outcome(
                                    &mut task,
                                    index,
                                    PositionOutcome::Failed(reopen_code(&error)),
                                )
                                .await?;
                            }
                        }
                    }
                }
                Err(Code::TaskUnavailable) => return Err(Code::TaskUnavailable),
                Err(code) => {
                    for index in unsubmitted {
                        self.record_outcome(&mut task, index, PositionOutcome::Failed(code))
                            .await?;
                    }
                }
            }
        }
        let (status, code) = if task.artifact_ids().is_empty() {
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

    fn poll_later(&self, task: &mut Task) -> Result<(), Code> {
        self.schedule_run(task, POLL_JOB_MS, u64::MAX)
    }

    fn schedule_run(&self, task: &mut Task, delay: u64, deadline: u64) -> Result<(), Code> {
        task.run.next_run_at_ms = Some(self.clock.now_ms().saturating_add(delay).min(deadline));
        self.save_task(task)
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
        let client_job_id = position.client_job_id;
        self.save_task(task)?;
        self.release_output(client_job_id).await;
        Ok(())
    }

    /// The task never reads this job's result again. If that can't be recorded,
    /// the job's files are kept until the job itself is deleted.
    async fn release_output(&self, client_job_id: Uuid) {
        let Some(lane) = &self.lane else { return };
        if let Err(error) = lane.jobs.release_tool_output(client_job_id).await {
            tracing::warn!(code = %error.code, "could not let go of a media task's result");
        }
    }

    pub(super) async fn finish_task(
        &self,
        task: &mut Task,
        status: Status,
        code: Option<Code>,
    ) -> Result<(), Code> {
        let unread: Vec<_> = task
            .positions()
            .iter()
            .filter(|position| position.outcome.is_none())
            .map(|position| position.client_job_id)
            .collect();
        if task.run.gone {
            task.run.checked = None;
        }
        task.end(status, code, self.clock.now_ms());
        if let Some(lane) = &self.lane {
            lane.forget_selection(&task.id)?;
        }
        if self.tasks.save(task)? {
            for client_job_id in unread {
                self.release_output(client_job_id).await;
            }
            self.settle_terminal(task).await?;
        }
        Ok(())
    }

    async fn select_for_batch(
        &self,
        lane: &RunLane,
        task: &mut Task,
    ) -> Result<Selected, ScopeError> {
        if let Some(selected) = lane
            .selections
            .lock()
            .map_err(|_| ScopeError::Store(Code::TaskUnavailable))?
            .get(&task.id)
            .filter(|selected| selected.expires_at_ms > self.clock.now_ms())
            .cloned()
        {
            return Ok(selected);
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
            return Err(ScopeError::Peer(crate::peers::PeerError::InvalidReply));
        }
        let selected = Selected {
            decision_id: answer.decision_id,
            expires_at_ms: answer.expires_at_ms,
        };
        lane.selections
            .lock()
            .map_err(|_| ScopeError::Store(Code::TaskUnavailable))?
            .insert(task.id.clone(), selected.clone());
        Ok(selected)
    }

    async fn submit_position(
        &self,
        lane: &RunLane,
        task: &mut Task,
        index: usize,
        selection: &Selected,
        deadline: u64,
    ) -> Result<Submission, ScopeError> {
        let binding = match self.binding(task) {
            Ok(binding) => binding,
            Err(Code::TaskUnavailable) => return Err(ScopeError::Store(Code::TaskUnavailable)),
            Err(code) => {
                self.record_outcome(task, index, PositionOutcome::Failed(code))
                    .await
                    .map_err(ScopeError::Store)?;
                return Ok(Submission::Failed);
            }
        };
        let input = task
            .input
            .clone()
            .ok_or(ScopeError::Store(Code::InputUnavailable))?;
        let input = match input {
            Input::Job(input) => input,
            Input::Transcription(input) => match self
                .reread_transcription(task, &input, &binding.engine, &*lane.objects)
                .await?
            {
                Ok(input) => input,
                Err(code) => {
                    self.record_outcome(task, index, PositionOutcome::Failed(code))
                        .await
                        .map_err(ScopeError::Store)?;
                    return Ok(Submission::Failed);
                }
            },
        };
        // The reports of a paid job go over this route alone, so this route is
        // asked which of them routing takes. That is done before the job starts,
        // because its finish must not wait for the answer. Without one the job
        // still runs and sends only the reports that every routing takes.
        let paid = task.priced;
        let (peer, groups) = self
            .scoped(task, "striatum", |peer, deadline| async move {
                let groups = if paid {
                    let routing = RoutingClient::new(peer.clone());
                    timeout_at(deadline, routing.capability_groups())
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                Ok((peer, groups))
            })
            .await?;
        let checked = if self.clock.now_ms() >= deadline {
            Err(Code::DeadlineExceeded)
        } else {
            self.check_send(task)
        };
        let binding = match checked {
            Ok(binding) => binding,
            Err(Code::TaskUnavailable) => return Err(ScopeError::Store(Code::TaskUnavailable)),
            Err(code) => {
                self.record_outcome(task, index, PositionOutcome::Failed(code))
                    .await
                    .map_err(ScopeError::Store)?;
                return Ok(Submission::Failed);
            }
        };
        let work: Arc<dyn AdmissionWork> = lane.jobs.clone();
        let router = ScopedRoutingHandle::new(
            peer,
            self.clock.clone(),
            Some(Arc::downgrade(&work)),
            self.config.renewal_retry_ms,
            groups,
        );
        let client_id = task.positions()[index].client_job_id;
        let call = ToolCall::new(client_id.to_string(), Arc::new(router))
            .with_budget_request_id(task.id.clone());
        let call = Arc::new(match &task.owner.project {
            Some(project) => call.with_budget_project(project.clone()),
            None => call,
        });
        let result = lane
            .jobs
            .submit_tool(
                &call,
                ToolSubmission::from_input(
                    client_id,
                    task.owner.agent.clone(),
                    Some(selection.decision_id.clone()),
                    binding,
                    input,
                ),
            )
            .await;
        // A refused reply can race an insert. Only a position with no lane
        // row gets a submit failure, and it keeps its original client id.
        let Err(refusal) = result else {
            return Ok(Submission::Sent);
        };
        if lane
            .jobs
            .lookup_tool_job(client_id)
            .map_err(|_| ScopeError::Store(Code::TaskUnavailable))?
            .is_some()
        {
            Ok(Submission::Sent)
        } else if matches!(
            refusal.code.as_str(),
            "queue_full" | "lane_paused" | "route_unavailable"
        ) && self.clock.now_ms() < deadline
        {
            Ok(Submission::Retry(
                refusal
                    .detail
                    .retry_after_ms
                    .unwrap_or(RETRY_MS)
                    .max(POLL_JOB_MS),
            ))
        } else {
            self.record_outcome(task, index, PositionOutcome::SubmitRefused(refusal.code))
                .await
                .map_err(ScopeError::Store)?;
            Ok(Submission::Failed)
        }
    }
}

fn reopen_code(error: &ScopeError) -> Code {
    match error {
        ScopeError::Unavailable => Code::ScopeUnavailable,
        ScopeError::Artifact => Code::ArtifactUnavailable,
        _ => Code::PinUnavailable,
    }
}

fn retry_delivery(error: &ScopeError) -> bool {
    matches!(
        error,
        ScopeError::Unavailable | ScopeError::Peer(PeerError::Unavailable)
    )
}

fn requirements(input: &JobInput) -> MediaRequirements {
    let mut req = MediaRequirements::default();
    match input {
        JobInput::Image(image) => {
            req.engine.size.clone_from(&image.size);
            req.engine.resolution.clone_from(&image.resolution);
            req.engine.format.clone_from(&image.format);
            req.aspect_ratio.clone_from(&image.aspect_ratio);
        }
        JobInput::Video(video) => {
            req.aspect_ratio.clone_from(&video.aspect_ratio);
            req.engine.resolution.clone_from(&video.resolution);
            req.engine.format.clone_from(&video.format);
            req.output_duration_ms = Some(video.duration_s.saturating_mul(1000));
            req.audio = video.audio;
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
        budget::{Budget, Owner, Unanswered},
        clock::Clock,
        context::StubContext,
        jobs::{LaneOptions, TOOL_PRINCIPAL},
        objects::{not_implemented, Objects},
        routing::{RoutingService, StubRouting},
        store::Store,
        usage::UsageService,
    };
    use cortexkit_role_budget::{ReleaseReply, ReleaseRequest, Verdict, VerdictRequest};
    use cortexkit_role_media::{
        describe::{Engine, Kind, LatencyClass},
        errors::Refusal,
        jobs::{ImageInput, ImageOutput, JobOutput, TranscribeOutput},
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
        releases: Vec<String>,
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
                    return Ok(reply_body(&SelectMediaAnswer::new(
                        "fake-decision",
                        u64::MAX,
                        SelectedEngine::new("colliculus", &self.engine),
                    ))
                    .unwrap())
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
        async fn verdict(&self, _: VerdictRequest) -> Result<Verdict, Unanswered> {
            panic!("unexpected lane verdict")
        }
        async fn release(&self, request: ReleaseRequest) -> Result<ReleaseReply, Unanswered> {
            self.script.lock().unwrap().releases.push(request.hold_id);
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
            let store = Arc::new(Mutex::new(Store::in_memory().unwrap()));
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
                Arc::new(StubRouting),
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
                    catalog: Arc::new(CatalogService::new(
                        self.store.clone(),
                        Arc::new(CatalogClient::new(self.peer.clone())),
                        crate::catalog::fake::ScriptedTrust::verified(),
                    )),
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
                status: Status::Accepted,
                card_id: None,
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
    async fn restart_delivers_done_child_and_reuses_checked_privacy_and_ids() {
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
                assert_eq!(f.calls(ROUTE_SELECT).len(), 2);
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
            task.hold_id = Some("fixture-hold".into());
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
            assert_eq!(f.peer.script.lock().unwrap().releases, ["fixture-hold"]);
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
        running.hold_id = Some("fixture-hold".into());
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
        f.tick(&tools, 100).await;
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
            Some(PositionOutcome::Failed(Code::Interrupted))
        ));
        assert!(f.jobs.lookup_tool_job(ids[1]).unwrap().is_none());
        assert_eq!(result.reply()["failed_count"], 2);
        assert_eq!(f.calls(ROUTE_SELECT).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledged_finish_with_unsent_release_is_settled_after_restart() {
        let f = Fixture::new();
        let tools = f.tools();
        let mut task = f.seed(&tools, 1);
        task.end(Status::Failed, Some(Code::EngineFailed), 0);
        task.hold_id = Some("fixture-hold".into());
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
            if let Some(units) = price {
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
                                usd: [(
                                    "rate.output_image.per_image".into(),
                                    Rate {
                                        units,
                                        exponent: 9,
                                        per: 1,
                                    },
                                )]
                                .into(),
                                ..Pricing::default()
                            },
                        }),
                    },
                )
                .unwrap();
            }
            let mut tools = f.tools();
            let mut task = f.seed(&tools, 2);
            task.status = Status::Running;
            task.priced = true;
            task.verdict_request = Some(
                VerdictRequest::new(&task.id, cortexkit_role_budget::Kind::Media, 10)
                    .with_max_cost_nanos(10),
            );
            task.hold_id = Some("fixture-hold".into());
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
