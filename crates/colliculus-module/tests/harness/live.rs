//! Scripted vendor boundaries; admission, validation, records and replies remain real.

use super::*;
use colliculus_engines::engine::{realtime::*, stream::*, ClassifiedOutcome, EngineFailure};
use cortexkit_role_media::{
    realtime::TokenAnswer,
    streams::{Segment, StreamEvent},
    usage::Measurement,
};
use cortexkit_role_media_conformance::subject::{ScriptStep, StreamObservation};
use std::collections::VecDeque;
use tokio::sync::Notify;

type Key = (String, String);
pub struct Observation {
    pub call: colliculus_module::realtime::StreamCall,
    pub terminal: Option<Value>,
    pub closed: bool,
}

#[derive(Default)]
pub struct Vendor {
    scripts: Mutex<BTreeMap<String, VecDeque<Script>>>,
    opening: Mutex<BTreeMap<String, VecDeque<Key>>>,
    audio: Mutex<BTreeMap<Key, Vec<Vec<u8>>>>,
    pub streams: tokio::sync::Mutex<BTreeMap<Key, Observation>>,
    pub watches: Mutex<BTreeMap<Key, colliculus_module::realtime::CallWatch>>,
    pub held: Mutex<BTreeSet<String>>,
    changed: Notify,
    minted: Mutex<BTreeMap<String, String>>,
    references: Mutex<BTreeMap<String, String>>,
    pub refuse: Mutex<bool>,
}

impl Vendor {
    pub async fn has_work(&self) -> bool {
        !self.streams.lock().await.is_empty()
            || !self.minted.lock().unwrap().is_empty()
            || !self.watches.lock().unwrap().is_empty()
    }
    pub fn script(&self, model: &str, script: Script) {
        self.scripts
            .lock()
            .unwrap()
            .entry(model.into())
            .or_default()
            .push_back(script);
        self.changed.notify_waiters();
    }
    pub fn prepare(&self, model: &str, principal: &str, id: &str) -> bool {
        self.opening
            .lock()
            .unwrap()
            .entry(model.into())
            .or_default()
            .push_back((principal.into(), id.into()));
        !self.held.lock().unwrap().contains(model)
            && self
                .scripts
                .lock()
                .unwrap()
                .get(model)
                .is_some_and(|scripts| !scripts.is_empty())
    }
    pub fn unprepare(&self, model: &str, principal: &str, id: &str) {
        if let Some(opening) = self.opening.lock().unwrap().get_mut(model) {
            if let Some(index) = opening
                .iter()
                .position(|key| key.0 == principal && key.1 == id)
            {
                opening.remove(index);
            }
        }
    }
    pub fn release(&self, model: &str) {
        self.held.lock().unwrap().remove(model);
        self.changed.notify_waiters();
    }
    pub fn token(&self, token: &TokenAnswer) {
        let session = self
            .minted
            .lock()
            .unwrap()
            .get(&token.token)
            .cloned()
            .expect("minted secret");
        self.references
            .lock()
            .unwrap()
            .insert(token.token_ref.clone(), session);
    }
    pub fn audio(&self, principal: &str, id: &str) -> Vec<Vec<u8>> {
        self.audio
            .lock()
            .unwrap()
            .get(&(principal.into(), id.into()))
            .cloned()
            .unwrap_or_default()
    }
    pub async fn observe(&self, principal: &str, id: &str) -> SubjectResult<StreamObservation> {
        // Let the real service consume vendor updates queued by the preceding audio write.
        tokio::task::yield_now().await;
        let mut streams = self.streams.lock().await;
        let observed = streams
            .get_mut(&(principal.into(), id.into()))
            .ok_or_else(|| SubjectError::new("unknown observed stream"))?;
        let mut events = Vec::new();
        while let Ok(event) = observed.call.events.try_recv() {
            events.push(serde_json::to_value(event).map_err(setup_error)?);
        }
        if !observed.closed {
            match observed.call.answer.try_recv() {
                Ok(Ok(answer)) => {
                    observed.terminal = Some(json!({"result": answer}));
                    observed.closed = true;
                }
                Ok(Err(error)) => {
                    return Err(SubjectError::refused(
                        serde_json::to_value(error).map_err(setup_error)?,
                    ))
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => observed.closed = true,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
            }
        }
        let mut observation = StreamObservation::new()
            .with_events(events)
            .with_closed(observed.closed);
        if let Some(answer) = &observed.terminal {
            observation = observation.with_answer(answer.clone());
        }
        Ok(observation)
    }
}

pub struct Adapter {
    pub model: String,
    pub state: Arc<Vendor>,
    pub fixtures: Fixtures,
}

fn failed(code: ClassifiedOutcome) -> EngineFailure {
    EngineFailure::Classified {
        outcome: code,
        message: "scripted vendor failure".into(),
        provider_code: None,
        retry_after_ms: None,
    }
}

#[async_trait]
impl StreamEngine for Adapter {
    async fn open(&self, _: StreamEngineRequest) -> Result<Box<dyn StreamSession>, EngineFailure> {
        let key = self
            .state
            .opening
            .lock()
            .unwrap()
            .get_mut(&self.model)
            .and_then(VecDeque::pop_front)
            .expect("prepared stream");
        loop {
            let changed = self.state.changed.notified();
            if !self.state.held.lock().unwrap().contains(&self.model) {
                let script = self
                    .state
                    .scripts
                    .lock()
                    .unwrap()
                    .get_mut(&self.model)
                    .and_then(VecDeque::pop_front);
                if let Some(script) = script {
                    return Ok(Box::new(Session {
                        key,
                        state: self.state.clone(),
                        steps: script.steps.into(),
                        updates: VecDeque::new(),
                        report: StreamEngineReport {
                            segments: vec![],
                            measurements: script
                                .measurements
                                .unwrap_or_default()
                                .into_iter()
                                .map(|v| serde_json::from_value(v).expect("script measurement"))
                                .collect(),
                            failure: None,
                        },
                        ended: false,
                        finished: false,
                        usage_sent: false,
                    }));
                }
            }
            changed.await;
        }
    }
}

struct Session {
    key: Key,
    state: Arc<Vendor>,
    steps: VecDeque<ScriptStep>,
    updates: VecDeque<StreamUpdate>,
    report: StreamEngineReport,
    ended: bool,
    finished: bool,
    usage_sent: bool,
}

impl Session {
    fn advance(&mut self) {
        while let Some(step) = self.steps.pop_front() {
            match step {
                ScriptStep::Pause => break,
                ScriptStep::Partial(value) => {
                    self.updates
                        .push_back(StreamUpdate::Event(StreamEvent::partial(
                            value["segment"].as_u64().unwrap(),
                            value["text"].as_str().unwrap().into(),
                        )));
                }
                ScriptStep::Final(value) => {
                    let segment: Segment = serde_json::from_value(value).expect("script final");
                    if !segment.text.trim().is_empty() {
                        self.report.segments.push(segment.clone());
                    }
                    self.updates
                        .push_back(StreamUpdate::Event(StreamEvent::final_segment(segment)));
                }
                ScriptStep::Failure(value) => {
                    self.report.failure = Some(EngineFailure::Passthrough(
                        serde_json::from_value(value).expect("script failure"),
                    ));
                    self.ended = true;
                    break;
                }
                ScriptStep::Output(_) => {
                    self.report.failure = Some(failed(ClassifiedOutcome::EmptyResult));
                    self.ended = true;
                    break;
                }
                _ => {}
            }
        }
    }
}

#[async_trait]
impl StreamSession for Session {
    async fn append_audio(&mut self, bytes: &[u8]) -> Result<(), EngineFailure> {
        self.state
            .audio
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_default()
            .push(bytes.into());
        self.advance();
        Ok(())
    }
    async fn end_input(&mut self) -> Result<(), EngineFailure> {
        self.ended = true;
        self.advance();
        Ok(())
    }
    async fn next_update(&mut self) -> Option<StreamUpdate> {
        if let Some(update) = self.updates.pop_front() {
            return Some(update);
        }
        if self.ended && !self.finished {
            if !self.usage_sent && !self.report.measurements.is_empty() {
                self.usage_sent = true;
                return Some(StreamUpdate::Usage(self.report.measurements.clone()));
            }
            self.finished = true;
            return Some(StreamUpdate::Finished(self.report()));
        }
        std::future::pending().await
    }
    fn report(&self) -> StreamEngineReport {
        self.report.clone()
    }
}

#[async_trait]
impl RealtimeEngine for Adapter {
    async fn mint(&self, request: MintRequest) -> Result<Minted, EngineFailure> {
        let script = self
            .state
            .scripts
            .lock()
            .unwrap()
            .get_mut(&self.model)
            .and_then(VecDeque::pop_front);
        if let Some(script) = script {
            return match script.steps.as_slice() {
                [ScriptStep::Pause] => std::future::pending().await,
                [ScriptStep::Failure(value)] => Err(EngineFailure::Passthrough(
                    serde_json::from_value(value.clone()).expect("script mint failure"),
                )),
                _ => Err(failed(ClassifiedOutcome::MalformedReply)),
            };
        }
        let secret = format!("invented-secret-{}", uuid::Uuid::new_v4());
        let session = format!("invented-session-{}", uuid::Uuid::new_v4());
        self.state
            .minted
            .lock()
            .unwrap()
            .insert(secret.clone(), session.clone());
        Ok(Minted {
            secret: ClientSecret::new(secret),
            session_id: session,
            expires_at: self.fixtures.clock.now_ms() / 1000 + request.expires_after_s,
        })
    }
    async fn attach(&self, request: AttachRequest) -> Result<Box<dyn CallSession>, EngineFailure> {
        let vendor = self.fixtures.vendor.read().unwrap().clone();
        let (reference, usage) = vendor
            .session(&request.call_id)
            .ok_or_else(|| failed(ClassifiedOutcome::Refused))?;
        if self.state.references.lock().unwrap().get(&reference)
            != Some(&request.expected_session_id)
        {
            return Err(failed(ClassifiedOutcome::Refused));
        }
        let (measurements, transcription): (Vec<Measurement>, Vec<Measurement>) =
            if let Some(models) = usage.get("models").and_then(Value::as_array) {
                let routed = models
                    .iter()
                    .find(|model| model["model"] == self.model)
                    .unwrap();
                let companion = models
                    .iter()
                    .find(|model| model["model"] != self.model)
                    .unwrap();
                (
                    serde_json::from_value(routed["measurements"].clone()).unwrap(),
                    serde_json::from_value(companion["measurements"].clone()).unwrap(),
                )
            } else {
                (
                    serde_json::from_value(usage).expect("recording vendor measurements"),
                    vec![],
                )
            };
        let mut updates = VecDeque::from([CallUpdate::Usage(measurements.clone())]);
        if request.purpose == cortexkit_role_media::realtime::RealtimePurpose::VoiceFront {
            updates.push_back(CallUpdate::TranscriptionUsage(transcription));
        }
        Ok(Box::new(Call {
            report: CallReport {
                measurements: measurements.clone(),
                ..CallReport::default()
            },
            updates,
            vendor,
            session: request.call_id,
        }))
    }
    async fn hangup(&self, _: HangupRequest) -> Result<(), EngineFailure> {
        Ok(())
    }
}

struct Call {
    report: CallReport,
    updates: VecDeque<CallUpdate>,
    vendor: RecordingVendor,
    session: String,
}
#[async_trait]
impl CallSession for Call {
    fn sender(&self) -> Arc<dyn colliculus_engines::engine::realtime::CallSender> {
        Arc::new(Sender)
    }
    async fn next_update(&mut self) -> Option<CallUpdate> {
        if let Some(update) = self.updates.pop_front() {
            return Some(update);
        }
        loop {
            if self.vendor.take_tool_calls(&self.session) > 0 {
                return Some(CallUpdate::FunctionCall(FunctionCall {
                    response_id: "invented-response".into(),
                    call_id: "invented-tool-call".into(),
                    name: "ask".into(),
                    arguments: "{\"question\":\"Invented question\"}".into(),
                }));
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
    fn report(&self) -> CallReport {
        self.report.clone()
    }
    async fn hangup(&mut self) -> Result<(), EngineFailure> {
        Ok(())
    }
}

struct Sender;
#[async_trait]
impl CallSender for Sender {
    async fn send(&self, _: ClientEvent) -> Result<String, EngineFailure> {
        Ok(format!("invented-event-{}", uuid::Uuid::new_v4()))
    }
}
