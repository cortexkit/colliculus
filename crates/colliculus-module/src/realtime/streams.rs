//! Computer streams own their vendor connection and persist only vendor usage reports.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};

use colliculus_core::{
    budget::Attribution,
    clock::Clock,
    jobs::EngineBinding,
    privacy::MediaRules,
    realtime::{RealtimeStore, Record, Work},
    store::Store,
};
use colliculus_engines::{
    engine::{
        stream::{StreamEngine, StreamEngineRequest, StreamSession, StreamUpdate},
        EngineCredential,
    },
    rows::EngineRow,
};
use cortexkit_role_media::{
    bias::{drop_bias, BiasApplied},
    describe::Kind,
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    streams::{StreamAnswer, StreamEvent, StreamRequest, StreamSuccess},
    usage::{ChargeBasis, UsageRecord, UsageStatus},
};
use cortexkit_role_routing::account::{AccountForAnswer, AccountForRequest};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{
    sync::{oneshot, watch, Notify},
    time::Instant,
};

use super::{
    audio::{invalid, Audio, Input, Limits},
    observations::StartReport,
    permanent, Lane, Permit,
};
use crate::{
    catalog::{CatalogService, CatalogValue},
    config::Config,
    peers::RoutingPeer,
    vault::{effective_key, VaultService},
};
mod events;
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
mod worker;
pub use events::StreamEvents;

pub struct StreamInputs {
    pub store: Arc<Mutex<Store>>,
    pub clock: Arc<dyn Clock>,
    pub routing: Arc<dyn RoutingPeer>,
    pub vault: Arc<dyn VaultService>,
    pub catalog: Arc<CatalogService>,
    pub declared: Arc<RwLock<Vec<EngineBinding>>>,
    pub rows: Vec<EngineRow>,
    pub config: Config,
}

type PendingStreams = HashMap<(String, String), Arc<Mutex<Pending>>>;

pub struct Streams {
    injected: Option<
        std::collections::BTreeMap<colliculus_engines::rows::EngineKey, Arc<dyn StreamEngine>>,
    >,
    inputs: StreamInputs,
    sets: Option<Arc<crate::service::EngineSets>>,
    privacy: MediaRules,
    budget: colliculus_core::budget::Budget,
    store: RealtimeStore,
    objects: colliculus_core::objects::Objects,
    live: Mutex<HashMap<(String, String), Arc<Live>>>,
    pending: Mutex<PendingStreams>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    #[cfg(all(test, feature = "test-fakes"))]
    adapter: Mutex<Option<Arc<dyn StreamEngine>>>,
}

struct Live {
    ready: AtomicBool,
    audio: Mutex<Audio>,
    changed: Notify,
}

struct HeldFrame {
    input: Input,
    reply: oneshot::Sender<Result<(), Refusal>>,
}

struct Pending {
    deadline: Instant,
    frames: Vec<HeldFrame>,
}

impl Pending {
    fn close(&mut self) {
        for frame in self.frames.drain(..) {
            let _ = frame.reply.send(Err(permanent("stream_closed")));
        }
    }
}

/// Dropping the open call closes its stream, including during vendor setup.
pub struct StreamCall {
    pub accepted: oneshot::Receiver<Result<(), Refusal>>,
    pub events: StreamEvents,
    pub answer: oneshot::Receiver<Result<StreamAnswer, Refusal>>,
    cancel: watch::Sender<bool>,
}

impl StreamCall {
    pub fn cancel(&self) {
        let _ = self.cancel.send(true);
    }
}

impl Drop for StreamCall {
    fn drop(&mut self) {
        let _ = self.cancel.send(true);
    }
}

impl Streams {
    pub(crate) fn with_budget(mut self, budget: colliculus_core::budget::Budget) -> Self {
        self.budget = budget;
        self
    }

    pub(crate) fn with_engine_sets(mut self, sets: Arc<crate::service::EngineSets>) -> Self {
        self.sets = Some(sets);
        self
    }

    pub(crate) fn with_media_rules(mut self, rules: MediaRules) -> Self {
        self.privacy = rules;
        self
    }

    pub(crate) fn with_adapters(
        mut self,
        adapters: Option<
            std::collections::BTreeMap<
                colliculus_engines::rows::EngineKey,
                Arc<dyn colliculus_engines::engine::stream::StreamEngine>,
            >,
        >,
    ) -> Self {
        self.injected = adapters;
        self
    }

    pub fn new(inputs: StreamInputs) -> Self {
        Self {
            injected: None,
            budget: Default::default(),
            objects: colliculus_core::objects::Objects::new(
                inputs.store.clone(),
                inputs.clock.clone(),
            ),
            store: RealtimeStore::new(inputs.store.clone()),
            privacy: inputs.config.privacy.clone().into(),
            inputs,
            sets: None,
            live: Mutex::default(),
            pending: Mutex::default(),
            tasks: Mutex::default(),
            #[cfg(all(test, feature = "test-fakes"))]
            adapter: Mutex::default(),
        }
    }

    pub fn open(
        self: &Arc<Self>,
        principal: &str,
        request: StreamRequest,
        lane: &Lane,
        attribution: Attribution,
    ) -> Result<StreamCall, Refusal> {
        let key = (principal.to_owned(), request.stream_id.clone());
        let result = self.open_inner(principal, request, lane, attribution);
        if result.is_err() {
            self.close_pending(&key);
        }
        result
    }

    fn open_inner(
        self: &Arc<Self>,
        principal: &str,
        mut request: StreamRequest,
        lane: &Lane,
        attribution: Attribution,
    ) -> Result<StreamCall, Refusal> {
        cortexkit_role_media::check_caller_id(&request.stream_id, "stream_id")
            .map_err(|_| invalid("stream_id"))?;
        if request
            .agent_id
            .as_deref()
            .is_some_and(|id| id.chars().count() > 256)
        {
            return Err(invalid("agent_id"));
        }
        let declared = self
            .inputs
            .declared
            .read()
            .map_err(|_| unavailable())?
            .iter()
            .find(|binding| {
                binding.engine.kind == Kind::StreamTranscribe
                    && binding.engine.model == request.model
            })
            .cloned();
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| {
                row.engine.kind == Kind::StreamTranscribe
                    && row.engine.model == request.model
                    && declared
                        .as_ref()
                        .is_none_or(|binding| row.engine.provider == binding.engine.provider)
            })
            .ok_or_else(|| unsupported("model"))?;
        let engine = declared
            .as_ref()
            .map_or(&row.engine, |binding| &binding.engine);
        if !engine
            .formats
            .iter()
            .any(|format| cortexkit_role_media::describe::mime_matches(format, &request.format))
        {
            return Err(unsupported("format"));
        }
        if request.language.is_some() {
            return Err(unsupported("language"));
        }
        if request.bias.is_some() && !engine.accepts_bias() {
            return Err(unsupported("bias"));
        }
        // Stream adapters have no bias channel. Keep only the report, never the terms.
        let bias_applied = request.bias.take().as_ref().map(drop_bias);
        let decision = request
            .decision_id
            .as_deref()
            .ok_or_else(|| invalid("decision_id"))?;
        if decision.is_empty() || decision.chars().count() > 256 {
            return Err(invalid("decision_id"));
        }

        let adapter = self
            .injected
            .as_ref()
            .and_then(|engines| engines.get(&row.key()).cloned())
            .or_else(|| row.stream_adapter(self.timeout()))
            .ok_or_else(|| unsupported("model"))?;
        #[cfg(all(test, feature = "test-fakes"))]
        let adapter = self.adapter.lock().unwrap().clone().unwrap_or(adapter);
        let entry = self
            .inputs
            .catalog
            .record(&engine.provider, &engine.model)
            .map_err(|error| engine_unavailable(error.reason()))?
            .ok_or_else(|| engine_unavailable("no_catalog"))?;
        let trust_id = entry.trust_id;
        let CatalogValue::Entry(entry) = entry.value else {
            return Err(engine_unavailable("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(engine_unavailable("unpriced"));
        }
        let binding = declared.ok_or_else(|| {
            let reason = self
                .sets
                .as_ref()
                .and_then(|sets| {
                    sets.unoffered_reason(
                        &row.engine.kind,
                        &row.engine.model,
                        Some(&row.engine.provider),
                    )
                })
                .map_or("no_catalog", |(_, reason)| reason);
            let mut refusal = engine_unavailable(crate::vault::CREDENTIAL_UNAVAILABLE_REASON);
            crate::vault::add_unavailable_reason(&mut refusal, &row.engine.provider, reason);
            refusal
        })?;
        let budget_cost = crate::budget::dictation_minute(&entry);
        let base = entry
            .wire_api
            .ok_or_else(|| engine_unavailable("no_catalog"))?;
        let key = (principal.to_owned(), request.stream_id.clone());
        let mut live = self.live.lock().unwrap();
        if live.contains_key(&key) || self.store.stream(principal, &request.stream_id)?.is_some() {
            return Err(permanent("stream_id_reuse"));
        }
        self.privacy
            .check(&Kind::StreamTranscribe, binding.engine.local)?;
        let permit = if binding.engine.local || !self.budget.enabled() {
            Some(lane.acquire()?)
        } else {
            // Don't ask for an approval when the stream already has no room.
            lane.check_room()?;
            None
        };
        let state = Arc::new(Live {
            ready: AtomicBool::new(false),
            audio: Mutex::new(Audio::new(Limits::new(&binding.engine, &request.format))),
            changed: Notify::new(),
        });
        live.insert(key.clone(), state.clone());
        // Audio can be buffered during setup, but an unanswered spending
        // question takes no place in the lane.
        self.accept_pending(&key, &state);
        drop(live);
        let (events, receive_events) = events::channel();
        let (answer, receive_answer) = oneshot::channel();
        let (accepted, receive_accepted) = oneshot::channel();
        let (cancel, cancelled) = watch::channel(false);
        let service = self.clone();
        let lane = lane.clone();
        let task = tokio::spawn(async move {
            let result = service
                .run(
                    worker::Run {
                        routing_failure: None,
                        attribution,
                        bias_applied,
                        budget_cost,
                        budget_hold: None,
                        segments: Vec::new(),
                        next_segment: 0,
                        accepted: Some(accepted),
                        key: key.clone(),
                        request,
                        binding,
                        base,
                        trust_id,
                        adapter,
                        live: state.clone(),
                        cancelled,
                        events,
                        _permit: permit,
                    },
                    lane,
                )
                .await;
            state.audio.lock().unwrap().close();
            let mut live = service.live.lock().unwrap();
            service.close_pending(&key);
            live.remove(&key);
            drop(live);
            let _ = answer.send(result);
        });
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
        Ok(StreamCall {
            accepted: receive_accepted,
            events: receive_events,
            answer: receive_answer,
            cancel,
        })
    }

    pub async fn audio(self: &Arc<Self>, principal: &str, params: Value) -> Result<(), Refusal> {
        let input: Input = serde_json::from_value(params).map_err(|_| invalid("params"))?;
        let id = match &input {
            Input::Audio(request) => &request.stream_id,
            Input::End(request) => &request.stream_id,
        };
        let key = (principal.to_owned(), id.clone());
        let receive = {
            // Registration and acceptance use this same lock so new audio cannot
            // overtake frames that arrived before the open.
            let live = self.live.lock().unwrap();
            match live.get(&key) {
                Some(state) => {
                    let receive = state
                        .audio
                        .lock()
                        .unwrap()
                        .insert(input, !state.ready.load(Ordering::Acquire))?;
                    state.changed.notify_one();
                    receive
                }
                None => {
                    if self.store.stream(principal, id)?.is_some() {
                        return Err(permanent("stream_closed"));
                    }
                    self.hold(key, input)?
                }
            }
        };
        receive
            .await
            .unwrap_or_else(|_| Err(permanent("stream_closed")))
    }

    fn hold(
        self: &Arc<Self>,
        key: (String, String),
        input: Input,
    ) -> Result<oneshot::Receiver<Result<(), Refusal>>, Refusal> {
        let now = Instant::now();
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|_, held| {
            let mut held = held.lock().unwrap();
            if now >= held.deadline {
                held.close();
                false
            } else {
                true
            }
        });
        let held = match pending.get(&key) {
            Some(held) => held.clone(),
            None => {
                if pending.keys().filter(|id| id.0 == key.0).count() >= 4 {
                    return Err(permanent("stream_closed"));
                }
                // Audio grace bounds wall-time retention independently of routing
                // leases. Later frames share the first frame's monotonic deadline.
                let deadline = now + Duration::from_millis(2000);
                let held = Arc::new(Mutex::new(Pending {
                    deadline,
                    frames: Vec::new(),
                }));
                pending.insert(key.clone(), held.clone());
                let service = Arc::downgrade(self);
                let timer_held = held.clone();
                let task = tokio::spawn(async move {
                    tokio::time::sleep_until(deadline).await;
                    let Some(service) = service.upgrade() else {
                        return;
                    };
                    let mut pending = service.pending.lock().unwrap();
                    if pending
                        .get(&key)
                        .is_some_and(|entry| Arc::ptr_eq(entry, &timer_held))
                    {
                        pending.remove(&key);
                        timer_held.lock().unwrap().close();
                    }
                });
                let mut tasks = self.tasks.lock().unwrap();
                tasks.retain(|task| !task.is_finished());
                tasks.push(task);
                held
            }
        };
        let mut held = held.lock().unwrap();
        if held.frames.len() >= 8 {
            return Err(permanent("stream_seq_mismatch"));
        }
        let (reply, receive) = oneshot::channel();
        held.frames.push(HeldFrame { input, reply });
        Ok(receive)
    }

    fn close_pending(&self, key: &(String, String)) {
        if let Some(held) = self.pending.lock().unwrap().remove(key) {
            held.lock().unwrap().close();
        }
    }

    pub(crate) fn refuse_open(&self, principal: &str, stream_id: &str) {
        self.close_pending(&(principal.to_owned(), stream_id.to_owned()));
    }

    fn accept_pending(&self, key: &(String, String), state: &Live) {
        if let Some(held) = self.pending.lock().unwrap().remove(key) {
            let mut held = held.lock().unwrap();
            if Instant::now() >= held.deadline {
                held.close();
                return;
            }
            held.frames.sort_by_key(|frame| frame.input.seq());
            let mut audio = state.audio.lock().unwrap();
            for frame in held.frames.drain(..) {
                let _ = audio.insert_reply(frame.input, true, frame.reply);
            }
        }
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.inputs.config.vendor_timeout_s)
    }

    fn spawn(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|task| !task.is_finished());
        tasks.push(tokio::spawn(future));
    }

    fn release_record(&self, record: Record, started: Option<StartReport>) {
        let delivery = super::observations::Observations::new(&self.inputs);
        let store = RealtimeStore::new(self.inputs.store.clone());
        self.spawn(async move {
            delivery.release_record(&record, started.as_ref()).await;
            let _ = store.clear_cleanup(&record.usage.record_id);
        });
    }

    pub async fn shutdown(&self) {
        loop {
            let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
            if tasks.is_empty() {
                break;
            }
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                let _ = task.await;
            }
        }
        for (_, live) in self.live.lock().unwrap().drain() {
            live.audio.lock().unwrap().close();
        }
        for (_, held) in self.pending.lock().unwrap().drain() {
            held.lock().unwrap().close();
        }
    }

    /// Recovers dictation where it is assembled without calls. With both,
    /// [`super::recover`] reads the records they share once.
    pub async fn recover(&self) -> Result<(), Refusal> {
        let records = self.read_unfinished()?;
        self.resume(records).await;
        Ok(())
    }

    /// Every record in the shared store that start-up still has work for, calls
    /// included.
    pub(super) fn read_unfinished(&self) -> Result<Vec<Record>, Refusal> {
        self.store.recover(self.inputs.clock.now_ms())
    }

    /// Tells routing about streams that ended without it, in the background: the
    /// module is ready before routing has answered.
    pub(super) async fn resume(&self, records: Vec<Record>) {
        for record in records {
            if matches!(record.work, Work::Stream { .. }) {
                self.release_record(record, None);
            }
        }
    }

    fn release(
        &self,
        admission: AccountForAnswer,
        failure: Option<cortexkit_role_routing::observe::AccountObserveRequest>,
    ) {
        let delivery = super::observations::Observations::new(&self.inputs);
        self.spawn(async move { delivery.release(&admission, failure).await });
    }

    async fn answer(&self, principal: &str, answer: StreamAnswer) -> Result<StreamAnswer, Refusal> {
        use colliculus_core::objects::{ObjectService, StoredFor};
        use cortexkit_role_media::objects::OutputObject;
        let bytes = serde_json::to_vec(&answer).map_err(|_| unavailable())?;
        if bytes.len() <= cortexkit_role_media::MESSAGE_MAX {
            return Ok(answer);
        }
        // A long dictation must remain retrievable even when its final list no longer fits a reply.
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        let stored = self
            .objects
            .store_bytes(
                principal,
                "application/json",
                &bytes,
                sha256,
                StoredFor::Answer,
            )
            .await?;
        Ok(StreamAnswer::Object(OutputObject::new(stored)))
    }
}

fn unsupported(field: &str) -> Refusal {
    let mut refusal = permanent("unsupported");
    refusal.detail.members.insert("field".into(), field.into());
    refusal
}

fn engine_unavailable(reason: &str) -> Refusal {
    crate::catalog::unavailable(reason)
}

fn unavailable() -> Refusal {
    Refusal::new(
        "vendor_unavailable".into(),
        "vendor unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}

fn refusal(failure: Failure) -> Refusal {
    let mut detail = RefusalDetail::new(failure.class);
    detail.retry_after_ms = failure.retry_after_ms;
    detail.members = failure
        .detail
        .unwrap_or_default()
        .into_iter()
        .map(|(key, value)| (key, value.into()))
        .collect();
    Refusal::new(failure.code, failure.message, detail)
}
