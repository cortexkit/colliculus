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
    clock::Clock,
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
    describe::{Engine, Kind},
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    streams::{StreamAnswer, StreamEvent, StreamFailure, StreamRequest, StreamSuccess},
    usage::{ChargeBasis, UsageRecord, UsageStatus},
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot, watch, Notify};

use super::{
    audio::{invalid, Audio, Input},
    permanent, Lane, Permit,
};
use crate::{
    catalog::{CatalogService, CatalogValue},
    config::Config,
    peers::RoutingPeer,
    vault::{effective_key, VaultService},
};
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
mod worker;

pub struct StreamInputs {
    pub store: Arc<Mutex<Store>>,
    pub clock: Arc<dyn Clock>,
    pub routing: Arc<dyn RoutingPeer>,
    pub vault: Arc<dyn VaultService>,
    pub catalog: Arc<CatalogService>,
    pub declared: Arc<RwLock<Vec<Engine>>>,
    pub rows: Vec<EngineRow>,
    pub config: Config,
}

pub struct Streams {
    injected: Option<
        std::collections::BTreeMap<colliculus_engines::rows::EngineKey, Arc<dyn StreamEngine>>,
    >,
    inputs: StreamInputs,
    store: RealtimeStore,
    objects: colliculus_core::objects::Objects,
    live: Mutex<HashMap<(String, String), Arc<Live>>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    #[cfg(all(test, feature = "test-fakes"))]
    adapter: Mutex<Option<Arc<dyn StreamEngine>>>,
}

struct Live {
    ready: AtomicBool,
    audio: Mutex<Audio>,
    changed: Notify,
}

/// Dropping the open call closes its stream, including during vendor setup.
pub struct StreamCall {
    pub accepted: oneshot::Receiver<Result<(), Refusal>>,
    pub events: mpsc::UnboundedReceiver<StreamEvent>,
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
            objects: colliculus_core::objects::Objects::new(
                inputs.store.clone(),
                inputs.clock.clone(),
            ),
            store: RealtimeStore::new(inputs.store.clone()),
            inputs,
            live: Mutex::default(),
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
    ) -> Result<StreamCall, Refusal> {
        cortexkit_role_media::check_caller_id(&request.stream_id, "stream_id")
            .map_err(|_| invalid("stream_id"))?;
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| {
                row.engine.kind == Kind::StreamTranscribe && row.engine.model == request.model
            })
            .ok_or_else(|| unsupported("model"))?;
        let declared = self
            .inputs
            .declared
            .read()
            .map_err(|_| unavailable())?
            .iter()
            .find(|engine| engine.kind == Kind::StreamTranscribe && engine.model == request.model)
            .cloned();
        let engine = declared.clone().unwrap_or_else(|| row.engine.clone());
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
        if request.bias.is_some() {
            return Err(unsupported("bias"));
        }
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
            .map_err(|_| engine_unavailable("catalog_unavailable"))?
            .ok_or_else(|| engine_unavailable("no_catalog"))?;
        let CatalogValue::Entry(entry) = entry.value else {
            return Err(engine_unavailable("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(engine_unavailable("unpriced"));
        }
        if declared.is_none() {
            return Err(engine_unavailable("credential_unavailable"));
        }
        let base = entry
            .wire_api
            .ok_or_else(|| engine_unavailable("no_catalog"))?;
        let key = (principal.to_owned(), request.stream_id.clone());
        let mut live = self.live.lock().unwrap();
        if live.contains_key(&key) || self.store.stream(principal, &request.stream_id)?.is_some() {
            return Err(permanent("stream_id_reuse"));
        }
        let permit = lane.acquire()?;
        let state = Arc::new(Live {
            ready: AtomicBool::new(false),
            audio: Mutex::default(),
            changed: Notify::new(),
        });
        live.insert(key.clone(), state.clone());
        drop(live);
        let (events, receive_events) = mpsc::unbounded_channel();
        let (answer, receive_answer) = oneshot::channel();
        let (accepted, receive_accepted) = oneshot::channel();
        let (cancel, cancelled) = watch::channel(false);
        let service = self.clone();
        let task = tokio::spawn(async move {
            let result = service
                .run(worker::Run {
                    segments: Vec::new(),
                    next_segment: 0,
                    accepted: Some(accepted),
                    key: key.clone(),
                    request,
                    engine,
                    base,
                    adapter,
                    live: state.clone(),
                    cancelled,
                    events,
                    _permit: Some(permit),
                })
                .await;
            state.ready.store(false, Ordering::Release);
            state.audio.lock().unwrap().close();
            service.live.lock().unwrap().remove(&key);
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

    pub async fn audio(&self, principal: &str, params: Value) -> Result<(), Refusal> {
        let input: Input = serde_json::from_value(params).map_err(|_| invalid("params"))?;
        let id = match &input {
            Input::Audio(request) => &request.stream_id,
            Input::End(request) => &request.stream_id,
        };
        let live = self
            .live
            .lock()
            .unwrap()
            .get(&(principal.into(), id.clone()))
            .cloned()
            .ok_or_else(|| permanent("stream_closed"))?;
        let receive = live
            .audio
            .lock()
            .unwrap()
            .insert(input, !live.ready.load(Ordering::Acquire))?;
        live.changed.notify_one();
        receive
            .await
            .unwrap_or_else(|_| Err(permanent("stream_closed")))
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.inputs.config.vendor_timeout_s)
    }

    pub async fn shutdown(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        for (_, live) in self.live.lock().unwrap().drain() {
            live.audio.lock().unwrap().close();
        }
    }

    pub async fn recover(&self) -> Result<(), Refusal> {
        for record in self.store.recover(self.inputs.clock.now_ms())? {
            if matches!(record.work, Work::Stream { .. }) {
                self.release(&record.admission).await;
                self.store.clear_cleanup(&record.usage.record_id)?;
            }
        }
        Ok(())
    }

    async fn release(&self, admission: &AccountForAnswer) {
        let request = AccountObserveRequest::new(
            format!("{}/finished", admission.admission.id),
            ObserveKind::RunFinished,
        )
        .with_admission_id(&admission.admission.id)
        .with_observed_at_ms(self.inputs.clock.now_ms());
        let _ = tokio::time::timeout(self.timeout(), self.inputs.routing.account_observe(request))
            .await;
    }

    async fn answer(&self, principal: &str, answer: StreamAnswer) -> Result<StreamAnswer, Refusal> {
        use colliculus_core::objects::{ObjectService, UploadAppendHead};
        use cortexkit_role_media::objects::{
            MediaValue, OutputObject, UploadBeginRequest, UploadCommitRequest,
        };
        let bytes = serde_json::to_vec(&answer).map_err(|_| unavailable())?;
        if bytes.len() <= cortexkit_role_media::MESSAGE_MAX {
            return Ok(answer);
        }
        // A long dictation must remain retrievable even when its final list no longer fits a reply.
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let upload = self
            .objects
            .upload_begin(
                principal,
                UploadBeginRequest::new(
                    "application/json".into(),
                    bytes.len() as u64,
                    hash.clone(),
                ),
            )
            .await?;
        for (index, chunk) in bytes
            .chunks(cortexkit_role_media::CHUNK_MAX as usize)
            .enumerate()
        {
            self.objects
                .upload_append_framed(
                    principal,
                    UploadAppendHead {
                        upload_id: upload.upload_id.clone(),
                        offset: index as u64 * cortexkit_role_media::CHUNK_MAX,
                    },
                    chunk,
                )
                .await?;
        }
        self.objects
            .upload_commit(
                principal,
                UploadCommitRequest::new(upload.upload_id.clone()),
            )
            .await?;
        Ok(StreamAnswer::Object(OutputObject::new(
            MediaValue::new("application/json".into(), bytes.len() as u64, hash)
                .with_object_id(upload.upload_id),
        )))
    }
}

fn unsupported(field: &str) -> Refusal {
    let mut refusal = permanent("unsupported");
    refusal.detail.members.insert("field".into(), field.into());
    refusal
}

fn engine_unavailable(reason: &str) -> Refusal {
    let mut refusal = if reason == "catalog_unavailable" {
        unavailable()
    } else {
        permanent("engine_unavailable")
    };
    refusal.code = "engine_unavailable".into();
    refusal
        .detail
        .members
        .insert("reason".into(), reason.into());
    refusal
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
