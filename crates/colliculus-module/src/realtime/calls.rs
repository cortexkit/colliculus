//! OpenAI token setup stays in memory; Gemini reserves a durable binding before creating an interaction.

use super::{permanent, Lane, Permit, StreamInputs};
use crate::{
    attempt::outcome,
    catalog::{CatalogError, CatalogValue},
    vault::effective_key,
};
use colliculus_core::{
    privacy::MediaRules,
    realtime::{CallBinding, ForkRecord, RealtimeStore, Record, TokenReferenceKey, Work},
};
use colliculus_engines::engine::{
    realtime::{
        AttachRequest, CallSession, CallUpdate, HangupRequest, MintRequest, RealtimeEngine,
        SessionConfig,
    },
    EngineCredential,
};
use cortexkit_role_media::{
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
    realtime::*,
    usage::{ChargeBasis, UsageRecord, UsageStatus},
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{broadcast, oneshot, watch, Notify};

mod claims;
mod front;
mod gemini;
mod handoffs;
mod openai_live;
mod reference;
pub(crate) mod reply;
mod runtime;
mod transcript;
pub use front::VoiceFrontInputs;
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
mod tokens;
mod usage;
mod worker;
use reference::Reference;

pub struct Calls {
    #[cfg(feature = "test-fakes")]
    gemini_injected: std::collections::BTreeMap<
        colliculus_engines::rows::EngineKey,
        Arc<dyn colliculus_engines::gemini_live::GeminiLiveEngine>,
    >,
    #[cfg(feature = "test-fakes")]
    openai_live_injected: Option<Arc<dyn colliculus_engines::openai_live::OpenaiLiveEngine>>,
    injected: Option<
        std::collections::BTreeMap<colliculus_engines::rows::EngineKey, Arc<dyn RealtimeEngine>>,
    >,
    inputs: StreamInputs,
    privacy: MediaRules,
    budget: colliculus_core::budget::Budget,
    front: Option<VoiceFrontInputs>,
    store: RealtimeStore,
    key: TokenReferenceKey,
    tokens: Mutex<HashMap<String, Arc<Token>>>,
    token_budget_gate: tokio::sync::Mutex<()>,
    claims: claims::Claims,
    gemini_pending: Mutex<HashMap<String, gemini::PendingResources>>,
    gemini_live: Mutex<HashMap<String, Arc<gemini::GeminiLive>>>,
    /// `openai_live` calls whose vendor create was sent, by record id.
    openai_live: Mutex<HashMap<String, Arc<openai_live::LiveCall>>>,
    /// `openai_live` calls whose end is owned by a running task, by record id.
    openai_live_ends: Mutex<HashMap<String, Arc<openai_live::Ending>>>,
    live: Mutex<HashMap<(String, String), Arc<Live>>>,
    recovery: Mutex<Vec<(Record, oneshot::Receiver<()>)>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    #[cfg(all(test, feature = "test-fakes"))]
    adapter: Mutex<Option<Arc<dyn RealtimeEngine>>>,
    #[cfg(all(test, feature = "test-fakes"))]
    gemini_adapter: Mutex<Option<Arc<dyn colliculus_engines::gemini_live::GeminiLiveEngine>>>,
    #[cfg(all(test, feature = "test-fakes"))]
    openai_live_adapter: Mutex<Option<Arc<dyn colliculus_engines::openai_live::OpenaiLiveEngine>>>,
}

/// What a vendor key is read for, which decides how trust in the catalog that
/// named the vendor's address limits it.
#[derive(Clone, Copy)]
enum KeyUse<'a> {
    /// New vendor work, at an address read under this trust id.
    Send(Option<&'a str>),
    /// Joining a running call again. Only a withdrawal stops a running call.
    Running,
    /// Ending or cleaning up what the vendor already holds, at the address
    /// saved with the call.
    Cleanup,
}

struct Token {
    trust_id: Option<String>,
    reference: Reference,
    caller: cortexkit_role_media::usage::UsageCaller,
    session: String,
    base: String,
    admission: AccountForAnswer,
    request: AccountForRequest,
    deadline: tokio::time::Instant,
    engine: Arc<dyn RealtimeEngine>,
    turn: tokio::sync::Mutex<()>,
    state: Mutex<TokenState>,
    changed: Notify,
}
struct TokenState {
    permit: Option<Permit>,
    attaches: usize,
    spent: bool,
    fork: Option<front::Fork>,
    budget_hold: Option<colliculus_core::budget::LiveHold>,
}
struct Live {
    replies: Mutex<reply::Replies>,
    record_id: String,
    log: crate::logging::RequestLog,
    cleanup_ready: std::sync::atomic::AtomicBool,
    end: watch::Sender<bool>,
    answer: watch::Sender<Option<Result<CallEndedAnswer, Refusal>>>,
    events: broadcast::Sender<WatchEvent>,
    fork: Mutex<Option<front::Fork>>,
    target: Mutex<Option<front::Fork>>,
    // The call stays with one agent even if its head moves to another runner.
    yield_refused: std::sync::atomic::AtomicBool,
    notice_display: Option<Arc<dyn crate::peers::PeerTransport>>,
    preparing: tokio::sync::Mutex<u64>,
    prepare_epoch: std::sync::atomic::AtomicU64,
    asking: Mutex<Option<ForkRecord>>,
    retiring: Mutex<Vec<front::Fork>>,
    closing: std::sync::atomic::AtomicBool,
    refresh_on_ask: std::sync::atomic::AtomicBool,
    /// A turn of the agent's head session ended since the last tail read.
    turn_dirty: std::sync::atomic::AtomicBool,
    /// The newest board change counter a bus wake announced for this agent.
    board_wake: std::sync::atomic::AtomicU64,
    context_wake: Notify,
}

pub struct CallWatch {
    pub initial: WatchEvent,
    pub replay: Vec<WatchEvent>,
    pub events: broadcast::Receiver<WatchEvent>,
}

fn ended_event(answer: &CallEndedAnswer, at_ms: u64) -> WatchEvent {
    let mut event = WatchEvent::new(WatchType::Ended, answer.call_id.clone(), at_ms);
    event.failure.clone_from(&answer.failure);
    event
}

impl Calls {
    pub(crate) fn bus_wake(&self, wake: &crate::peers::bus::wakes::Wake) {
        use crate::peers::bus::wakes::Wake;
        use std::sync::atomic::Ordering;
        // The voice holds no memories, so a memory change needs no read.
        if matches!(wake, Wake::Memory | Wake::Catalog | Wake::CatalogTrust) {
            return;
        }
        for live in self.live.lock().unwrap().values() {
            if live.closing.load(Ordering::Acquire) {
                continue;
            }
            let Some(agent) = live
                .target
                .lock()
                .unwrap()
                .as_ref()
                .filter(|fork| wake.matches(&fork.agent, &fork.target))
                .map(|fork| fork.agent.clone())
            else {
                continue;
            };
            let wake_kind = match wake {
                Wake::Board { seq, .. } => {
                    live.board_wake.fetch_max(*seq, Ordering::AcqRel);
                    "board"
                }
                _ => {
                    live.turn_dirty.store(true, Ordering::Release);
                    "turn"
                }
            };
            tracing::info!(
                call_id = live.log.call_id,
                agent_id = agent,
                wake_kind,
                "voice bus wake matched"
            );
            live.context_wake.notify_one();
        }
        self.openai_live_bus_wake(wake);
    }

    pub(crate) fn with_adapters(
        mut self,
        adapters: Option<
            std::collections::BTreeMap<
                colliculus_engines::rows::EngineKey,
                Arc<dyn colliculus_engines::engine::realtime::RealtimeEngine>,
            >,
        >,
    ) -> Self {
        self.injected = adapters;
        self
    }

    pub fn new(inputs: StreamInputs) -> Result<Self, Refusal> {
        let store = RealtimeStore::new(inputs.store.clone());
        let candidate: [u8; 32] =
            Sha256::digest(format!("{}{}", uuid::Uuid::new_v4(), uuid::Uuid::new_v4()).as_bytes())
                .into();
        let key = store.token_reference_key(&candidate)?;
        Ok(Self {
            #[cfg(feature = "test-fakes")]
            gemini_injected: Default::default(),
            #[cfg(feature = "test-fakes")]
            openai_live_injected: None,
            injected: None,
            privacy: inputs.config.privacy.clone().into(),
            inputs,
            budget: Default::default(),
            front: None,
            store,
            key,
            tokens: Mutex::default(),
            token_budget_gate: tokio::sync::Mutex::new(()),
            claims: Default::default(),
            gemini_pending: Mutex::default(),
            gemini_live: Mutex::default(),
            openai_live: Mutex::default(),
            openai_live_ends: Mutex::default(),
            live: Mutex::default(),
            recovery: Mutex::default(),
            tasks: Mutex::default(),
            #[cfg(all(test, feature = "test-fakes"))]
            adapter: Mutex::default(),
            #[cfg(all(test, feature = "test-fakes"))]
            gemini_adapter: Mutex::default(),
            #[cfg(all(test, feature = "test-fakes"))]
            openai_live_adapter: Mutex::default(),
        })
    }

    #[cfg(feature = "test-fakes")]
    pub fn set_gemini_adapters(
        &mut self,
        adapters: std::collections::BTreeMap<
            colliculus_engines::rows::EngineKey,
            Arc<dyn colliculus_engines::gemini_live::GeminiLiveEngine>,
        >,
    ) {
        self.gemini_injected = adapters;
    }

    #[cfg(feature = "test-fakes")]
    pub fn set_openai_live_adapter(
        &mut self,
        engine: Arc<dyn colliculus_engines::openai_live::OpenaiLiveEngine>,
    ) {
        self.openai_live_injected = Some(engine);
    }

    pub(crate) fn with_voice_front(mut self, front: Option<VoiceFrontInputs>) -> Self {
        self.front = front;
        self
    }

    pub(crate) fn with_media_rules(mut self, rules: MediaRules) -> Self {
        self.privacy = rules;
        self
    }

    /// The rules this module's jobs, streams and calls share, so the conformance
    /// kit can change them while a job waits or a call runs.
    #[cfg(feature = "test-fakes")]
    pub fn media_rules(&self) -> MediaRules {
        self.privacy.clone()
    }

    pub(crate) fn with_budget(mut self, budget: colliculus_core::budget::Budget) -> Self {
        self.budget = budget;
        self
    }

    pub(crate) fn check_purpose_model(&self, request: &TokenRequest) -> Result<(), Refusal> {
        if self.inputs.rows.iter().any(|row| {
            row.engine.kind == Kind::Realtime
                && row.engine.model == request.model
                && !row.purposes.contains(&request.purpose)
        }) {
            return Err(unsupported("model"));
        }
        // Unknown models go through the existing engine lookup, not purpose inference.
        Ok(())
    }

    /// Every protocol runs this for each token request, before a new call or
    /// dictation holds anything and before a repeat gets its recorded answer or a
    /// new pass. It only refuses the request: a running call goes on.
    fn check_privacy(&self, purpose: RealtimePurpose, local: bool) -> Result<(), Refusal> {
        let kind = match purpose {
            RealtimePurpose::Dictation => Kind::StreamTranscribe,
            _ => Kind::Realtime,
        };
        self.privacy.check(&kind, local)
    }

    /// The privacy check for a repeat, which finds its engine by the recorded
    /// call. An engine this version no longer has counts as remote.
    fn check_repeat_privacy(
        &self,
        purpose: RealtimePurpose,
        record: &Record,
    ) -> Result<(), Refusal> {
        let local = self.inputs.rows.iter().any(|row| {
            row.engine.kind == Kind::Realtime
                && row.engine.provider == record.usage.provider
                && row.engine.model == record.usage.model
                && row.engine.local
        });
        self.check_privacy(purpose, local)
    }

    pub(crate) fn describe_token_log(&self, log: &mut crate::logging::RequestLog) {
        let rows: Vec<_> = self
            .inputs
            .rows
            .iter()
            .filter(|row| row.engine.model == log.model)
            .collect();
        if let Some(row) = rows
            .iter()
            .find(|row| row.engine.kind == Kind::Realtime)
            .or_else(|| rows.first())
        {
            log.engine_kind = row.engine.kind.as_str().to_owned();
            log.provider.clone_from(&row.engine.provider);
            if row.engine.kind == Kind::Realtime
                && !row.purposes.iter().any(|purpose| {
                    serde_json::to_value(purpose).is_ok_and(|purpose| purpose == log.purpose)
                })
            {
                log.reason = "purpose_mismatch".into();
            }
        }
    }

    pub(crate) fn describe_call_log(
        &self,
        log: &mut crate::logging::RequestLog,
        params: &serde_json::Value,
    ) {
        let reference = params
            .get("token_ref")
            .and_then(serde_json::Value::as_str)
            .and_then(|value| Reference::decode(value, &self.key).ok())
            .filter(|reference| reference.principal == log.principal);
        if let Some(reference) = reference {
            log.agent_id = reference.request.agent_id;
            log.decision_id = reference.request.decision_id;
            log.model = reference.request.model;
            log.provider = reference.provider;
            log.credential_id = reference.admission.account.credential_id;
        } else if let Ok(Some(record)) = self.store.call(&log.principal, &log.call_id) {
            log.decision_id = record.usage.decision_id.unwrap_or_default();
            log.model = record.usage.model;
            log.provider = record.usage.provider;
            log.credential_id = record.admission.account.credential_id;
        }
        log.requested_kind = "realtime".into();
        log.engine_kind = "realtime".into();
    }

    fn spawn(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|task| !task.is_finished());
        tasks.push(tokio::spawn(future));
    }
    fn timeout(&self) -> Duration {
        Duration::from_secs(self.inputs.config.vendor_timeout_s)
    }
    fn now(&self) -> u64 {
        self.inputs.clock.now_ms()
    }

    pub fn available(&self, principal: &str, call: &str) -> Result<(), Refusal> {
        // A Gemini call keeps its own reuse rules on its claimed token path.
        if matches!(
            self.store.call_protocol(principal, call)?,
            Some(CallProtocol::OpenAiRealtime | CallProtocol::OpenAiLive)
        ) || self.store.call_ended_answer(principal, call)?.is_some()
        {
            return Err(permanent("call_id_reuse"));
        }
        Ok(())
    }

    fn replay(
        &self,
        principal: &str,
        request: &CallStartedRequest,
    ) -> Result<Option<CallStartedAnswer>, Refusal> {
        if let Some(record) = self.store.call(principal, &request.call_id)? {
            if let Work::Call { binding, .. } = record.work {
                if binding.request == *request {
                    return Ok(Some(binding.answer));
                }
            }
            return Err(permanent("call_id_reuse"));
        }
        if self
            .store
            .call_ended_answer(principal, &request.call_id)?
            .is_some()
        {
            return Err(permanent("call_id_reuse"));
        }
        Ok(None)
    }

    pub async fn ended(
        self: &Arc<Self>,
        principal: &str,
        request: CallEndedRequest,
    ) -> Result<CallEndedAnswer, Refusal> {
        if request.final_report.is_some() || request.video_ms.is_some() {
            id(&request.call_id, "call_id")?;
            let protocol = self.store.call_protocol(principal, &request.call_id)?;
            openai_live::check_end_members(protocol.as_ref(), &request)?;
        }
        if request.final_report.is_some() {
            // Only a Gemini relay can carry reports. Plain ends still allow
            // the legacy tombstone for a call that never attached.
            let record = self.gemini_relay_record(principal, &request.call_id)?;
            return self.gemini_ended(record, request);
        }
        id(&request.call_id, "call_id")?;
        let live = self
            .live
            .lock()
            .unwrap()
            .get(&(principal.into(), request.call_id.clone()))
            .cloned();
        if let Some(live) = live {
            let mut answer = live.answer.subscribe();
            let _ = live.end.send(true);
            loop {
                if let Some(result) = answer.borrow().clone() {
                    return result;
                }
                answer.changed().await.map_err(|_| storage())?;
            }
        }
        if let Some(record) = self.store.gemini_binding(principal, &request.call_id)? {
            gemini::voice_front_binding(&record)?;
            return self.gemini_ended(record, request);
        }
        if self
            .store
            .openai_live_binding(principal, &request.call_id)?
            .is_some()
        {
            return self
                .openai_live_ended(principal, &request.call_id, request.video_ms)
                .await;
        }
        self.store.end_call(principal, &request.call_id, self.now())
    }

    pub fn watch(&self, principal: &str, request: WatchRequest) -> Result<CallWatch, Refusal> {
        id(&request.call_id, "call_id")?;
        // Subscribe before reading the row so an end concurrent with this read is not lost.
        let live = self
            .live
            .lock()
            .unwrap()
            .get(&(principal.into(), request.call_id.clone()))
            .cloned();
        let events = live.as_ref().map(|live| live.events.subscribe());
        let Some(record) = self.store.call(principal, &request.call_id)? else {
            if self.store.call_protocol(principal, &request.call_id)?
                == Some(CallProtocol::OpenAiLive)
            {
                return self.openai_live_watch(principal, &request.call_id);
            }
            return self.gemini_watch(principal, &request.call_id);
        };
        let event = if record.terminal {
            WatchType::Ended
        } else {
            WatchType::Started
        };
        let initial = match &record.work {
            Work::Call {
                ended_answer: Some(answer),
                ..
            } if record.terminal => ended_event(answer, record.usage.finished_at_ms),
            _ => WatchEvent::new(
                event,
                request.call_id,
                if record.terminal {
                    record.usage.finished_at_ms
                } else {
                    record.usage.started_at_ms
                },
            ),
        };
        Ok(CallWatch {
            initial,
            replay: Vec::new(),
            events: events.unwrap_or_else(|| {
                let (_, receive) = broadcast::channel(1);
                receive
            }),
        })
    }

    async fn credential(
        &self,
        provider: &str,
        credential_id: &str,
        url: &str,
        valid_until: Option<u64>,
        key_use: KeyUse<'_>,
    ) -> Result<EngineCredential, Refusal> {
        let valid = || {
            if valid_until.is_some_and(|until| self.now() >= until) {
                Err(crate::realtime::admission_lapsed())
            } else {
                Ok(())
            }
        };
        self.permit_key(key_use).await?;
        valid()?;
        let credential = self.inputs.vault.get_scoped(credential_id).await?;
        let policy = effective_key(provider, &credential.descriptor).map_err(|reason| {
            scope(match reason {
                crate::vault::ScopeMismatch::NoHosts => "no_hosts",
                crate::vault::ScopeMismatch::NoAuth => "no_auth",
            })
        })?;
        if !reqwest::Url::parse(url)
            .ok()
            .is_some_and(|url| url.host_str().is_some_and(|host| policy.allows_host(host)))
        {
            return Err(scope("host_not_allowed"));
        }
        // Callers send as soon as they have the key, so this is also the
        // check right before the send.
        self.permit_key(key_use).await?;
        valid()?;
        // Engines check the destination host against the key's allowed hosts
        // again before sending, so the credential carries the vault's list.
        Ok(EngineCredential::new(
            credential.credential.expose().to_vec(),
            policy.auth,
            policy.invalid_key,
        )
        .with_hosts(policy.hosts))
    }

    async fn permit_key(&self, key_use: KeyUse<'_>) -> Result<(), Refusal> {
        let permitted = match key_use {
            KeyUse::Send(trust_id) => self.inputs.catalog.permit_send(trust_id).await,
            KeyUse::Running if self.inputs.catalog.withdrawn() => Err(CatalogError::Withdrawn),
            KeyUse::Running | KeyUse::Cleanup => Ok(()),
        };
        permitted.map_err(|error| tokens::availability(error.reason()))
    }

    async fn observe(&self, admission: &AccountForAnswer, kind: ObserveKind, suffix: &str) -> bool {
        let request =
            AccountObserveRequest::new(format!("{}/{suffix}", admission.admission.id), kind)
                .with_admission_id(&admission.admission.id)
                .with_observed_at_ms(self.now());
        matches!(
            tokio::time::timeout(self.timeout(), self.inputs.routing.account_observe(request))
                .await,
            Ok(Ok(_))
        )
    }
    async fn release(&self, admission: &AccountForAnswer) {
        self.observe(admission, ObserveKind::RunFinished, "finished")
            .await;
    }

    async fn release_record(&self, record: &Record) -> bool {
        super::observations::Observations::new(&self.inputs)
            .release_record(record, None)
            .await;
        true
    }

    async fn hangup(&self, record: &Record) {
        let Work::Call { binding, .. } = &record.work else {
            return;
        };
        if let Some(engine) = self
            .inputs
            .rows
            .iter()
            .find(|row| {
                row.engine.kind == Kind::Realtime
                    && row.engine.provider == record.usage.provider
                    && row.engine.model == record.usage.model
            })
            .and_then(|row| self.adapter(row).ok())
        {
            let outcome = self
                .hangup_at(
                    &record.base_url,
                    &record.usage.provider,
                    &record.admission.account.credential_id,
                    &binding.request.vendor_session_id,
                    engine,
                )
                .await;
            tracing::info!(
                call_id = record.usage.call_id.as_deref().unwrap_or_default(),
                outcome,
                "voice vendor hangup"
            );
        } else {
            tracing::info!(
                call_id = record.usage.call_id.as_deref().unwrap_or_default(),
                outcome = "engine_unavailable",
                "voice vendor hangup"
            );
        }
    }
    async fn hangup_at(
        &self,
        base: &str,
        provider: &str,
        credential_id: &str,
        call_id: &str,
        engine: Arc<dyn RealtimeEngine>,
    ) -> &'static str {
        let attempt = async {
            let url = colliculus_engines::openai::realtime::hangup_url(base, call_id)
                .map_err(|_| unavailable())?;
            let credential = self
                .credential(provider, credential_id, &url, None, KeyUse::Cleanup)
                .await?;
            engine
                .hangup(HangupRequest {
                    base_url: base.into(),
                    credential,
                    call_id: call_id.into(),
                })
                .await
                .map_err(|error| refusal(outcome::failure(&error)))
        };
        match tokio::time::timeout(self.timeout(), attempt).await {
            Ok(Ok(())) => "completed",
            Ok(Err(_)) => "failed",
            Err(_) => "timeout",
        }
    }

    fn adapter(
        &self,
        row: &colliculus_engines::rows::EngineRow,
    ) -> Result<Arc<dyn RealtimeEngine>, Refusal> {
        let engine = self
            .injected
            .as_ref()
            .and_then(|engines| engines.get(&row.key()).cloned())
            .or_else(|| row.realtime_adapter(self.timeout()))
            .ok_or_else(|| unsupported("model"))?;
        #[cfg(all(test, feature = "test-fakes"))]
        let engine = self.adapter.lock().unwrap().clone().unwrap_or(engine);
        Ok(engine)
    }

    pub async fn recover(self: &Arc<Self>) -> Result<(), Refusal> {
        let records = self.store.recover(self.now())?;
        for record in records {
            match &record.work {
                Work::Gemini(_) => {
                    self.recover_gemini(record)?;
                    continue;
                }
                Work::OpenaiLive(_) => {
                    self.recover_openai_live(record)?;
                    continue;
                }
                Work::Call { .. } => {}
                _ => continue,
            }
            let delivery = super::observations::Observations::new(&self.inputs);
            let release = delivery.begin_release(&record, None).await;
            let (released, release_done) = oneshot::channel();
            self.spawn(async move {
                delivery.retry_release(release).await;
                let _ = released.send(());
            });
            self.recovery.lock().unwrap().push((record, release_done));
        }
        Ok(())
    }
    /// When the records of ended calls and dictation streams are next due for
    /// deletion. Streams share this store, so they have no timer of their own.
    pub fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        self.store.next_timer_ms()
    }

    pub async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        self.store.fire_timer(now_ms).await
    }

    pub fn settled(self: &Arc<Self>) {
        for (record, release_done) in std::mem::take(&mut *self.recovery.lock().unwrap()) {
            let service = self.clone();
            self.spawn(async move {
                let hangup = service.hangup(&record);
                let forks = async {
                    let released = release_done.await.is_ok();
                    let mut attempts = futures_util::stream::FuturesUnordered::new();
                    for fork in record.forks.iter().filter(|_| released) {
                        attempts.push(async {
                            if let Some(front) = &service.front {
                                let runner = (front.runner)(&fork.target);
                                let _ = runner.fork_end(&fork.fork_id).await;
                            }
                            let _ = service.store.remove_fork(&record.usage.record_id, fork);
                        });
                    }
                    use futures_util::StreamExt;
                    while attempts.next().await.is_some() {}
                    released
                };
                let (_, released) = tokio::join!(hangup, forks);
                if released {
                    let _ = service.store.clear_cleanup(&record.usage.record_id);
                }
            });
        }
    }
    pub async fn shutdown(&self) {
        // A worker may have spawned cleanup just before being aborted; drain its children too.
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
        self.tokens.lock().unwrap().clear();
        self.gemini_pending.lock().unwrap().clear();
        self.gemini_live.lock().unwrap().clear();
        self.openai_live.lock().unwrap().clear();
        self.openai_live_ends.lock().unwrap().clear();
        self.live.lock().unwrap().clear();
    }
}

fn id(value: &str, field: &str) -> Result<(), Refusal> {
    cortexkit_role_media::check_caller_id(value, field).map_err(|_| super::audio::invalid(field))
}
fn unsupported(field: &str) -> Refusal {
    let mut error = permanent("unsupported");
    error.detail.members.insert("field".into(), field.into());
    error
}
fn scope(reason: &str) -> Refusal {
    let mut error = permanent("credential_scope_mismatch");
    error.detail.members.insert("reason".into(), reason.into());
    error
}
fn unavailable() -> Refusal {
    Refusal::new(
        "vendor_unavailable".into(),
        "vendor unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}
fn storage() -> Refusal {
    let mut error = unavailable();
    error.code = "storage_unavailable".into();
    error.message = "storage unavailable".into();
    error
}
fn refusal(failure: cortexkit_role_media::errors::Failure) -> Refusal {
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
