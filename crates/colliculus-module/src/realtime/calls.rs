//! Live calls on `gemini_live` and `openai_live`. Voice and Media creates the
//! vendor call itself and reserves its record first, so one call id never gets a
//! second vendor call.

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
use colliculus_engines::engine::EngineCredential;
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

mod call_fork;
pub(crate) mod claims;
mod end_message;
mod front;
mod gemini;
mod handoffs;
mod language;
mod openai_live;
mod quick_question;
mod reference;
pub(crate) mod reply;
mod retired;
mod tokens;
mod transcript;
pub use front::VoiceFrontInputs;
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
use reference::Reference;

pub struct Calls {
    #[cfg(feature = "test-fakes")]
    gemini_injected: std::collections::BTreeMap<
        colliculus_engines::rows::EngineKey,
        Arc<dyn colliculus_engines::gemini_live::GeminiLiveEngine>,
    >,
    #[cfg(feature = "test-fakes")]
    openai_live_injected: Option<Arc<dyn colliculus_engines::openai_live::OpenaiLiveEngine>>,
    inputs: StreamInputs,
    sets: Option<Arc<crate::service::EngineSets>>,
    privacy: MediaRules,
    budget: colliculus_core::budget::Budget,
    front: Option<VoiceFrontInputs>,
    store: RealtimeStore,
    key: TokenReferenceKey,
    claims: claims::Claims,
    gemini_pending: Mutex<HashMap<String, gemini::PendingResources>>,
    gemini_live: Mutex<HashMap<String, Arc<gemini::GeminiLive>>>,
    /// `openai_live` calls whose vendor create was sent, by record id.
    openai_live: Mutex<HashMap<String, Arc<openai_live::LiveCall>>>,
    /// `openai_live` calls whose end is owned by a running task, by record id.
    openai_live_ends: Mutex<HashMap<String, Arc<openai_live::Ending>>>,
    /// The finished turns that the forks of all calls look out for.
    fork_turns: Mutex<Vec<std::sync::Weak<call_fork::Turns>>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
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

pub struct CallWatch {
    pub initial: WatchEvent,
    pub replay: Vec<WatchEvent>,
    pub events: broadcast::Receiver<WatchEvent>,
    pub(crate) provider: String,
    pub(crate) model: String,
}

fn ended_event(answer: &CallEndedAnswer, at_ms: u64) -> WatchEvent {
    let mut event = WatchEvent::new(WatchType::Ended, answer.call_id.clone(), at_ms);
    event.failure.clone_from(&answer.failure);
    event
}

impl Calls {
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
            privacy: inputs.config.privacy.clone().into(),
            inputs,
            sets: None,
            budget: Default::default(),
            front: None,
            store,
            key,
            claims: Default::default(),
            gemini_pending: Mutex::default(),
            gemini_live: Mutex::default(),
            openai_live: Mutex::default(),
            openai_live_ends: Mutex::default(),
            fork_turns: Mutex::default(),
            tasks: Mutex::default(),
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

    pub(crate) fn with_engine_sets(mut self, sets: Arc<crate::service::EngineSets>) -> Self {
        self.sets = Some(sets);
        self
    }

    fn unoffered_refusal(&self, row: &colliculus_engines::rows::EngineRow) -> Refusal {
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
        let mut refusal = tokens::availability(crate::vault::CREDENTIAL_UNAVAILABLE_REASON);
        refusal
            .detail
            .members
            .insert("reason".into(), reason.into());
        refusal
    }

    /// Every protocol runs this for each token request, before a new call holds
    /// anything and before a repeat gets its recorded answer or a new pass. It
    /// only refuses the request: a running call goes on.
    fn check_privacy(&self, local: bool) -> Result<(), Refusal> {
        self.privacy.check(&Kind::Realtime, local)
    }

    /// The privacy check for a repeat, which finds its engine by the recorded
    /// call. An engine this version no longer has counts as remote.
    fn check_repeat_privacy(&self, record: &Record) -> Result<(), Refusal> {
        let local = self.inputs.rows.iter().any(|row| {
            row.engine.kind == Kind::Realtime
                && row.engine.provider == record.usage.provider
                && row.engine.model == record.usage.model
                && row.engine.local
        });
        self.check_privacy(local)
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

    /// Refuses a call id that a call of the retired protocol or any ended call
    /// has used.
    fn available(&self, principal: &str, call: &str) -> Result<(), Refusal> {
        if self.store.retired_call(principal, call)?.is_some()
            || self.store.call_ended_answer(principal, call)?.is_some()
        {
            return Err(permanent("call_id_reuse"));
        }
        Ok(())
    }

    pub async fn started(
        self: &Arc<Self>,
        principal: &str,
        request: CallStartedRequest,
    ) -> Result<CallStartedAnswer, Refusal> {
        id(&request.call_id, "call_id")?;
        id(&request.vendor_session_id, "vendor_session_id")?;
        if let Some(record) = self.store.gemini_binding(principal, &request.call_id)? {
            return self.gemini_started(record, request).await;
        }
        // On `openai_live` Voice and Media attaches the call itself, so the phone
        // never sends call_started. On `gemini_live` a pass is only ever issued for
        // a recorded call, so without one no `token_ref` can match.
        if self
            .store
            .openai_live_binding(principal, &request.call_id)?
            .is_none()
        {
            self.available(principal, &request.call_id)?;
        }
        Err(permanent("token_call_mismatch"))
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
            // Only a Gemini call can carry reports.
            let record = self.gemini_relay_record(principal, &request.call_id)?;
            return self.gemini_ended(record, request);
        }
        id(&request.call_id, "call_id")?;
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
        match self.store.call_protocol(principal, &request.call_id)? {
            Some(CallProtocol::OpenAiLive) => self.openai_live_watch(principal, &request.call_id),
            Some(CallProtocol::GeminiLive) => self.gemini_watch(principal, &request.call_id),
            Some(_) => self.retired_watch(principal, &request.call_id),
            None => Err(permanent("unknown_call")),
        }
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
        if !policy.allows_url(url) {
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

    /// Releases an admission whose call could not be recorded. The caller gets its
    /// refusal at once; the report goes on in the background.
    fn release(&self, admission: AccountForAnswer) {
        let delivery = super::observations::Observations::new(&self.inputs);
        self.spawn(async move { delivery.release(&admission, None).await });
    }

    /// Recovers calls where they are assembled without dictation. With both,
    /// [`super::recover`] reads the records they share once.
    pub async fn recover(self: &Arc<Self>) -> Result<(), Refusal> {
        let records = self.store.recover(self.now())?;
        self.resume(records).await
    }

    pub(super) async fn resume(self: &Arc<Self>, records: Vec<Record>) -> Result<(), Refusal> {
        for record in records {
            match &record.work {
                Work::Gemini(_) => self.recover_gemini(record)?,
                Work::OpenaiLive(_) => self.recover_openai_live(record)?,
                Work::Call { .. } => self.recover_retired(record).await,
                Work::Stream { .. } => {}
            }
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
        self.gemini_pending.lock().unwrap().clear();
        self.gemini_live.lock().unwrap().clear();
        self.openai_live.lock().unwrap().clear();
        self.openai_live_ends.lock().unwrap().clear();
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
/// Something in CortexKit that a call needs doesn't answer, so the provider was never
/// asked. The code is the one that callers know; the reason tells the two apart.
fn part_unavailable() -> Refusal {
    let mut error = unavailable();
    error
        .detail
        .members
        .insert("reason".into(), crate::causes::PART_UNAVAILABLE.into());
    error
}
fn storage() -> Refusal {
    let mut error = unavailable();
    error.code = "storage_unavailable".into();
    error.message = "storage unavailable".into();
    error
}
fn storage_failure(error: Refusal) -> cortexkit_role_media::errors::Failure {
    let base = storage();
    let mut failure =
        cortexkit_role_media::errors::Failure::new(base.code, base.detail.class, base.message);
    failure.retry_after_ms = base.detail.retry_after_ms;
    if let Some(reason) = error
        .detail
        .members
        .get("reason")
        .and_then(serde_json::Value::as_str)
    {
        failure = failure.with_detail([("reason".into(), reason.into())].into());
    }
    failure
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
