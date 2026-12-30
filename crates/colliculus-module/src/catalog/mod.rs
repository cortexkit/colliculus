//! Catalog reads and durable cache refreshes, serialized per provider and model.

use crate::peers::{PeerError, PeerTransport, SubcPeerTransport};
use async_trait::async_trait;
pub use colliculus_core::catalog::{CatalogAnswer, CatalogEntry, CatalogRecord, CatalogValue};
use colliculus_core::{
    catalog,
    store::{sqlite_refusal, Store},
    usage::trials::{self, Trial},
};
use colliculus_engines::{
    engine::may_carry_key,
    rows::{EngineBases, EngineRow},
};
use cortexkit_role_media::{
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
};
use fusiform_protocol::{
    money::RateValue,
    refusal::{CODE_CATALOG_WITHDRAWN, CODE_NO_COVERAGE},
    served_fact_key_matches, CatalogGetResponse,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::BindIdentity;
use tokio::sync::{watch, Notify};

mod trust;
use trust::Trust;
pub use trust::{TrustCheck, TrustReader, TrustSource};

pub const READ_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CatalogError {
    #[error("catalog transport unavailable")]
    Unavailable,
    #[error("catalog refused the read")]
    Refused,
    /// The catalog has never recorded the model. The refusal carries this
    /// timestamp, if any, and names no trust period.
    #[error("catalog does not know the model")]
    NoCoverage(Option<i64>),
    #[error("catalog reply could not be decoded")]
    InvalidReply,
    #[error("catalog read timed out")]
    Timeout,
    #[error("catalog store unavailable")]
    StoreUnavailable,
    #[error("catalog trust was withdrawn")]
    Withdrawn,
    #[error("catalog data is from an earlier trust period")]
    Outdated,
    #[error("catalog trust could not be checked")]
    TrustUnknown,
}

/// Startup needs to tell a damaged database from an unavailable catalog.
pub(crate) enum CatalogReadError {
    Catalog(CatalogError),
    Sqlite(rusqlite::Error),
}

impl From<CatalogError> for CatalogReadError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

impl CatalogReadError {
    pub(crate) fn into_refusal(self, refusal: Refusal) -> Refusal {
        match self {
            Self::Sqlite(error) => sqlite_refusal(refusal, &error),
            Self::Catalog(_) => refusal,
        }
    }
}

/// The refusal reason for data that a compromised catalog may have changed.
pub const WITHDRAWN_REASON: &str = "catalog_withdrawn";
/// The refusal reason when it can't be told whether the data was withdrawn.
/// Unlike an outage, apps say that the model list can't be checked.
pub const UNCHECKED_REASON: &str = "catalog_unchecked";
pub const WITHDRAWN_MESSAGE: &str =
    "CortexKit stopped using its model list. Cloud engines are off until a verified list arrives.";
pub const UNCHECKED_MESSAGE: &str =
    "The model list can't be checked right now. Cloud engines are off until it can.";

impl CatalogError {
    /// The `reason` of an `engine_unavailable` refusal.
    pub fn reason(self) -> &'static str {
        match self {
            Self::Withdrawn => WITHDRAWN_REASON,
            Self::TrustUnknown => UNCHECKED_REASON,
            _ => "catalog_unavailable",
        }
    }
}

/// Whether a later catalog read can end this refusal by itself. A withdrawal
/// lasts, and so does a model the catalog doesn't offer.
pub(crate) fn transient(reason: &str) -> bool {
    matches!(reason, "catalog_unavailable" | UNCHECKED_REASON)
}

pub(crate) fn message(reason: &str) -> &'static str {
    match reason {
        WITHDRAWN_REASON => WITHDRAWN_MESSAGE,
        UNCHECKED_REASON => UNCHECKED_MESSAGE,
        _ => "engine unavailable",
    }
}

/// The refusal of a request whose engine has no usable catalog data.
pub(crate) fn unavailable(reason: &str) -> Refusal {
    let mut detail = RefusalDetail::new(RefusalClass::Permanent);
    if transient(reason) {
        detail = RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5_000);
    }
    detail.members.insert("reason".into(), reason.into());
    Refusal::new("engine_unavailable".into(), message(reason).into(), detail)
}

#[async_trait]
pub trait CatalogSource: Send + Sync {
    async fn get(
        &self,
        provider: &str,
        model: &str,
        rate_keys: &[String],
    ) -> Result<CatalogAnswer, CatalogError>;
}

#[derive(Clone)]
pub struct CatalogClient {
    transport: Arc<dyn PeerTransport>,
}

impl CatalogClient {
    pub fn new(transport: Arc<dyn PeerTransport>) -> Self {
        Self { transport }
    }

    pub fn with_consumer(consumer: Arc<SubcConsumer>, options: CallOptions) -> Self {
        // Fusiform serves catalog.get on its tool surface only; a management
        // bind is refused with target_unavailable.
        Self::new(Arc::new(SubcPeerTransport::tool(
            consumer,
            "fusiform",
            BindIdentity::new("colliculus", "peers"),
            options,
        )))
    }

    async fn read(
        &self,
        provider: &str,
        model: &str,
        rate_keys: &[String],
    ) -> Result<CatalogAnswer, CatalogError> {
        match self
            .transport
            .call(
                "catalog.get",
                json!({"provider_id": provider, "model_id": model,
                    "fact_prefixes": ["wire.api", "rate.", "quality.decommissioned",
                        "limit.output_video_tokens_per_second.resolution."]}),
            )
            .await
        {
            Ok(bytes) => decode(&bytes, provider, model, rate_keys),
            // Current named reads never ask for an instant before coverage began,
            // so no_coverage is an authoritative unknown model or provider.
            Err(PeerError::Refused(body)) if body["code"] == CODE_NO_COVERAGE => {
                Err(CatalogError::NoCoverage(timestamp(&body)?))
            }
            Err(PeerError::Refused(body)) if body["code"] == CODE_CATALOG_WITHDRAWN => {
                Err(CatalogError::Withdrawn)
            }
            Err(PeerError::Refused(_)) => Err(CatalogError::Refused),
            Err(PeerError::Unavailable) => Err(CatalogError::Unavailable),
            Err(PeerError::InvalidReply) => Err(CatalogError::InvalidReply),
        }
    }
}

#[async_trait]
impl CatalogSource for CatalogClient {
    async fn get(
        &self,
        provider: &str,
        model: &str,
        rate_keys: &[String],
    ) -> Result<CatalogAnswer, CatalogError> {
        tokio::time::timeout(READ_TIMEOUT, self.read(provider, model, rate_keys))
            .await
            .map_err(|_| CatalogError::Timeout)?
    }
}

fn timestamp(body: &Value) -> Result<Option<i64>, CatalogError> {
    match body.get("resolved_at_ms") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_i64()
            .map(|timestamp| (timestamp >= 0).then_some(timestamp))
            .ok_or(CatalogError::InvalidReply),
    }
}

/// The daemon delivers a tool reply as {"result": <payload>}; fusiform's own
/// fixtures pin the bare payload. Accept both, since the payload itself never
/// has a `result` member.
fn result_payload(mut body: Value) -> Value {
    body.as_object_mut()
        .and_then(|object| {
            (object.len() == 1)
                .then(|| object.remove("result"))
                .flatten()
        })
        .unwrap_or(body)
}

/// What one rate key says.
enum RateFact {
    /// Its state, and the price if it's one that estimates can use.
    Own(&'static str, Option<catalog::Rate>),
    /// Billed at the rate under this key.
    At(String),
}

fn rate_fact(key: &str, fact: &Value) -> Result<RateFact, CatalogError> {
    let rate: RateValue =
        serde_json::from_value(fact.clone()).map_err(|_| CatalogError::InvalidReply)?;
    Ok(match rate {
        RateValue::Priced {
            amount,
            per,
            inherited_from,
            ..
        } => {
            // A borrowed list price is not the price of this route.
            // Unit rates carry `per`; bare token rates are per million.
            let per = per.or_else(|| (!key.contains(".per_")).then_some(1_000_000));
            let rate = match (u64::try_from(amount.units), per.filter(|per| *per > 0)) {
                (Ok(units), Some(per))
                    if inherited_from.is_none() && amount.currency.as_str() == "USD" =>
                {
                    Some(catalog::Rate {
                        units,
                        exponent: amount.exponent,
                        per,
                    })
                }
                _ => None,
            };
            RateFact::Own("priced", rate)
        }
        RateValue::StatedZero { .. } => RateFact::Own("stated_zero", None),
        RateValue::Unpriced { .. } => RateFact::Own("unpriced", None),
        RateValue::BilledAs { key } => RateFact::At(key),
    })
}

fn decode(
    bytes: &[u8],
    provider: &str,
    model: &str,
    rate_keys: &[String],
) -> Result<CatalogAnswer, CatalogError> {
    let body: Value = serde_json::from_slice(bytes).map_err(|_| CatalogError::InvalidReply)?;
    let mut body = result_payload(body);
    let resolved_at_ms = timestamp(&body)?;
    // Older negative answers can omit the timestamp. Normalize only that field
    // so the protocol type still validates the rest of the response envelope.
    if resolved_at_ms.is_none() {
        body.as_object_mut()
            .ok_or(CatalogError::InvalidReply)?
            .insert("resolved_at_ms".into(), json!(-1));
    }
    let reply: CatalogGetResponse =
        serde_json::from_value(body).map_err(|_| CatalogError::InvalidReply)?;
    if reply.next_page_token.is_some() {
        return Err(CatalogError::InvalidReply);
    }
    let identity = format!("{provider}/{model}");
    let retired = reply
        .retired
        .iter()
        .any(|retired| retired.model == identity);
    let value = match (retired, reply.models.get(&identity)) {
        (true, None) => CatalogValue::Tombstone,
        (false, Some(facts)) => {
            // Served bare (`true` only; absence means not decommissioned),
            // unlike `wire.api`, which comes as `{value, from}`.
            let decommissioned = facts
                .get("quality.decommissioned")
                .map(|fact| fact.as_bool().ok_or(CatalogError::InvalidReply))
                .transpose()?
                .unwrap_or(false);
            let wire_api = facts
                .get("wire.api")
                .map(|fact| {
                    fact.get("value")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .ok_or(CatalogError::InvalidReply)
                })
                .transpose()?
                // Keys are sent to this address, so an unencrypted one is no address.
                .filter(|address| {
                    let url = reqwest::Url::parse(address).ok();
                    url.is_none_or(|url| may_carry_key(&url))
                });
            let mut price_states = BTreeMap::new();
            let mut pricing = catalog::Pricing::default();
            for (key, fact) in facts {
                if let Some(resolution) =
                    key.strip_prefix("limit.output_video_tokens_per_second.resolution.")
                {
                    if let Some(quantity) = fact.as_u64().filter(|quantity| *quantity > 0) {
                        pricing
                            .video_tokens_per_second
                            .insert(resolution.to_owned(), quantity);
                    }
                    continue;
                }
                if rate_keys
                    .iter()
                    .any(|rate_key| served_fact_key_matches(rate_key, key))
                    || (key == "rate.output_video.per_second"
                        && rate_keys.iter().any(|key| key == "rate.output_video"))
                {
                    // Thinking, for example, can be billed at the output rate. The
                    // price then stands under that other key.
                    let (state, rate) = match rate_fact(key, fact)? {
                        RateFact::At(target) => match facts.get(&target) {
                            Some(fact) => match rate_fact(&target, fact)? {
                                RateFact::Own(state, rate) => (state, rate),
                                RateFact::At(_) => ("billed_as", None),
                            },
                            None => ("billed_as", None),
                        },
                        RateFact::Own(state, rate) => (state, rate),
                    };
                    if let Some(rate) = rate {
                        pricing.usd.insert(key.clone(), rate);
                    }
                    price_states.insert(key.clone(), state.into());
                }
            }
            CatalogValue::Entry(CatalogEntry {
                decommissioned,
                wire_api,
                price_states,
                pricing,
            })
        }
        _ => return Err(CatalogError::InvalidReply),
    };
    Ok(CatalogAnswer {
        trust_id: reply.trust_id,
        resolved_at_ms,
        value,
    })
}

#[derive(Clone, Copy)]
struct Completion {
    generation: u64,
    result: Result<(), CatalogError>,
}

struct ReadState {
    running: bool,
    pending: bool,
    generation: u64,
    completed: watch::Sender<Completion>,
}

// Fusiform prices a model once, shared by every kind that uses it.
type CatalogKey = (String, String);
type ReadSlots = BTreeMap<CatalogKey, Arc<Mutex<ReadState>>>;

/// A ticket waits for the read requested by its trigger, including a coalesced read.
pub struct Refresh {
    generation: u64,
    completed: watch::Receiver<Completion>,
}

impl Refresh {
    pub async fn wait(mut self) -> Result<(), CatalogError> {
        let completion = self
            .completed
            .wait_for(|completion| completion.generation >= self.generation)
            .await
            .map_err(|_| CatalogError::Unavailable)?;
        completion.result
    }
}

#[derive(Clone)]
pub struct CatalogService {
    store: Arc<Mutex<Store>>,
    store_updates_stopped: Arc<AtomicBool>,
    source: Arc<dyn CatalogSource>,
    reads: Arc<Mutex<ReadSlots>>,
    changed: watch::Sender<u64>,
    switched_off: Arc<Notify>,
    trust: Arc<Trust>,
    rows: Arc<[EngineRow]>,
}

impl CatalogService {
    pub fn new(
        store: Arc<Mutex<Store>>,
        source: Arc<dyn CatalogSource>,
        trust: Arc<dyn TrustSource>,
    ) -> Self {
        let (seen, switched_off) = store.lock().map_or_else(
            |_| Default::default(),
            |store| {
                let seen = catalog::trust_seen(&store).ok().flatten();
                (seen, store.engine_switched_off())
            },
        );
        Self {
            switched_off,
            store,
            store_updates_stopped: Arc::default(),
            source,
            reads: Arc::default(),
            changed: watch::channel(0).0,
            trust: Arc::new(Trust::new(trust, seen)),
            rows: Arc::default(),
        }
    }

    /// The rows whose copies are read again when they turn out to be from an
    /// earlier trust period.
    pub fn with_rows(mut self, rows: &[EngineRow]) -> Self {
        self.rows = rows.into();
        self
    }

    /// A committed answer invalidates derived engine sets, even for external refreshes.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// What this computer has learned about each engine by using it, by provider and
    /// model. An engine that isn't in here was never tried.
    pub(crate) fn trials(&self) -> Result<HashMap<(String, String), Trial>, CatalogReadError> {
        let store = self
            .store
            .lock()
            .map_err(|_| CatalogError::StoreUnavailable)?;
        trials::all(store.connection()).map_err(CatalogReadError::Sqlite)
    }

    /// Signalled when [`Self::trials`] has a newly switched-off engine.
    pub fn engine_switched_off(&self) -> Arc<Notify> {
        self.switched_off.clone()
    }

    /// Changes of the catalog's trust, seen by any check.
    pub fn trust_changes(&self) -> watch::Receiver<TrustCheck> {
        self.trust.subscribe()
    }

    /// The saved copy, if it may be used now. Every reader of saved addresses
    /// and prices goes through here, so none can use what was withdrawn.
    pub fn record(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<CatalogRecord>, CatalogError> {
        self.record_with_diagnosis(provider, model)
            .map_err(|error| match error {
                CatalogReadError::Catalog(error) => error,
                CatalogReadError::Sqlite(_) => CatalogError::StoreUnavailable,
            })
    }

    pub(crate) fn record_with_diagnosis(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<CatalogRecord>, CatalogReadError> {
        let check = self.trust();
        if check.is_withdrawn() {
            return Err(CatalogError::Withdrawn.into());
        }
        if check == TrustCheck::Unknown {
            return Err(CatalogError::TrustUnknown.into());
        }
        let record = {
            let store = self
                .store
                .lock()
                .map_err(|_| CatalogError::StoreUnavailable)?;
            catalog::record(&store, provider, model).map_err(CatalogReadError::Sqlite)?
        };
        if let Some(record) = &record {
            let permitted = check.permits(record.trust_id.as_deref());
            if permitted == Err(CatalogError::Outdated) {
                self.reread(provider, model);
            }
            permitted?;
        }
        Ok(record)
    }

    /// Starts a read for a copy that may no longer be used, unless one runs.
    fn reread(&self, provider: &str, model: &str) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let row = self
            .rows
            .iter()
            .find(|row| row.engine.provider == provider && row.engine.model == model);
        let running = self
            .reads
            .lock()
            .expect("catalog read map poisoned")
            .get(&(provider.to_owned(), model.to_owned()))
            .is_some_and(|slot| slot.lock().expect("catalog read state poisoned").running);
        if let Some(row) = row.filter(|_| !running) {
            drop(self.trigger(row));
        }
    }

    /// Trust as known without waiting, from a look at most a second old. With
    /// no trust file this is the last status answer, and status is asked again
    /// in the background once that answer is a second old.
    pub fn trust(&self) -> TrustCheck {
        let look = self.trust.look(trust::CACHE);
        self.save_trust();
        if look.ask {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let service = self.clone();
                runtime.spawn(async move { service.trust_now().await });
            }
        }
        look.check
    }

    /// Whether the catalog withdrew its data. Running calls and dictations ask
    /// this; for them an unknown answer is no reason to end.
    pub fn withdrawn(&self) -> bool {
        self.trust().is_withdrawn()
    }

    async fn trust_now(&self) -> TrustCheck {
        let check = self.trust.check().await;
        self.save_trust();
        check
    }

    /// Looks at trust again and tells `trust_changes` what is new.
    pub async fn refresh_trust(&self) -> TrustCheck {
        let check = self.trust.recheck().await;
        self.save_trust();
        check
    }

    /// Whether a request built from a copy read under `trust_id` may still be
    /// sent. Ask right before reading the vendor key and right before the
    /// send: trust can be withdrawn while a key is read or a job waits.
    pub async fn permit_send(&self, trust_id: Option<&str>) -> Result<(), CatalogError> {
        self.trust_now().await.permits(trust_id)
    }

    fn save_trust(&self) {
        self.trust.save(|seen| {
            self.store.lock().is_ok_and(|store| {
                !self.store_updates_stopped.load(Ordering::Relaxed)
                    && catalog::set_trust_seen(&store, seen).is_ok()
            })
        });
    }

    /// Reads already sent can still finish, but their replies must not write
    /// to a store that startup has found to be damaged.
    pub(crate) fn stop_store_updates(&self) {
        let _store = self.store.lock();
        self.store_updates_stopped.store(true, Ordering::Relaxed);
    }

    /// Spawn independently of the waiter so cancelling a caller cannot strand a read.
    pub fn trigger(&self, row: &EngineRow) -> Refresh {
        let slot = self
            .reads
            .lock()
            .expect("catalog read map poisoned")
            .entry((row.engine.provider.clone(), row.engine.model.clone()))
            .or_insert_with(|| {
                Arc::new(Mutex::new(ReadState {
                    running: false,
                    pending: false,
                    generation: 0,
                    completed: watch::channel(Completion {
                        generation: 0,
                        result: Ok(()),
                    })
                    .0,
                }))
            })
            .clone();
        let mut state = slot.lock().expect("catalog read state poisoned");
        let generation = state.generation + 1;
        let ticket = Refresh {
            generation,
            completed: state.completed.subscribe(),
        };
        if state.running {
            state.pending = true;
        } else {
            state.running = true;
            state.generation = generation;
            let service = self.clone();
            let row = row.clone();
            let worker_slot = slot.clone();
            tokio::spawn(async move { service.run(row, worker_slot).await });
        }
        ticket
    }

    pub async fn refresh(&self, row: &EngineRow) -> Result<(), CatalogError> {
        self.trigger(row).wait().await
    }

    async fn read_and_apply(&self, row: &EngineRow) -> Result<(), CatalogError> {
        let before = self.trust_now().await;
        if before.is_withdrawn() {
            return Err(CatalogError::Withdrawn);
        }
        if before == TrustCheck::Unknown {
            return Err(CatalogError::TrustUnknown);
        }
        let answer = tokio::time::timeout(
            READ_TIMEOUT,
            self.source
                .get(&row.engine.provider, &row.engine.model, &row.rate_keys),
        )
        .await
        .map_err(|_| CatalogError::Timeout)?;
        let answer = match answer {
            // The refusal belongs to the period that was current before the
            // request, and the check below drops it if that period has ended.
            Err(CatalogError::NoCoverage(resolved_at_ms)) => CatalogAnswer {
                trust_id: before.id().map(str::to_owned),
                resolved_at_ms,
                value: CatalogValue::Tombstone,
            },
            Err(CatalogError::Withdrawn) => {
                self.trust.refused_as_withdrawn();
                self.save_trust();
                return Err(CatalogError::Withdrawn);
            }
            answer => answer?,
        };
        self.trust_now().await;
        let store = self
            .store
            .lock()
            .map_err(|_| CatalogError::StoreUnavailable)?;
        if self.store_updates_stopped.load(Ordering::Relaxed) {
            return Err(CatalogError::StoreUnavailable);
        }
        // Look at the file once more under the store lock, so an answer from a
        // period that has just ended can't replace a newer one.
        let permitted = self
            .trust
            .look(Duration::ZERO)
            .check
            .permits(answer.trust_id.as_deref());
        if permitted.is_err() {
            drop(store);
            self.save_trust();
            return permitted;
        }
        let applied = catalog::apply(&store, &row.engine.provider, &row.engine.model, &answer)
            .map_err(|_| CatalogError::StoreUnavailable)?;
        drop(store);
        if applied {
            self.changed.send_modify(|generation| *generation += 1);
        }
        Ok(())
    }

    async fn run(&self, row: EngineRow, slot: Arc<Mutex<ReadState>>) {
        loop {
            let result = self.read_and_apply(&row).await;
            let mut state = slot.lock().expect("catalog read state poisoned");
            state.completed.send_replace(Completion {
                generation: state.generation,
                result,
            });
            if state.pending {
                state.pending = false;
                state.generation += 1;
            } else {
                state.running = false;
                break;
            }
        }
    }
}

impl EngineBases for CatalogService {
    fn base(&self, _kind: &Kind, provider: &str, model: &str) -> Option<String> {
        match self.record(provider, model).ok()??.value {
            CatalogValue::Entry(entry) => entry.wire_api,
            CatalogValue::Tombstone => None,
        }
    }
}

#[cfg(any(test, feature = "test-fakes"))]
pub mod fake;

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

#[cfg(all(test, feature = "test-fakes"))]
pub(crate) mod samples;

#[cfg(all(test, feature = "test-fakes"))]
mod trust_tests;
