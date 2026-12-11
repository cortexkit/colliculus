//! Catalog reads and durable cache refreshes, serialized per provider and model.

use crate::peers::{PeerError, PeerTransport, SubcPeerTransport};
use async_trait::async_trait;
pub use colliculus_core::catalog::{CatalogAnswer, CatalogEntry, CatalogRecord, CatalogValue};
use colliculus_core::{catalog, store::Store};
use colliculus_engines::rows::{EngineBases, EngineRow};
use cortexkit_role_media::describe::Kind;
use fusiform_protocol::{
    money::RateValue, refusal::CODE_NO_COVERAGE, served_fact_key_matches, CatalogGetResponse,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::BindIdentity;
use tokio::sync::watch;

pub const READ_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CatalogError {
    #[error("catalog transport unavailable")]
    Unavailable,
    #[error("catalog refused the read")]
    Refused,
    #[error("catalog reply could not be decoded")]
    InvalidReply,
    #[error("catalog read timed out")]
    Timeout,
    #[error("catalog store unavailable")]
    StoreUnavailable,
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
                Ok(CatalogAnswer {
                    resolved_at_ms: timestamp(&body)?,
                    value: CatalogValue::Tombstone,
                })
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

fn decode(
    bytes: &[u8],
    provider: &str,
    model: &str,
    rate_keys: &[String],
) -> Result<CatalogAnswer, CatalogError> {
    let mut body: Value = serde_json::from_slice(bytes).map_err(|_| CatalogError::InvalidReply)?;
    // The daemon delivers a tool reply as {"result": <payload>}; fusiform's own
    // fixtures pin the bare payload. Accept both, since the payload itself never
    // has a `result` member.
    if let Some(payload) = body.as_object_mut().and_then(|object| {
        (object.len() == 1)
            .then(|| object.remove("result"))
            .flatten()
    }) {
        body = payload;
    }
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
                .transpose()?;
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
                    let rate: RateValue = serde_json::from_value(fact.clone())
                        .map_err(|_| CatalogError::InvalidReply)?;
                    let state = match rate {
                        RateValue::Priced {
                            amount,
                            per,
                            inherited_from,
                            ..
                        } => {
                            // A borrowed list price is not the price of this route.
                            // Unit rates carry `per`; bare token rates are per million.
                            if inherited_from.is_none() && amount.currency.as_str() == "USD" {
                                let per =
                                    per.or_else(|| (!key.contains(".per_")).then_some(1_000_000));
                                if let (Ok(units), Some(per)) =
                                    (u64::try_from(amount.units), per.filter(|per| *per > 0))
                                {
                                    pricing.usd.insert(
                                        key.clone(),
                                        catalog::Rate {
                                            units,
                                            exponent: amount.exponent,
                                            per,
                                        },
                                    );
                                }
                            }
                            "priced"
                        }
                        RateValue::StatedZero { .. } => "stated_zero",
                        RateValue::Unpriced { .. } => "unpriced",
                        RateValue::BilledAs { .. } => "billed_as",
                    };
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
    source: Arc<dyn CatalogSource>,
    reads: Arc<Mutex<ReadSlots>>,
    changed: watch::Sender<u64>,
}

impl CatalogService {
    pub fn new(store: Arc<Mutex<Store>>, source: Arc<dyn CatalogSource>) -> Self {
        Self {
            store,
            source,
            reads: Arc::default(),
            changed: watch::channel(0).0,
        }
    }

    /// A committed answer invalidates derived engine sets, even for external refreshes.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub fn record(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<CatalogRecord>, CatalogError> {
        let store = self
            .store
            .lock()
            .map_err(|_| CatalogError::StoreUnavailable)?;
        catalog::record(&store, provider, model).map_err(|_| CatalogError::StoreUnavailable)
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
        let answer = tokio::time::timeout(
            READ_TIMEOUT,
            self.source
                .get(&row.engine.provider, &row.engine.model, &row.rate_keys),
        )
        .await
        .map_err(|_| CatalogError::Timeout)??;
        let store = self
            .store
            .lock()
            .map_err(|_| CatalogError::StoreUnavailable)?;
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

#[cfg(feature = "test-fakes")]
pub mod fake;

#[cfg(all(test, feature = "test-fakes"))]
mod tests;
