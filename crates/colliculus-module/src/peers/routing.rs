use std::sync::Arc;

use async_trait::async_trait;
use cortexkit_role_media::errors::{routing_refusal_class, Refusal, RefusalClass, RefusalDetail};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    describe::{check_describe, RoleDescribe},
    engine_measurements::{EngineEvalRequest, EngineMeasurementAnswer, EngineReportRequest},
    observe::AccountObserveRequest,
    wire::read_reply,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use subc_client_rs::consumer::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::bus::BusSession;
use super::RoutingService;
use colliculus_core::routing::ObserveDelivery;
use std::{sync::Mutex, time::Duration};
use tokio::time::Instant;

pub const ROUTE_FACT_STREAM: &str = "route_fact_stream";
// The local bus answers in milliseconds. Leave the caller's attempt time
// for the unchanged direct fallback when a publish hangs or fails.
const OBSERVATION_PUBLISH_CAP: Duration = Duration::from_millis(250);

/// A transport failure is distinct from a peer's unchanged ERROR-frame body.
#[derive(Debug, Clone)]
pub enum PeerError {
    Unavailable,
    Refused(Value),
    InvalidReply,
}

impl PeerError {
    pub(crate) fn from_call_error(error: &CallError) -> Self {
        let body = match error {
            CallError::Module(body) => body,
            // A terminal route error still carries the refusal body. Only a
            // failure without that body should be treated as transport loss.
            CallError::RouteDead(body) => body.as_ref(),
            _ => return Self::Unavailable,
        };
        Self::Refused(serde_json::to_value(body).unwrap_or(Value::Null))
    }
}

#[async_trait]
pub trait PeerTransport: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError>;
}

/// Reuses an authenticated consumer so peer calls retain the module's reserved principal.
pub struct SubcPeerTransport {
    consumer: Arc<SubcConsumer>,
    target: RouteTarget,
    identity: BindIdentity,
    options: CallOptions,
    envelope: Envelope,
}

/// The request body each provider role expects. A management surface takes
/// `{"method", "params"}`; a tool provider takes the tool-call shape
/// `{"name", "arguments"}` and refuses the management shape.
#[derive(Clone, Copy)]
enum Envelope {
    Management,
    Tool,
}

impl Envelope {
    fn encode(self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let body = match self {
            Self::Management => json!({"method":method, "params":params}),
            Self::Tool => json!({"name":method, "arguments":params}),
        };
        serde_json::to_vec(&body).map_err(|_| PeerError::InvalidReply)
    }
}

impl SubcPeerTransport {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        target: RouteTarget,
        identity: BindIdentity,
        options: CallOptions,
    ) -> Self {
        Self {
            consumer,
            target,
            identity,
            options,
            envelope: Envelope::Management,
        }
    }

    /// Calls a module's tool surface, where `method` is the tool name.
    pub fn tool(
        consumer: Arc<SubcConsumer>,
        module_id: &str,
        identity: BindIdentity,
        options: CallOptions,
    ) -> Self {
        Self {
            consumer,
            target: RouteTarget::ToolProvider {
                module_id: module_id.into(),
            },
            identity,
            options,
            envelope: Envelope::Tool,
        }
    }
}

#[async_trait]
impl PeerTransport for SubcPeerTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let body = self.envelope.encode(method, params)?;
        self.consumer
            .call(
                self.target.clone(),
                self.identity.clone(),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|error| PeerError::from_call_error(&error))
    }
}

#[async_trait]
pub trait RoutingPeer: RoutingService {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal>;
}

#[derive(Clone)]
pub struct RoutingClient {
    transport: Arc<dyn PeerTransport>,
    bus: Option<Arc<BusSession>>,
    describe: Arc<tokio::sync::Mutex<()>>,
    cached: Arc<Mutex<(Option<Instant>, Option<RoleDescribe>)>>,
}

impl RoutingClient {
    pub fn new(transport: Arc<dyn PeerTransport>) -> Self {
        Self {
            transport,
            bus: None,
            describe: Default::default(),
            cached: Default::default(),
        }
    }

    pub fn with_bus(mut self, bus: Arc<BusSession>) -> Self {
        bus.set_route_fact_stream(
            self.cached
                .lock()
                .unwrap()
                .1
                .as_ref()
                .is_some_and(|d| d.serves(ROUTE_FACT_STREAM)),
        );
        self.bus = Some(bus);
        self
    }

    pub async fn refresh_capabilities(&self) {
        let _ = self.role_describe().await;
    }

    async fn request<T: Serialize + Send + Sync, A: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
    ) -> Result<A, Refusal> {
        let params =
            serde_json::to_value(params).map_err(|_| routing_error(PeerError::InvalidReply))?;
        let bytes = self
            .transport
            .call(method, params)
            .await
            .map_err(routing_error)?;
        read_reply(&bytes).map_err(|_| routing_error(PeerError::InvalidReply))
    }
}

fn routing_error(error: PeerError) -> Refusal {
    if let PeerError::Refused(body) = error {
        if let Some(code) = body["code"].as_str() {
            let mut detail = RefusalDetail::new(routing_refusal_class(code));
            detail.members.insert("routing_code".into(), json!(code));
            if let Some(members) = body["detail"].as_object() {
                for (key, value) in members {
                    if key != "class" && key != "routing_code" && key != "retry_after_ms" {
                        detail.members.insert(key.clone(), value.clone());
                    }
                }
                detail.retry_after_ms = members.get("retry_after_ms").and_then(Value::as_u64);
            }
            return Refusal::new(
                "routing_refused".into(),
                "routing peer refused the request".into(),
                detail,
            );
        }
    }
    Refusal::new(
        "routing_unavailable".into(),
        "routing peer did not return a valid answer".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}

#[async_trait]
impl RoutingService for RoutingClient {
    fn supports_account_observe_success(&self) -> bool {
        self.cached.lock().unwrap().1.as_ref().is_some_and(|d| {
            d.serves(cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS)
        })
    }

    /// A held describe answers at once, however old: the minute refresh keeps
    /// it current. Only with none held is routing asked, once.
    async fn capability_groups(&self) -> Option<Vec<String>> {
        let held = self
            .cached
            .lock()
            .unwrap()
            .1
            .as_ref()
            .map(|describe| describe.capabilities.clone());
        match held {
            Some(groups) => Some(groups),
            None => RoutingPeer::role_describe(self)
                .await
                .ok()
                .map(|describe| describe.capabilities),
        }
    }

    async fn engine_report(
        &self,
        request: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.request("route.engine_report", &request).await
    }
    async fn engine_eval(
        &self,
        request: EngineEvalRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.request("route.engine_eval", &request).await
    }
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.request("route.account_for", &request).await
    }
    async fn account_release(
        &self,
        request: cortexkit_role_routing::account_release::AccountReleaseRequest,
    ) -> Result<(), Refusal> {
        use cortexkit_role_routing::{account_release, ops::ROUTE_ACCOUNT_RELEASE};
        let answer = self.request(ROUTE_ACCOUNT_RELEASE, &request).await?;
        account_release::check_account_release(&request, &answer)
            .map_err(|_| routing_error(PeerError::InvalidReply))
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<ObserveDelivery, Refusal> {
        let publish_only = self
            .cached
            .lock()
            .unwrap()
            .1
            .as_ref()
            .is_some_and(|d| d.serves(ROUTE_FACT_STREAM));
        let body = serde_json::to_vec(&json!({"op":"route.account_observe", "params": &request}))
            .map_err(|_| routing_error(PeerError::InvalidReply))?;
        if let Some(bus) = &self.bus {
            if publish_only {
                if let Ok(duplicate) = bus
                    .publish_with_budget(
                        "route_fact",
                        &request.event_id,
                        body,
                        OBSERVATION_PUBLISH_CAP,
                    )
                    .await
                {
                    return Ok(ObserveDelivery::Published { duplicate });
                }
            } else {
                // The legacy direct call remains the retry authority. Its result
                // must not wait for a best-effort second transport.
                let id = request.event_id.clone();
                bus.publish_background("route_fact", id, body);
            }
        }
        if let Some(bus) = &self.bus {
            bus.record_direct_observation();
        }
        self.request("route.account_observe", &request)
            .await
            .map(ObserveDelivery::Applied)
    }
}

#[async_trait]
impl RoutingPeer for RoutingClient {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        let _guard = self.describe.lock().await;
        {
            let cache = self.cached.lock().unwrap();
            if let (Some(at), Some(describe)) = &*cache {
                if at.elapsed() < Duration::from_secs(60) {
                    return Ok(describe.clone());
                }
            }
        }
        let result = self
            .request::<_, RoleDescribe>("role.describe", &json!({}))
            .await
            .and_then(|d| {
                check_describe(&d).map_err(|_| routing_error(PeerError::InvalidReply))?;
                Ok(d)
            });
        let mut cache = self.cached.lock().unwrap();
        match result {
            Ok(d) => {
                if let Some(bus) = &self.bus {
                    bus.set_route_fact_stream(d.serves(ROUTE_FACT_STREAM));
                }
                *cache = (Some(Instant::now()), Some(d.clone()));
                Ok(d)
            }
            // A failed refresh keeps serving the last answer for another
            // minute. With no answer yet there is nothing to serve, so the
            // next call asks routing again: startup retries this while routing
            // is still coming up, and must not wait out a minute per failure.
            Err(error) => match cache.1.clone() {
                Some(describe) => {
                    cache.0 = Some(Instant::now());
                    Ok(describe)
                }
                None => Err(error),
            },
        }
    }
}

#[cfg(test)]
mod tests;
