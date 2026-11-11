use std::sync::Arc;

use async_trait::async_trait;
use cortexkit_role_media::errors::{routing_refusal_class, Refusal, RefusalClass, RefusalDetail};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    describe::{check_describe, RoleDescribe},
    engine_measurements::{EngineEvalRequest, EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveAnswer, AccountObserveRequest},
    wire::read_reply,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use subc_client_rs::consumer::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::RoutingService;

/// A transport failure is distinct from a peer's unchanged ERROR-frame body.
#[derive(Debug, Clone)]
pub enum PeerError {
    Unavailable,
    Refused(Value),
    InvalidReply,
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
        let body = match self.envelope {
            Envelope::Management => json!({"method":method, "params":params}),
            Envelope::Tool => json!({"name":method, "arguments":params}),
        };
        let body = serde_json::to_vec(&body).map_err(|_| PeerError::InvalidReply)?;
        self.consumer
            .call(
                self.target.clone(),
                self.identity.clone(),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|error| match error {
                CallError::Module(body) => {
                    PeerError::Refused(serde_json::to_value(body).unwrap_or(Value::Null))
                }
                _ => PeerError::Unavailable,
            })
    }
}

#[async_trait]
pub trait RoutingPeer: RoutingService {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal>;
}

#[derive(Clone)]
pub struct RoutingClient {
    transport: Arc<dyn PeerTransport>,
}

impl RoutingClient {
    pub fn new(transport: Arc<dyn PeerTransport>) -> Self {
        Self { transport }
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
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        self.request("route.account_observe", &request).await
    }
}

#[async_trait]
impl RoutingPeer for RoutingClient {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        let describe = self.request("role.describe", &json!({})).await?;
        check_describe(&describe).map_err(|_| routing_error(PeerError::InvalidReply))?;
        Ok(describe)
    }
}

#[cfg(test)]
mod tests;
