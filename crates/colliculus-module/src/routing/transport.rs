use super::{route_refusal, unavailable};
use crate::peers::{PeerError, PeerTransport};
use async_trait::async_trait;
use cortexkit_role_media::errors::{routing_refusal_class, Refusal, RefusalDetail};
use cortexkit_role_routing::{
    select_media::{SelectMediaAnswer, SelectMediaRequest},
    wire::read_reply,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_client_rs::{
    consumer::{CallOptions, SubcConsumer},
    RouteHandle,
};

pub(super) struct BoundRoute {
    pub consumer: Arc<SubcConsumer>,
    pub route: RouteHandle,
}

#[async_trait]
impl PeerTransport for BoundRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        // The coordinator owns all application deadlines. In particular it
        // must be able to read a late grant after its submit has timed out.
        let options = CallOptions {
            timeout: Duration::from_secs(u64::from(u32::MAX)),
            ..CallOptions::default()
        };
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|_| PeerError::InvalidReply)?;
        let (_, reply) =
            self.consumer
                .request_cancellable_with_reply(&self.route, body, false, options);
        reply
            .await
            .map(|reply| reply.into_body())
            .map_err(|err| PeerError::from_call_error(&err))
    }
}

pub(super) async fn select(
    transport: &dyn PeerTransport,
    request: SelectMediaRequest,
) -> Result<SelectMediaAnswer, Refusal> {
    let params = serde_json::to_value(request).map_err(|_| unavailable())?;
    let body = transport
        .call("route.select", params)
        .await
        .map_err(|error| {
            if let PeerError::Refused(body) = error {
                if let Some(code) = body["code"].as_str() {
                    let mut detail = RefusalDetail::new(routing_refusal_class(code));
                    detail.retry_after_ms = body["detail"]["retry_after_ms"].as_u64();
                    for field in ["field", "filter"] {
                        if let Some(value) = body["detail"][field].as_str() {
                            detail.members.insert(field.into(), value.into());
                        }
                    }
                    return route_refusal(Refusal::new(
                        code.into(),
                        "routing peer refused selection".into(),
                        detail,
                    ));
                }
            }
            unavailable()
        })?;
    read_reply(&body).map_err(|_| unavailable())
}
