use crate::peers::{PeerError, PeerTransport};
use async_trait::async_trait;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use subc_client_rs::consumer::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::Instant;

// The routing module is being renamed. Try the deployed id before its successor
// so callers work while either side of the rollout is installed.
const LEGACY_ROUTING_MODULE_ID: &str = "prefrontal-routing";
const ROUTING_MODULE_ID: &str = "striatum";

// The pinned SDK skips route.open with a zero budget and cannot guarantee a
// single attempt. Bound its internal route-open retries so an unavailable old
// deployment cannot consume the whole deadline before trying the renamed one.
const ROUTE_OPEN_BUDGET: Duration = Duration::from_millis(750);

fn route_options(mut options: CallOptions) -> CallOptions {
    options.route_retry_deadline = ROUTE_OPEN_BUDGET;
    options
}

pub(super) struct RoutingTransport {
    peers: [Arc<dyn RouteAttempt>; 2],
    deadline: Duration,
}

impl RoutingTransport {
    pub(super) fn with_consumer(consumer: Arc<SubcConsumer>, options: CallOptions) -> Self {
        let deadline = options.route_retry_deadline.min(options.timeout);
        let options = route_options(options);
        let peers = [LEGACY_ROUTING_MODULE_ID, ROUTING_MODULE_ID].map(|module_id| {
            Arc::new(RoutingRoute {
                consumer: consumer.clone(),
                module_id,
                options: options.clone(),
            }) as Arc<dyn RouteAttempt>
        });
        Self { peers, deadline }
    }
}

struct RoutingRoute {
    consumer: Arc<SubcConsumer>,
    module_id: &'static str,
    options: CallOptions,
}

#[derive(Debug)]
enum RouteError {
    Open(Value),
    Final(PeerError),
}

#[async_trait]
trait RouteAttempt: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, RouteError>;
}

#[async_trait]
impl RouteAttempt for RoutingRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, RouteError> {
        let body = serde_json::to_vec(&serde_json::json!({"method":method, "params":params}))
            .map_err(|_| RouteError::Final(PeerError::InvalidReply))?;
        self.consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: self.module_id.into(),
                },
                BindIdentity::new("colliculus", "peers"),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|error| {
                // Route-open refusals are NotSent in this SDK, distinct from module
                // replies. Preserve their code instead of flattening them to transport loss.
                if let Some(body) = error.route_open_refusal() {
                    return RouteError::Open(serde_json::to_value(body).unwrap_or(Value::Null));
                }
                RouteError::Final(match error {
                    CallError::Module(body) => {
                        PeerError::Refused(serde_json::to_value(body).unwrap_or(Value::Null))
                    }
                    _ => PeerError::Unavailable,
                })
            })
    }
}

fn retryable(value: &Value) -> bool {
    matches!(
        value["code"].as_str(),
        Some("unknown_module" | "target_unavailable" | "module_warming")
    )
}

#[async_trait]
impl PeerTransport for RoutingTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let until = Instant::now() + self.deadline;
        let mut delay = Duration::from_millis(100);
        loop {
            let mut last = None;
            for peer in &self.peers {
                let result =
                    tokio::time::timeout_at(until, peer.call(method, params.clone())).await;
                match result {
                    Ok(Ok(answer)) => return Ok(answer),
                    Ok(Err(RouteError::Open(value))) if retryable(&value) => {
                        last = Some(PeerError::Refused(value))
                    }
                    Ok(Err(RouteError::Open(value))) => return Err(PeerError::Refused(value)),
                    Ok(Err(RouteError::Final(error))) => return Err(error),
                    Err(_) => return Err(last.unwrap_or(PeerError::Unavailable)),
                }
            }
            // Warming is a fallback code too: both deployments may be warming.
            // Only these refusal codes retry the pair; message text never decides.
            if Instant::now() + delay >= until {
                return Err(last.unwrap());
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{collections::VecDeque, sync::Mutex};

    struct Scripted {
        id: &'static str,
        calls: Arc<Mutex<Vec<String>>>,
        replies: Mutex<VecDeque<Result<Vec<u8>, RouteError>>>,
    }
    #[async_trait]
    impl RouteAttempt for Scripted {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, RouteError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("{}:{method}", self.id));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected hidden retry")
        }
    }
    fn refused(code: &str) -> Result<Vec<u8>, RouteError> {
        Err(RouteError::Open(
            json!({"code":code, "message":"message deliberately unrelated to the code"}),
        ))
    }
    fn transport(
        first: Vec<Result<Vec<u8>, RouteError>>,
        second: Vec<Result<Vec<u8>, RouteError>>,
    ) -> (RoutingTransport, Arc<Mutex<Vec<String>>>) {
        let calls = Arc::new(Mutex::new(vec![]));
        let peers = [
            (LEGACY_ROUTING_MODULE_ID, first),
            (ROUTING_MODULE_ID, second),
        ]
        .map(|(id, replies)| {
            Arc::new(Scripted {
                id,
                calls: calls.clone(),
                replies: Mutex::new(replies.into()),
            }) as Arc<dyn RouteAttempt>
        });
        (
            RoutingTransport {
                peers,
                deadline: Duration::from_secs(5),
            },
            calls,
        )
    }

    #[tokio::test]
    async fn unknown_first_id_falls_through_for_every_routing_method() {
        for method in [
            "route.account_for",
            "route.account_observe",
            "route.engine_report",
            "route.engine_eval",
            "role.describe",
        ] {
            let (transport, calls) = transport(vec![refused("unknown_module")], vec![Ok(vec![42])]);
            assert_eq!(transport.call(method, json!({})).await.unwrap(), vec![42]);
            assert_eq!(
                *calls.lock().unwrap(),
                [
                    format!("prefrontal-routing:{method}"),
                    format!("striatum:{method}")
                ]
            );
        }
    }

    #[tokio::test]
    async fn nonretryable_first_or_second_refusal_is_final() {
        for second in [false, true] {
            let (transport, calls) = if second {
                transport(
                    vec![refused("target_unavailable")],
                    vec![refused("unauthorized")],
                )
            } else {
                transport(vec![refused("unauthorized")], vec![])
            };
            let PeerError::Refused(refusal) = transport
                .call("role.describe", json!({}))
                .await
                .unwrap_err()
            else {
                panic!("expected refusal");
            };
            assert_eq!(refusal["code"], "unauthorized");
            assert_eq!(calls.lock().unwrap().len(), if second { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn a_routed_module_refusal_cannot_trigger_route_fallback() {
        let value = json!({"code":"unknown_module", "message":"already reached the module"});
        let (transport, calls) = transport(
            vec![Err(RouteError::Final(PeerError::Refused(value.clone())))],
            vec![],
        );
        let PeerError::Refused(actual) = transport
            .call("role.describe", json!({}))
            .await
            .unwrap_err()
        else {
            panic!("expected module refusal");
        };
        assert_eq!(actual, value);
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn both_warming_retries_the_pair_with_backoff() {
        let (transport, calls) = transport(
            vec![refused("module_warming"), refused("unknown_module")],
            vec![refused("module_warming"), Ok(vec![42])],
        );
        let started = Instant::now();
        assert_eq!(
            transport.call("role.describe", json!({})).await.unwrap(),
            vec![42]
        );
        assert_eq!(
            *calls.lock().unwrap(),
            [
                "prefrontal-routing:role.describe",
                "striatum:role.describe",
                "prefrontal-routing:role.describe",
                "striatum:role.describe"
            ]
        );
        assert_eq!(Instant::now() - started, Duration::from_millis(100));
    }
}
