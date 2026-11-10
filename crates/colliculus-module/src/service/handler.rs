use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
};

use async_trait::async_trait;
use colliculus_core::{
    context::ContextService,
    jobs::JobService,
    objects::{ObjectService, UploadAppendHead},
    usage::UsageService,
};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{
    BindDecision, HandlerOutcome, HealthReport, HealthStatus, ModuleHandler, RequestCtx,
    RouteBindRequest, RouteHandle,
};
use subc_protocol::Principal;

use super::internal_error;
use crate::peers::RoutingPeer;

pub struct Services {
    pub objects: Arc<dyn ObjectService>,
    pub jobs: Arc<dyn JobService>,
    pub usage: Arc<dyn UsageService>,
    pub context: Arc<dyn ContextService>,
    pub routing: Arc<dyn RoutingPeer>,
}

struct State {
    services: Services,
    ready: AtomicBool,
    routing_groups: OnceLock<Vec<String>>,
    principals: Mutex<HashMap<RouteHandle, String>>,
}

#[derive(Clone)]
pub struct Handler(Arc<State>);

impl Handler {
    pub fn new(services: Services) -> Self {
        Self(Arc::new(State {
            services,
            ready: AtomicBool::new(false),
            routing_groups: OnceLock::new(),
            principals: Mutex::default(),
        }))
    }

    pub fn routing_groups(&self) -> Option<&[String]> {
        self.0.routing_groups.get().map(Vec::as_slice)
    }

    /// Recovery hooks have distinct owners and run before any caller is admitted.
    pub async fn recover(&self) -> Result<(), Refusal> {
        let services = &self.0.services;
        let describe = services.routing.role_describe().await?;
        self.0
            .routing_groups
            .set(describe.capabilities)
            .map_err(|_| internal_error("recovery already started"))?;
        // Mark interrupted running jobs failed before usage inserts missing records
        // for attempts whose start was persisted before shutdown.
        services.jobs.startup().await?;
        services.usage.startup().await?;
        // Routing startup reports finished jobs to release their router admissions.
        // Only then may settle restore renewal and expiry timers for queued jobs.
        services.routing.startup().await?;
        services.routing.settle().await?;
        services.objects.startup().await?;
        self.0.ready.store(true, Ordering::Release);
        Ok(())
    }

    pub(super) async fn dispatch(
        &self,
        principal: &str,
        op: &str,
        params: Value,
        payload: Option<&[u8]>,
    ) -> Result<Value, Refusal> {
        let services = &self.0.services;
        if payload.is_some() && op != "upload_append" {
            return Err(invalid("method"));
        }
        macro_rules! call {
            ($service:ident, $method:ident) => {
                encode(
                    services
                        .$service
                        .$method(principal, decode(params)?)
                        .await?,
                )
            };
        }
        match op {
            "describe" => encode(crate::describe::describe()?),
            "upload_begin" => call!(objects, upload_begin),
            "upload_append" => {
                if let Some(payload) = payload {
                    if params.get("data").is_some() {
                        return Err(invalid("data"));
                    }
                    let head: UploadAppendHead = decode(params)?;
                    encode(
                        services
                            .objects
                            .upload_append_framed(principal, head, payload)
                            .await?,
                    )
                } else {
                    call!(objects, upload_append)
                }
            }
            "upload_commit" => call!(objects, upload_commit),
            "upload_status" => call!(objects, upload_status),
            "read" => call!(objects, read),
            "submit" => call!(jobs, submit),
            "status" => call!(jobs, status),
            "result" => call!(jobs, result),
            "cancel" => call!(jobs, cancel),
            "context.for_agent" => call!(context, for_agent),
            "usage.read" => call!(usage, read),
            "usage.ack" => call!(usage, ack),
            _ => Err(Refusal::new(
                "unknown_operation".into(),
                "unknown media operation".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )),
        }
    }
}

#[derive(Deserialize)]
struct Request {
    method: String,
    #[serde(default = "empty_params")]
    params: Value,
}

fn empty_params() -> Value {
    json!({})
}
fn invalid(field: &str) -> Refusal {
    let mut detail = RefusalDetail::new(RefusalClass::Permanent);
    detail.members.insert("field".into(), json!(field));
    Refusal::new(
        "invalid_params".into(),
        "invalid request parameter".into(),
        detail,
    )
}
fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Refusal> {
    serde_json::from_value(value).map_err(|_| invalid("params"))
}
fn encode(value: impl Serialize) -> Result<Value, Refusal> {
    serde_json::to_value(value).map_err(|_| internal_error("answer encoding"))
}
fn outcome(result: Result<Value, Refusal>) -> HandlerOutcome {
    match result {
        Ok(value) => match serde_json::to_vec(&value) {
            Ok(bytes) => HandlerOutcome::Response(bytes),
            Err(_) => outcome(Err(internal_error("answer encoding"))),
        },
        Err(refusal) => HandlerOutcome::ErrorWithDetail {
            code: refusal.code,
            message: refusal.message,
            detail: serde_json::to_value(refusal.detail).unwrap_or(Value::Null),
        },
    }
}

#[async_trait]
impl ModuleHandler for Handler {
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let result = async {
            let principal = self
                .0
                .principals
                .lock()
                .unwrap()
                .get(&ctx.route_handle())
                .cloned()
                .ok_or_else(|| invalid("principal"))?;
            match ctx.request_payload().map_err(|_| invalid("payload"))? {
                Some((head, payload)) => {
                    let request: Request = decode(head)?;
                    self.dispatch(&principal, &request.method, request.params, Some(payload))
                        .await
                }
                None => {
                    let request: Request =
                        serde_json::from_slice(&body).map_err(|_| invalid("request"))?;
                    self.dispatch(&principal, &request.method, request.params, None)
                        .await
                }
            }
        }
        .await;
        outcome(result)
    }

    async fn on_bind(&self, req: &RouteBindRequest) -> BindDecision {
        if !self.0.ready.load(Ordering::Acquire) {
            return BindDecision::reject("not_ready", "startup recovery has not completed");
        }
        let principal = match &req.principal {
            Some(Principal::Reserved { module_id }) => format!("reserved:{module_id}"),
            Some(Principal::Direct) => "direct".into(),
            Some(Principal::Unverified) => "unverified".into(),
            None => return BindDecision::reject("not_admitted", "caller principal is absent"),
        };
        self.0
            .principals
            .lock()
            .unwrap()
            .insert(req.handle, principal);
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.0.principals.lock().unwrap().remove(handle);
    }

    async fn health(&self) -> HealthReport {
        HealthReport {
            status: if self.0.ready.load(Ordering::Acquire) {
                HealthStatus::Ok
            } else {
                HealthStatus::Degraded
            },
            detail: Some(
                if self.0.ready.load(Ordering::Acquire) {
                    "startup recovery complete"
                } else {
                    "startup recovery pending"
                }
                .into(),
            ),
            ..HealthReport::ok()
        }
    }
}
