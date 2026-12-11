use super::{consent, Cancel, Code, ImageError, Subject};
use crate::peers::{PeerError, PeerTransport};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{future::Future, sync::Arc, time::Duration};
use subc_client_rs::{
    consumer::{CallOptions, CloseRouteOptions, SubcConsumer},
    CatalogEntry, RouteHandle,
};
use subc_protocol::{scope::ScopeSelector, BindIdentity, RouteTarget};
use tokio::time::{sleep_until, Instant};

const PREFLIGHT: Duration = Duration::from_secs(10);
pub(super) const STEP: Duration = Duration::from_secs(5);
const ATTRIBUTION: &str = "scope-on-behalf-of/v1";
const WORKER_RUNS: &str = "worker-runs/v1";
pub(super) const CARD_PRESENCE: &str = "card-presence/v1";
pub(super) const CARD_NO_ANSWER: &str = "card-no-answer/v1";
const CARD_REQUESTER: &str = "card-requester-colliculus/v1";

// Set only after the serving Prefrontal advertises module-made artifacts.
pub(super) const ARTIFACT_CAPABILITY: Option<&str> = None;

#[async_trait]
pub(super) trait Peers: Send + Sync {
    async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError>;
    async fn open(
        &self,
        module: &str,
        scope: ScopeSelector,
        time: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError>;
}

pub(super) struct DaemonPeers(pub Arc<SubcConsumer>);

#[async_trait]
impl Peers for DaemonPeers {
    async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError> {
        self.0
            .catalog_list()
            .await
            .map(|catalog| catalog.modules)
            .map_err(|error| PeerError::from_call_error(&error))
    }

    async fn open(
        &self,
        module: &str,
        scope: ScopeSelector,
        time: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError> {
        let consumer = self.0.clone();
        let module_id = module.to_owned();
        // Keep ownership of any handle that arrives as the caller times out.
        // A dropped JoinHandle drops the successful result when the open ends.
        tokio::spawn(async move {
            let handle = consumer
                .open_route_scoped(
                    RouteTarget::ManagementSurface { module_id },
                    BindIdentity::new("colliculus-image", uuid::Uuid::new_v4().to_string()),
                    scope,
                    CallOptions {
                        timeout: time,
                        route_retry_deadline: time,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|error| PeerError::from_call_error(&error))?;
            let route: Arc<dyn PeerTransport> = Arc::new(DaemonRoute { consumer, handle });
            Ok(route)
        })
        .await
        .map_err(|_| PeerError::Unavailable)?
    }
}

struct DaemonRoute {
    consumer: Arc<SubcConsumer>,
    handle: RouteHandle,
}

impl Drop for DaemonRoute {
    fn drop(&mut self) {
        let (consumer, handle) = (self.consumer.clone(), self.handle);
        tokio::spawn(async move {
            let _ = consumer
                .close_handle(&handle, CloseRouteOptions::default())
                .await;
        });
    }
}

#[async_trait]
impl PeerTransport for DaemonRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params}))
            .map_err(|_| PeerError::InvalidReply)?;
        let (_, reply) = self.consumer.request_cancellable_with_reply(
            &self.handle,
            body,
            false,
            CallOptions {
                // The application bounds reads; the coordinator can still receive a
                // late admission grant and release it before closing this route.
                timeout: Duration::from_secs(u64::from(u32::MAX)),
                ..Default::default()
            },
        );
        reply
            .await
            .map(|reply| reply.into_body())
            .map_err(|error| PeerError::from_call_error(&error))
    }
}

fn live<'a>(modules: &'a [CatalogEntry], module: &str) -> Option<&'a CatalogEntry> {
    modules
        .iter()
        .find(|entry| entry.module_id == module && entry.is_running() && entry.nonce_verified)
}

fn declares(entry: &CatalogEntry, capability: &str) -> bool {
    entry
        .capabilities
        .as_ref()
        .is_some_and(|caps| caps.provides.iter().any(|name| name == capability))
}

pub(super) struct Preflight {
    pub artifacts: Option<Arc<dyn PeerTransport>>,
    pub routing: Arc<dyn PeerTransport>,
    pub card: Option<consent::Card>,
}

impl Preflight {
    pub(super) async fn run(
        peers: &dyn Peers,
        artifact_capability: Option<&str>,
        subject: &Subject,
        args: &super::Arguments,
        ask: bool,
        cancelled: &Cancel,
    ) -> Result<Self, ImageError> {
        let deadline = Instant::now() + PREFLIGHT;
        let modules = step(
            deadline,
            cancelled,
            Code::RouteUnavailable,
            Code::RouteUnavailable,
            peers.catalog(),
        )
        .await?;
        if !artifact_capability.is_some_and(|capability| {
            live(&modules, "prefrontal").is_some_and(|entry| declares(entry, capability))
        }) {
            return Err(Code::ArtifactUnavailable.into());
        }
        if !live(&modules, "striatum").is_some_and(|entry| {
            declares(entry, ATTRIBUTION) && (!subject.worker || declares(entry, WORKER_RUNS))
        }) {
            return Err(Code::RouteUnavailable.into());
        }
        let open = |module, failure, timeout| async move {
            let time = (deadline - Instant::now()).min(STEP);
            step(
                deadline,
                cancelled,
                failure,
                timeout,
                peers.open(module, subject.scope.clone(), time),
            )
            .await
        };
        let artifacts = if subject.worker {
            None
        } else {
            Some(
                open(
                    "prefrontal",
                    Code::ArtifactUnavailable,
                    Code::RouteUnavailable,
                )
                .await?,
            )
        };
        let routing = open("striatum", Code::RouteUnavailable, Code::RouteUnavailable).await?;
        let card = if ask {
            let cingulate = live(&modules, "cingulate")
                .filter(|entry| declares(entry, CARD_REQUESTER))
                .ok_or(Code::ApprovalUnavailable)?;
            let peer = open(
                "cingulate",
                Code::ApprovalUnavailable,
                Code::ApprovalUnavailable,
            )
            .await?;
            Some(
                consent::Card::file(
                    peer,
                    deadline,
                    cancelled,
                    subject,
                    args,
                    declares(cingulate, CARD_PRESENCE),
                    declares(cingulate, CARD_NO_ANSWER),
                )
                .await?,
            )
        } else {
            None
        };
        Ok(Self {
            artifacts,
            routing,
            card,
        })
    }
}

pub(super) async fn step<T>(
    deadline: Instant,
    cancelled: &Cancel,
    failure: Code,
    timeout: Code,
    future: impl Future<Output = Result<T, PeerError>>,
) -> Result<T, ImageError> {
    tokio::select! {
        biased;
        _ = cancelled.wait() => Err(Code::TimedOut.into()),
        _ = sleep_until(deadline.min(Instant::now() + STEP)) => Err(timeout.into()),
        result = future => result.map_err(|_| failure.into()),
    }
}
