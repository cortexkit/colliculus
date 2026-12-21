use crate::peers::{PeerError, PeerTransport};
use crate::service::media_tools::scope::ScopeDescription;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_client_rs::{
    consumer::{CallOptions, CloseRouteOptions, SubcConsumer},
    CatalogEntry, ModuleHandle, RouteHandle,
};
use subc_protocol::{scope::ScopeSelector, BindIdentity, RouteTarget};

#[async_trait]
pub(in crate::service) trait Peers: Send + Sync {
    async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError>;
    async fn open(
        &self,
        module: &str,
        scope: ScopeSelector,
        time: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError>;
    async fn describe(&self, _scope: &ScopeSelector) -> Result<ScopeDescription, PeerError> {
        Err(PeerError::Unavailable)
    }
    async fn open_sync(&self, _time: Duration) -> Result<Arc<dyn PeerTransport>, PeerError> {
        Err(PeerError::Unavailable)
    }
}

pub(in crate::service) struct DaemonPeers(pub Arc<SubcConsumer>, pub ModuleHandle);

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
        self.open_route(module, Some(scope), time).await
    }

    async fn describe(&self, scope: &ScopeSelector) -> Result<ScopeDescription, PeerError> {
        let reply = self
            .1
            .scope_describe(scope.owner.clone(), scope.scope_ref.clone())
            .await
            .map_err(|_| PeerError::Unavailable)?;
        let (agent, project) = reply
            .scope
            .map(|scope| (scope.attributes.agent_id, scope.project_id))
            .unwrap_or_default();
        Ok(ScopeDescription {
            status: reply.status,
            owner_synced: reply.owner_synced,
            epoch: reply.scope_epoch,
            agent,
            project,
        })
    }

    async fn open_sync(&self, time: Duration) -> Result<Arc<dyn PeerTransport>, PeerError> {
        self.open_route("prefrontal", None, time).await
    }
}

impl DaemonPeers {
    async fn open_route(
        &self,
        module: &str,
        scope: Option<ScopeSelector>,
        time: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError> {
        let consumer = self.0.clone();
        let module_id = module.to_owned();
        // Keep ownership of any handle that arrives as the caller times out.
        // A dropped JoinHandle drops the successful result when the open ends.
        tokio::spawn(async move {
            // The daemon already verified the module's identity at registration.
            // A stored selector chooses the scope, not the caller's principal.
            let target = RouteTarget::ManagementSurface { module_id };
            let identity = BindIdentity::new("colliculus-media", uuid::Uuid::new_v4().to_string());
            let options = CallOptions {
                timeout: time,
                route_retry_deadline: time,
                ..Default::default()
            };
            let handle = match scope {
                Some(scope) => {
                    consumer
                        .open_route_scoped(target, identity, scope, options)
                        .await
                }
                None => consumer.open_route(target, identity, options).await,
            }
            .map_err(|error| match error.route_open_refusal() {
                Some(body) => PeerError::Refused(json!({"code": body.code})),
                None => PeerError::from_call_error(&error),
            })?;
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
                // The caller shares one deadline across all of its preflight calls.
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
