use crate::peers::{PeerError, PeerTransport};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_client_rs::{
    consumer::{CallOptions, CloseRouteOptions, SubcConsumer},
    CatalogEntry, RouteHandle,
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
}

pub(in crate::service) struct DaemonPeers(pub Arc<SubcConsumer>);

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
                    BindIdentity::new("colliculus-media", uuid::Uuid::new_v4().to_string()),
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
