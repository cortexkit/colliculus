use std::{future::Future, sync::Arc, time::Duration};

use serde::{de::DeserializeOwned, Serialize};
use subc_protocol::scope::ScopeStatus;
use tokio::time::{sleep, timeout_at, Instant};

use super::{
    admission::{peer_call, MediaTools, PEER_BOUND},
    codes::Code,
    store::Task,
};
use crate::peers::{PeerError, PeerTransport};

const SCOPE_RETRY_MAX: usize = 3;
const SCOPE_RETRY_INTERVAL: Duration = Duration::from_millis(100);

pub(in crate::service) struct ScopeDescription {
    pub status: ScopeStatus,
    pub owner_synced: bool,
    pub epoch: Option<u64>,
    pub agent: Option<String>,
    pub project: Option<String>,
}

#[derive(Debug)]
pub(super) enum ScopeError {
    Gone,
    Unavailable,
    Artifact,
    /// The result that was to be handed on can't be read.
    Unreadable,
    Peer(PeerError),
    Store(Code),
}

impl From<PeerError> for ScopeError {
    fn from(error: PeerError) -> Self {
        Self::Peer(error)
    }
}

pub(super) fn refusal(error: &PeerError) -> Option<&str> {
    match error {
        PeerError::Refused(body) => body["code"].as_str(),
        _ => None,
    }
}

impl MediaTools {
    pub(super) async fn reopen(
        &self,
        task: &mut Task,
        module: &str,
    ) -> Result<Arc<dyn PeerTransport>, ScopeError> {
        self.scoped(task, module, |route, _| async { Ok(route) })
            .await
    }

    pub(super) async fn scoped<T, F, Fut>(
        &self,
        task: &mut Task,
        module: &str,
        call: F,
    ) -> Result<T, ScopeError>
    where
        F: Fn(Arc<dyn PeerTransport>, Instant) -> Fut,
        Fut: Future<Output = Result<T, PeerError>>,
    {
        self.scoped_over(&mut None, task, module, call).await
    }

    /// `scoped` for calls that belong together. They go over the route in `held`,
    /// which is opened when there is none and stays there for the next call. It is
    /// opened again only if the scope has changed or the route is gone.
    pub(super) async fn scoped_over<T, F, Fut>(
        &self,
        held: &mut Option<Arc<dyn PeerTransport>>,
        task: &mut Task,
        module: &str,
        call: F,
    ) -> Result<T, ScopeError>
    where
        F: Fn(Arc<dyn PeerTransport>, Instant) -> Fut,
        Fut: Future<Output = Result<T, PeerError>>,
    {
        for attempt in 0..=SCOPE_RETRY_MAX {
            let deadline = Instant::now() + PEER_BOUND;
            let route = match held.take() {
                Some(route) => Ok(route),
                None => self.open_peer(module, task.scope(), deadline).await,
            };
            let (error, opening) = match route {
                Ok(route) => match call(route.clone(), deadline).await {
                    Ok(value) => {
                        *held = Some(route);
                        return Ok(value);
                    }
                    Err(error) => (error, false),
                },
                Err(error) => (error, true),
            };
            match refusal(&error) {
                Some("scope_not_live" | "artifact_scope_agent_not_head") => {
                    return Err(ScopeError::Gone)
                }
                Some("artifact_scope_unresolved") => return Err(ScopeError::Artifact),
                Some("scope_ended" | "artifact_head_scope_required") => {
                    self.refresh_scope(task).await?
                }
                Some("scope_not_synced" | "scope_changed") => {}
                // The daemon found the route closed and passed nothing on, so
                // the same call can go over a new one.
                Some("unknown_channel" | "stale_route_epoch" | "module_reloading") if !opening => {}
                _ if opening => return Err(ScopeError::Unavailable),
                _ => return Err(ScopeError::Peer(error)),
            }
            if attempt != SCOPE_RETRY_MAX {
                sleep(SCOPE_RETRY_INTERVAL).await;
            }
        }
        Err(ScopeError::Unavailable)
    }

    async fn refresh_scope(&self, task: &mut Task) -> Result<(), ScopeError> {
        let reply = timeout_at(
            Instant::now() + PEER_BOUND,
            self.peers.describe(task.scope()),
        )
        .await;
        let Ok(Ok(reply)) = reply else {
            // A lost description says nothing about whether the owner still exists.
            return Ok(());
        };
        if !reply.owner_synced {
            return Ok(());
        }
        match reply.status {
            ScopeStatus::Live if reply.agent.as_deref() == Some(task.owner.agent.as_str()) => {
                if let Some(epoch) = reply
                    .epoch
                    .filter(|epoch| Some(*epoch) != task.scope().scope_epoch)
                {
                    task.owner.scope.scope_epoch = Some(epoch);
                    if !self.tasks.save(task).map_err(ScopeError::Store)? {
                        return Err(ScopeError::Store(Code::TaskUnavailable));
                    }
                }
                Ok(())
            }
            ScopeStatus::Live | ScopeStatus::Ended | ScopeStatus::NotLive => Err(ScopeError::Gone),
        }
    }

    pub(super) async fn awaited_call<T>(
        &self,
        task: &mut Task,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, ScopeError>
    where
        T: DeserializeOwned,
    {
        self.awaited_call_before(task, method, params, u64::MAX)
            .await
    }

    pub(super) async fn awaited_call_before<T>(
        &self,
        task: &mut Task,
        method: &str,
        params: impl Serialize,
        not_after_ms: u64,
    ) -> Result<T, ScopeError>
    where
        T: DeserializeOwned,
    {
        let params =
            serde_json::to_value(params).map_err(|_| ScopeError::Peer(PeerError::InvalidReply))?;
        let result = self
            .scoped(task, "prefrontal", |peer, deadline| {
                let params = params.clone();
                async move {
                    self.sync(&*peer, deadline).await?;
                    if self.clock.now_ms() >= not_after_ms {
                        return Err(PeerError::Unavailable);
                    }
                    peer_call(&*peer, method, params, deadline).await
                }
            })
            .await;
        if matches!(&result, Err(ScopeError::Peer(error)) if refusal(error) == Some("sync_required"))
        {
            // Prefrontal can restart without changing this process's instance id.
            *self.synced.lock().await = false;
        }
        result
    }
}
