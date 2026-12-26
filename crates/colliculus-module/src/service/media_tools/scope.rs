use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use subc_protocol::{
    error_codes,
    scope::{ScopeSelector, ScopeStatus},
};
use tokio::time::{sleep, timeout_at, Instant};

use super::{
    admission::{peer_call, MediaTools, PEER_BOUND},
    codes::Code,
    store::Task,
};
use crate::{
    peers::{PeerError, PeerTransport},
    service::image_tool::Peers,
};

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
    /// No route could be opened now, for example because the peer isn't running.
    Unavailable,
    /// The route was refused for a reason that no later try will change.
    Refused,
    Artifact,
    /// The result that was to be handed on can't be read.
    Unreadable,
    /// The store can't give or take a file now, for example because it is in use.
    Busy,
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

/// In how many milliseconds a call that a peer didn't carry out is worth another
/// try, and `None` if it isn't. `unnamed` stands in where the peer names no time,
/// or gave no answer at all.
pub(super) fn peer_retry(error: &PeerError, now_ms: u64, unnamed: u64) -> Option<u64> {
    let body = match error {
        PeerError::Unavailable => return Some(unnamed),
        PeerError::InvalidReply => return None,
        PeerError::Refused(body) => body,
    };
    let detail = &body["detail"];
    match retry_class(body["code"].as_str()?, detail) {
        RetryClass::RetryAt(at) => Some(at.checked_sub(now_ms).filter(|ms| *ms > 0)),
        RetryClass::Transient => {
            let seconds = detail["retry_after_s"].as_u64();
            let named = detail["retry_after_ms"].as_u64();
            Some(named.or(seconds.map(|seconds| seconds.saturating_mul(1_000))))
        }
        _ => None,
    }
    .map(|named| named.unwrap_or(unnamed))
}

/// The way to routing for the reports about one job. A job can take hours, and its
/// computer can sleep or this program restart meanwhile. So the route is opened when a
/// report needs it and there is none that works.
pub(super) struct ReportRoute {
    peers: Arc<dyn Peers>,
    agent: String,
    scope: Mutex<ScopeSelector>,
    route: Mutex<Option<Arc<dyn PeerTransport>>>,
}

impl ReportRoute {
    pub(super) fn new(
        peers: Arc<dyn Peers>,
        task: &Task,
        route: Option<Arc<dyn PeerTransport>>,
    ) -> Self {
        Self {
            peers,
            agent: task.owner.agent.clone(),
            scope: Mutex::new(task.scope().clone()),
            route: Mutex::new(route),
        }
    }

    async fn open(&self) -> Result<Arc<dyn PeerTransport>, PeerError> {
        let scope = self.scope.lock().unwrap().clone();
        match self.peers.open("striatum", scope.clone(), PEER_BOUND).await {
            Err(error) if refusal(&error) == Some("scope_ended") => {
                // The same chat may have gone on under a new number.
                let now = self.peers.describe(&scope).await?;
                let live =
                    now.status == ScopeStatus::Live && now.agent.as_ref() == Some(&self.agent);
                let Some(epoch) = now
                    .epoch
                    .filter(|epoch| live && Some(*epoch) != scope.scope_epoch)
                else {
                    return Err(error);
                };
                let mut renewed = scope;
                renewed.scope_epoch = Some(epoch);
                *self.scope.lock().unwrap() = renewed.clone();
                self.peers.open("striatum", renewed, PEER_BOUND).await
            }
            opened => opened,
        }
    }
}

#[async_trait]
impl PeerTransport for ReportRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let held = self.route.lock().unwrap().clone();
        if let Some(route) = held {
            let result = route.call(method, params.clone()).await;
            // The daemon passed nothing on, so the same call can go over a new route.
            let unsent = matches!(
                result.as_ref().err().and_then(refusal),
                Some("unknown_channel" | "stale_route_epoch" | "scope_ended")
            );
            if unsent || matches!(result, Err(PeerError::Unavailable)) {
                *self.route.lock().unwrap() = None;
            }
            if !unsent {
                return result;
            }
        }
        let route = self.open().await?;
        *self.route.lock().unwrap() = Some(route.clone());
        route.call(method, params).await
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
                Some(code)
                    if opening
                        && !error_codes::is_retryable_route_open(code)
                        && !matches!(
                            code,
                            error_codes::UNKNOWN_MODULE | error_codes::MODULE_REMOVED
                        ) =>
                {
                    return Err(ScopeError::Refused)
                }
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
