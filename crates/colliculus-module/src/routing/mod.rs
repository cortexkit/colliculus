//! Admission state and report delivery for one tool call's scoped route.

mod service;

use crate::peers::{PeerTransport, RoutingClient};
use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    routing::other_key::{KeepGrant, Replacement},
    routing::{AdmissionWork, ObserveDelivery, RoutingService, ScopedRouting},
};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest, AccountMode},
    engine_measurements::{EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use service::Command;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};

const ADMISSION_BOUND: Duration = Duration::from_secs(10);
pub const ROUTE_UNAVAILABLE: &str = "route_unavailable";

/// A tool call's routing coordinator. Clones share only this call's state.
/// The transport never reopens a route or publishes on the module-wide bus.
#[derive(Clone)]
pub struct ScopedRoutingHandle {
    commands: mpsc::UnboundedSender<Command>,
    closed: watch::Receiver<bool>,
    groups: Groups,
}

/// Which reports routing takes for this call.
#[derive(Clone)]
enum Groups {
    /// As it was found out when the route was opened.
    Held(Option<Arc<Vec<String>>>),
    /// Nobody has asked yet. The first report asks.
    Ask(RoutingClient),
}

impl ScopedRoutingHandle {
    /// Use a route already opened under the caller's scope. `work` is weak
    /// because the job registry itself holds the routing coordinator.
    pub(crate) fn new(
        transport: Arc<dyn PeerTransport>,
        clock: Arc<dyn Clock>,
        work: Option<Weak<dyn AdmissionWork>>,
        renewal_retry_ms: u64,
        held_groups: Option<Vec<String>>,
    ) -> Self {
        let groups = Groups::Held(held_groups.map(Arc::new));
        let settings = service::Settings {
            client: RoutingClient::new(transport),
            clock,
            work,
            renewal_retry_ms: renewal_retry_ms.max(1),
            groups,
        };
        Self::start(settings, None)
    }

    /// For a job that its provider accepted from an earlier process, under this
    /// admission. Routing gets the reports about the job, but the admission is never
    /// renewed: asking the provider needs none.
    pub(crate) fn for_accepted_job(
        transport: Arc<dyn PeerTransport>,
        clock: Arc<dyn Clock>,
        job_id: &str,
        model: &str,
        admission: AccountForAnswer,
    ) -> Self {
        let client = RoutingClient::new(transport);
        let settings = service::Settings {
            groups: Groups::Ask(client.clone()),
            client,
            clock,
            work: None,
            renewal_retry_ms: 1,
        };
        let request = AccountForRequest::new(
            &admission.account.provider,
            model,
            job_id,
            &admission.admission.id,
        );
        Self::start(settings, Some((request, admission)))
    }

    fn start(
        settings: service::Settings,
        accepted: Option<(AccountForRequest, AccountForAnswer)>,
    ) -> Self {
        let (commands, inbox) = mpsc::unbounded_channel();
        let (finished, closed) = watch::channel(false);
        let groups = settings.groups.clone();
        tokio::spawn(service::run(inbox, finished, settings, accepted));
        Self {
            commands,
            closed,
            groups,
        }
    }

    /// After submissions end and the lane and speed-sample leases are returned,
    /// drain remaining reports for this call. Unknown grants cannot delay this.
    /// Never close the SDK handle: another call under the same scope may use it.
    pub async fn close(&self) {
        let _ = self.commands.send(Command::Close);
        let _ = self.closed.clone().wait_for(|closed| *closed).await;
    }

    fn enqueue<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<oneshot::Receiver<T>, Refusal> {
        let (reply, result) = oneshot::channel();
        self.commands
            .send(command(reply))
            .map_err(|_| unavailable())?;
        Ok(result)
    }

    async fn request<T>(
        &self,
        command: impl FnOnce(service::Reply<T>) -> Command,
    ) -> Result<T, Refusal> {
        self.enqueue(command)?.await.map_err(|_| unavailable())?
    }
}

#[async_trait]
impl RoutingService for ScopedRoutingHandle {
    fn supports_account_observe_success(&self) -> bool {
        self.groups.support_success()
    }

    async fn capability_groups(&self) -> Option<Vec<String>> {
        self.groups.list().await
    }

    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.enqueue_account_for(request)?
            .await
            .map_err(|_| unavailable())?
    }

    async fn live_admission(&self, job_id: &str) -> Result<AccountForAnswer, Refusal> {
        self.request(|reply| Command::Live(job_id.into(), reply))
            .await
    }

    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<ObserveDelivery, Refusal> {
        if request.kind == ObserveKind::RunFinished {
            // The lane alone hands off RunFinished after the terminal commit.
            return Err(invalid_request());
        }
        self.request(|reply| Command::Observe(Box::new(request), reply))
            .await
    }

    async fn mark_served(&self, admission_id: &str) -> Result<(), Refusal> {
        self.request(|reply| Command::Served(admission_id.into(), reply))
            .await
    }

    async fn engine_report(
        &self,
        request: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.request(|reply| Command::Speed(Box::new(request), reply))
            .await
    }
}

#[async_trait]
impl ScopedRouting for ScopedRoutingHandle {
    async fn replace_scoped_key(
        &self,
        replacement: Replacement,
        keep: KeepGrant,
    ) -> Option<AccountForAnswer> {
        self.request(|reply| Command::OtherKey(replacement, keep, reply))
            .await
            .ok()
    }

    fn enqueue_account_for(
        &self,
        mut request: AccountForRequest,
    ) -> Result<oneshot::Receiver<Result<AccountForAnswer, Refusal>>, Refusal> {
        if request.mode() != AccountMode::Admit {
            return Err(route_refusal(invalid_request()));
        }
        request.hold_wait_max_s = Some(0);
        let deadline = Instant::now() + ADMISSION_BOUND;
        self.enqueue(|reply| Command::Admit(Box::new(request), deadline, reply))
    }

    fn enqueue_release(
        &self,
        request: AccountObserveRequest,
    ) -> Result<oneshot::Receiver<()>, Refusal> {
        if request.kind != ObserveKind::RunFinished || request.admission_id.is_none() {
            return Err(invalid_request());
        }
        self.enqueue(|reply| Command::Release(Box::new(request), reply))
    }
}

impl Groups {
    async fn list(&self) -> Option<Vec<String>> {
        match self {
            Self::Held(groups) => groups.as_deref().cloned(),
            Self::Ask(client) => client.capability_groups().await,
        }
    }

    fn support_success(&self) -> bool {
        match self {
            Self::Held(groups) => groups.as_ref().is_some_and(|groups| {
                groups.iter().any(|group| {
                    group == cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS
                })
            }),
            Self::Ask(client) => client.supports_account_observe_success(),
        }
    }
}

fn route_refusal(mut refusal: Refusal) -> Refusal {
    if refusal.code != ROUTE_UNAVAILABLE {
        refusal
            .detail
            .members
            .entry("routing_code".into())
            .or_insert_with(|| refusal.code.into());
        refusal.code = ROUTE_UNAVAILABLE.into();
    }
    refusal
}

fn unavailable() -> Refusal {
    Refusal::new(
        ROUTE_UNAVAILABLE.into(),
        "scoped routing did not answer".into(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}

fn lapsed() -> Refusal {
    Refusal::new(
        "admission_lapsed".into(),
        "scoped routing admission expired".into(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}

fn invalid_request() -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "invalid scoped routing operation".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

#[cfg(test)]
mod tests;
