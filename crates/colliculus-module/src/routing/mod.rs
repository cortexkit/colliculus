//! Admission state and report delivery for one tool call's scoped route.

mod service;
mod transport;

use crate::peers::{PeerTransport, RoutingClient};
use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    routing::{AdmissionWork, ObserveDelivery, RoutingService, ScopedRouting},
};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest, AccountMode},
    engine_measurements::{EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
    select_media::{SelectMediaAnswer, SelectMediaRequest},
};
use service::Command;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use subc_client_rs::{consumer::SubcConsumer, RouteHandle};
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
    held_groups: Option<Arc<Vec<String>>>,
}

impl ScopedRoutingHandle {
    /// Use a handle already opened under the caller's scope. `work` is weak
    /// because the job registry itself holds the routing coordinator.
    pub fn new(
        consumer: Arc<SubcConsumer>,
        route: RouteHandle,
        clock: Arc<dyn Clock>,
        work: Weak<dyn AdmissionWork>,
        renewal_retry_ms: u64,
        held_groups: Option<Vec<String>>,
    ) -> Self {
        Self::with_transport(
            Arc::new(transport::BoundRoute { consumer, route }),
            clock,
            Some(work),
            renewal_retry_ms,
            held_groups,
        )
    }

    pub(crate) fn with_transport(
        transport: Arc<dyn PeerTransport>,
        clock: Arc<dyn Clock>,
        work: Option<Weak<dyn AdmissionWork>>,
        renewal_retry_ms: u64,
        held_groups: Option<Vec<String>>,
    ) -> Self {
        let (commands, inbox) = mpsc::unbounded_channel();
        let (finished, closed) = watch::channel(false);
        let held_groups = held_groups.map(Arc::new);
        tokio::spawn(service::run(
            inbox,
            finished,
            service::Settings {
                client: RoutingClient::new(transport.clone()),
                transport,
                clock,
                work,
                renewal_retry_ms: renewal_retry_ms.max(1),
                observe_success: supports_success(&held_groups),
            },
        ));
        Self {
            commands,
            closed,
            held_groups,
        }
    }

    /// Select on the same scoped route that will admit the tool jobs.
    pub async fn select(&self, request: SelectMediaRequest) -> Result<SelectMediaAnswer, Refusal> {
        self.request(|reply| Command::Select(Box::new(request), reply))
            .await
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
        supports_success(&self.held_groups)
    }

    async fn capability_groups(&self) -> Option<Vec<String>> {
        self.held_groups.as_deref().cloned()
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

impl ScopedRouting for ScopedRoutingHandle {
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

fn supports_success(groups: &Option<Arc<Vec<String>>>) -> bool {
    groups.as_ref().is_some_and(|groups| {
        groups
            .iter()
            .any(|group| group == cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS)
    })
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
