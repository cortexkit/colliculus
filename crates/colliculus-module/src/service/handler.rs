use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
};

use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    context::ContextService,
    jobs::JobService,
    objects::{ObjectService, UploadAppendHead},
    usage::UsageService,
};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    usage::UsageDevice,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{
    BindDecision, HandlerOutcome, HealthReport, HealthStatus, ModuleHandler, RequestCtx,
    RouteBindRequest, RouteHandle,
};
use subc_protocol::{
    scope::{FederatedPeerClass, ScopeKind, ScopeStamp},
    ErrorBody, Principal, RouteTarget,
};

use super::routing_transport::{CapabilityDirectory, HEAD_CAPABILITY, ROUTE_OPEN_BUDGET};
use super::{
    image_tool, internal_error,
    media_tools::{
        self,
        admission::{MediaTools, Subject},
        codes::Code as ToolCode,
    },
};
use crate::describe::EngineCatalog;
use crate::peers::RoutingPeer;

/// The background describe retries a transient refusal with a delay that
/// doubles from the first value up to the second. A local peer that is still
/// starting answers within seconds, so the retries start short instead of
/// using the refusal's own `retry_after_ms` (5 s for an unreachable peer).
const ROUTING_RETRY_MIN_MS: u64 = 250;
const ROUTING_RETRY_MAX_MS: u64 = 5_000;
/// A permanent describe refusal is asked again on the same one-minute cadence
/// as the routing capability refresh.
const ROUTING_REFUSED_RETRY_MS: u64 = 60_000;
const BUS_DEGRADED_AFTER_MS: u64 = 60_000;

pub struct Services {
    pub calls: Option<Arc<crate::realtime::Calls>>,
    pub streams: Option<Arc<crate::realtime::Streams>>,
    pub objects: Arc<dyn ObjectService>,
    pub jobs: Arc<dyn JobService>,
    pub usage: Arc<dyn UsageService>,
    pub context: Arc<dyn ContextService>,
    pub routing: Arc<dyn RoutingPeer>,
    pub clock: Arc<dyn Clock>,
}

struct State {
    services: Services,
    image_tools_enabled: bool,
    media_tools: OnceLock<Arc<MediaTools>>,
    ready: AtomicBool,
    recovery_started: AtomicBool,
    /// Learned from routing's describe after startup, in the background; unset
    /// until routing has answered one.
    routing_groups: OnceLock<Vec<String>>,
    describe_task: Mutex<Option<tokio::task::AbortHandle>>,
    principals: Mutex<HashMap<RouteHandle, Caller>>,
    orchestrator_catalog: OnceLock<Arc<dyn CapabilityDirectory>>,
    realtime_lane: crate::realtime::Lane,
    token_checks: Arc<dyn crate::realtime::TokenChecks>,
    catalog: EngineCatalog,
    sets: OnceLock<Arc<super::EngineSets>>,
    bus: OnceLock<Arc<crate::peers::bus::BusSession>>,
    changed: tokio::sync::Notify,
    media_changed: tokio::sync::Notify,
    evaluator: crate::eval::Evaluator,
}

#[derive(Clone)]
struct Caller {
    principal: String,
    scope: Option<subc_protocol::scope::ScopeStamp>,
    tool_route: bool,
    /// The daemon recognised this route as opened by the Alfonso desktop app.
    /// Its principal stays `direct`, so this is the only way to tell it apart
    /// from the `ck` command line and other local operator connections.
    desktop_app: bool,
}

/// The context reader entry that admits the Alfonso desktop app's own routes.
pub const DESKTOP_APP_READER: &str = "operator_app:alfonso-desktop";
const DESKTOP_APP: &str = "alfonso-desktop";

fn usage_device(scope: Option<&ScopeStamp>) -> Option<UsageDevice> {
    let scope = scope.filter(|scope| scope.kind == ScopeKind::Federated)?;
    let facts = scope.attributes.federated.as_ref()?;
    // Only the pairing-roster facts belong in usage, not the remote claim or
    // origin principal. Neither can take the place of the opener's principal.
    let class = match facts.peer_class {
        FederatedPeerClass::Computer => "computer",
        FederatedPeerClass::App => "app",
        FederatedPeerClass::Phone => "phone",
        FederatedPeerClass::Sim => "sim",
        _ => "unknown",
    };
    if [&facts.peer_fingerprint, &facts.pairing_id, &facts.peer_name]
        .into_iter()
        .any(|value| value.chars().count() > 256)
    {
        return None;
    }
    Some(UsageDevice::new(
        class.into(),
        facts.peer_fingerprint.clone(),
        facts.pairing_id.clone(),
        facts.peer_name.clone(),
    ))
}

#[derive(Clone)]
pub struct Handler(Arc<State>);

impl Handler {
    #[cfg(test)]
    pub(super) fn bound_attribution(
        &self,
        channel: u16,
        epoch: u32,
    ) -> Option<(String, Option<UsageDevice>)> {
        self.0
            .principals
            .lock()
            .unwrap()
            .iter()
            .find_map(|(handle, caller)| {
                (handle.channel == channel && handle.epoch == epoch).then(|| {
                    (
                        caller.principal.clone(),
                        usage_device(caller.scope.as_ref()),
                    )
                })
            })
    }

    #[cfg(test)]
    pub(super) fn bound_desktop_app(&self, channel: u16, epoch: u32) -> Option<bool> {
        self.0
            .principals
            .lock()
            .unwrap()
            .iter()
            .find_map(|(handle, caller)| {
                (handle.channel == channel && handle.epoch == epoch).then_some(caller.desktop_app)
            })
    }

    pub fn with_bus(self, bus: Arc<crate::peers::bus::BusSession>) -> Self {
        let _ = self.0.bus.set(bus);
        self
    }

    pub(crate) async fn bus_wake(
        &self,
        event: &crate::peers::bus::Event,
    ) -> Result<(), &'static str> {
        use crate::peers::bus::wakes::Wake;
        let wake = Wake::decode(event)?;
        if wake == Wake::Catalog {
            if let Some(sets) = self.0.sets.get() {
                sets.refresh_from_bus().await;
            }
        } else if let Some(calls) = &self.0.services.calls {
            calls.bus_wake(&wake);
        }
        Ok(())
    }

    pub fn new(services: Services) -> Self {
        Self::with_catalog(services, EngineCatalog::default())
    }

    #[cfg(test)]
    pub(super) fn with_image_tools_for_test(services: Services) -> Self {
        let mut handler = Self::new(services);
        Arc::get_mut(&mut handler.0).unwrap().image_tools_enabled = true;
        handler
    }

    #[cfg(test)]
    pub(super) fn without_image_tools_for_test(mut self) -> Self {
        Arc::get_mut(&mut self.0).unwrap().image_tools_enabled = false;
        self
    }

    pub fn with_catalog(services: Services, catalog: EngineCatalog) -> Self {
        let lane = crate::realtime::Lane::new(
            std::num::NonZeroUsize::new(crate::config::Config::default().realtime_concurrency)
                .unwrap(),
            services.clock.clone(),
        );
        Self::with_realtime(
            services,
            catalog,
            lane,
            Arc::new(crate::realtime::UnavailableTokenChecks),
        )
    }

    pub fn with_realtime(
        services: Services,
        catalog: EngineCatalog,
        realtime_lane: crate::realtime::Lane,
        token_checks: Arc<dyn crate::realtime::TokenChecks>,
    ) -> Self {
        Self(Arc::new(State {
            services,
            image_tools_enabled: super::IMAGE_TOOLS_ENABLED,
            media_tools: OnceLock::new(),
            ready: AtomicBool::new(false),
            recovery_started: AtomicBool::new(false),
            routing_groups: OnceLock::new(),
            describe_task: Mutex::default(),
            principals: Mutex::default(),
            orchestrator_catalog: OnceLock::new(),
            realtime_lane,
            token_checks,
            catalog,
            sets: OnceLock::new(),
            bus: OnceLock::new(),
            changed: tokio::sync::Notify::new(),
            media_changed: tokio::sync::Notify::new(),
            evaluator: crate::eval::Evaluator::default(),
        }))
    }

    pub fn with_engine_sets(self, sets: Arc<super::EngineSets>) -> Self {
        assert!(
            self.0.sets.set(sets).is_ok(),
            "engine sets already attached"
        );
        self
    }

    pub(super) fn with_media_tools(self, tools: Arc<MediaTools>) -> Self {
        assert!(self.0.media_tools.set(tools).is_ok());
        self
    }

    fn next_media_timer(&self) -> Result<Option<u64>, Refusal> {
        self.0.media_tools.get().map_or(Ok(None), |tools| {
            tools
                .next_timer()
                .map_err(|code| internal_error(code.message()))
        })
    }

    async fn fire_media_timer(&self, now: u64) -> Result<(), Refusal> {
        if let Some(tools) = self.0.media_tools.get() {
            tools
                .fire_timer(now)
                .await
                .map_err(|code| internal_error(code.message()))?;
        }
        Ok(())
    }

    pub(crate) fn with_orchestrator_catalog(self, catalog: Arc<dyn CapabilityDirectory>) -> Self {
        assert!(self.0.orchestrator_catalog.set(catalog).is_ok());
        self
    }

    async fn admit_voice_reply(
        &self,
        principal: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<(), Refusal> {
        let not_allowed = || {
            Refusal::new(
                "not_allowed".into(),
                "only the verified agent orchestrator may reply to voice hand-offs".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )
        };
        let module = principal
            .strip_prefix("reserved:")
            .ok_or_else(not_allowed)?;
        if scope.is_some_and(|scope| scope.kind == subc_protocol::scope::ScopeKind::Federated) {
            return Err(not_allowed());
        }
        let catalog = self.0.orchestrator_catalog.get().ok_or_else(not_allowed)?;
        // Use a fresh catalog read for admission; a former provider must not keep access.
        match tokio::time::timeout(ROUTE_OPEN_BUDGET, catalog.modules(HEAD_CAPABILITY)).await {
            Ok(Ok(modules)) if matches!(modules.as_slice(), [id] if id == module) => Ok(()),
            _ => Err(not_allowed()),
        }
    }

    pub(super) fn set_module_handle(&self, handle: subc_client_rs::ModuleHandle) {
        if let Some(sets) = self.0.sets.get() {
            sets.set_module_handle(handle);
        }
    }

    pub fn routing_groups(&self) -> Option<&[String]> {
        self.0.routing_groups.get().map(Vec::as_slice)
    }

    #[cfg(feature = "test-fakes")]
    pub async fn set_model_available(&self, model: &str, available: bool) -> Result<(), Refusal> {
        self.0
            .services
            .jobs
            .set_model_available(model, available)
            .await
    }

    pub fn manifest(&self) -> Result<subc_protocol::manifest::ModuleManifest, Refusal> {
        super::manifest::manifest_for(&self.catalog()?, self.0.image_tools_enabled)
    }

    fn catalog(&self) -> Result<EngineCatalog, Refusal> {
        match self.0.sets.get() {
            Some(sets) => Ok(EngineCatalog::from_engines(
                sets.declared()
                    .read()
                    .map_err(|_| internal_error("declared facts unavailable"))?
                    .iter()
                    .map(colliculus_core::jobs::EngineBinding::declaration)
                    .collect(),
            )),
            None => Ok(self.0.catalog.clone()),
        }
    }

    /// Test principals enter the same request decoder and dispatcher as an SDK unary call.
    #[cfg(feature = "test-fakes")]
    pub async fn request_as(&self, principal: &str, body: &[u8]) -> HandlerOutcome {
        self.request_as_scoped(principal, None, body).await
    }

    #[cfg(feature = "test-fakes")]
    pub async fn request_as_scoped(
        &self,
        principal: &str,
        scope: Option<&ScopeStamp>,
        body: &[u8],
    ) -> HandlerOutcome {
        self.test_unary(principal, scope, false, body).await
    }

    /// Exercise a local route marked by the daemon as the Alfonso desktop app.
    #[cfg(feature = "test-fakes")]
    pub async fn request_as_desktop_app(&self, body: &[u8]) -> HandlerOutcome {
        self.test_unary("direct", None, true, body).await
    }

    #[cfg(feature = "test-fakes")]
    async fn test_unary(
        &self,
        principal: &str,
        scope: Option<&ScopeStamp>,
        desktop_app: bool,
        body: &[u8],
    ) -> HandlerOutcome {
        let log = serde_json::from_slice::<Request>(body)
            .map(|request| self.request_log(principal, &request))
            .unwrap_or_else(|_| {
                crate::logging::RequestLog::new("unknown", principal, &Value::Null)
            });
        if !self.0.ready.load(Ordering::Acquire) {
            return outcome(
                &log,
                Err(internal_error("startup recovery has not completed")),
            );
        }
        outcome(&log, self.unary(principal, scope, desktop_app, body).await)
    }

    /// Test framed calls enter the same dispatch_scoped payload path as the SDK handler.
    #[cfg(feature = "test-fakes")]
    pub async fn request_payload_as(
        &self,
        principal: &str,
        method: &str,
        params: Value,
        payload: &[u8],
    ) -> HandlerOutcome {
        self.test_payload(principal, false, method, params, payload)
            .await
    }

    /// Exercise framed payload dispatch on the same local desktop app route.
    #[cfg(feature = "test-fakes")]
    pub async fn request_payload_as_desktop_app(
        &self,
        method: &str,
        params: Value,
        payload: &[u8],
    ) -> HandlerOutcome {
        self.test_payload("direct", true, method, params, payload)
            .await
    }

    #[cfg(feature = "test-fakes")]
    async fn test_payload(
        &self,
        principal: &str,
        desktop_app: bool,
        method: &str,
        params: Value,
        payload: &[u8],
    ) -> HandlerOutcome {
        let log = crate::logging::RequestLog::new(method, principal, &params);
        outcome(
            &log,
            self.dispatch_scoped(principal, None, desktop_app, method, params, Some(payload))
                .await,
        )
    }

    fn request_log(&self, principal: &str, request: &Request) -> crate::logging::RequestLog {
        let mut log = crate::logging::RequestLog::new(&request.method, principal, &request.params);
        if let Ok(catalog) = self.catalog() {
            let engines: Vec<_> = catalog
                .facts
                .engines
                .iter()
                .filter(|engine| engine.model == log.model)
                .collect();
            if let Some(engine) = engines
                .iter()
                .find(|engine| engine.kind.as_str() == log.requested_kind)
                .or_else(|| engines.first())
            {
                log.engine_kind = engine.kind.as_str().to_owned();
                log.provider.clone_from(&engine.provider);
            }
        }
        if request.method == "realtime.token" {
            if let Some(calls) = &self.0.services.calls {
                calls.describe_token_log(&mut log);
            }
        }
        if matches!(
            request.method.as_str(),
            "realtime.call_started" | "realtime.call_ended"
        ) {
            if let Some(calls) = &self.0.services.calls {
                calls.describe_call_log(&mut log, &request.params);
            }
        }
        log
    }

    async fn unary(
        &self,
        principal: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        desktop_app: bool,
        body: &[u8],
    ) -> Result<Value, Refusal> {
        let request: Request = serde_json::from_slice(body).map_err(|_| invalid("request"))?;
        self.dispatch_scoped(
            principal,
            scope,
            desktop_app,
            &request.method,
            request.params,
            None,
        )
        .await
    }

    /// Drain runnable routing work before starting jobs with the resulting live admissions.
    pub async fn settle(&self) -> Result<(), Refusal> {
        self.0.services.routing.settle().await?;
        self.0.services.jobs.settle().await
    }

    /// Supervised startup drives the same durable timers that the harness fires
    /// through its injected clock. A request wakes the loop to discover new work.
    pub(super) async fn drive(&self) -> Result<(), Refusal> {
        if let Some(bus) = self.0.bus.get() {
            tokio::select! {
                result = self.drive_fallbacks() => result,
                _ = bus.run_usage(self.0.services.usage.clone()) => Ok(()),
                _ = bus.run_reader(self) => Ok(()),
            }
        } else {
            self.drive_fallbacks().await
        }
    }

    async fn drive_fallbacks(&self) -> Result<(), Refusal> {
        tokio::select! {
            result = async {
                if let Some(sets) = self.0.sets.get() {
                    tokio::select! {
                        result = sets.run() => result,
                        result = self.drive_jobs() => result,
                    }
                } else {
                    self.drive_jobs().await
                }
            } => result,
            result = self.drive_media_tasks(), if self.0.media_tools.get().is_some() => result,
        }
    }

    async fn drive_media_tasks(&self) -> Result<(), Refusal> {
        loop {
            let changed = self.0.media_changed.notified();
            let Some(due) = self.next_media_timer()? else {
                changed.await;
                continue;
            };
            let now = self.0.services.clock.now_ms();
            if due <= now {
                self.fire_media_timer(now).await?;
                continue;
            }
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep(std::time::Duration::from_millis(due - now)) => {},
            }
        }
    }

    async fn drive_jobs(&self) -> Result<(), Refusal> {
        loop {
            let changed = self.0.changed.notified();
            self.settle().await?;
            let services = &self.0.services;
            let next = [
                services.routing.next_timer_ms().await?.map(|due| (due, 0)),
                services.jobs.next_timer_ms().await?.map(|due| (due, 1)),
                services.objects.next_timer_ms().await?.map(|due| (due, 2)),
            ]
            .into_iter()
            .flatten()
            .min();
            let now = services.clock.now_ms();
            if let Some((_, owner)) = next.filter(|(due, _)| *due <= now) {
                match owner {
                    0 => services.routing.fire_timer(now).await?,
                    1 => services.jobs.fire_timer(now).await?,
                    _ => services.objects.fire_timer(now).await?,
                }
                continue;
            }
            let delay = next.map_or(1_000, |(due, _)| due.saturating_sub(now).min(1_000));
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep(std::time::Duration::from_millis(delay)) => {},
            }
        }
    }

    /// Advance one shared clock in deadline order, settling routing and job work after every timer.
    pub async fn advance_clock(&self, ms: u64, advance_by: impl Fn(u64)) -> Result<(), Refusal> {
        let services = &self.0.services;
        let target = services
            .clock
            .now_ms()
            .checked_add(ms)
            .ok_or_else(|| internal_error("clock overflow"))?;
        self.settle().await?;
        loop {
            let routing = services.routing.next_timer_ms().await?;
            let jobs = services.jobs.next_timer_ms().await?;
            let objects = services.objects.next_timer_ms().await?;
            // Equal deadlines run routing, then jobs, then objects: expire admissions before
            // starting work, and let jobs protect their inputs before object retention runs.
            let timer = [
                routing.map(|t| (t, 0)),
                jobs.map(|t| (t, 1)),
                objects.map(|t| (t, 2)),
                self.next_media_timer()?.map(|t| (t, 3)),
            ]
            .into_iter()
            .flatten()
            .min();
            let Some((due, owner)) = timer.filter(|(due, _)| *due <= target) else {
                break;
            };
            let now = services.clock.now_ms();
            advance_by(due.saturating_sub(now));
            let now = services.clock.now_ms();
            match owner {
                0 => services.routing.fire_timer(now).await?,
                1 => services.jobs.fire_timer(now).await?,
                2 => services.objects.fire_timer(now).await?,
                _ => self.fire_media_timer(now).await?,
            }
            self.settle().await?;
        }
        advance_by(target.saturating_sub(services.clock.now_ms()));
        Ok(())
    }

    /// Every owner is drained, even if another owner's shutdown reports a failure.
    pub async fn shutdown(&self) -> Result<(), Refusal> {
        self.0.ready.store(false, Ordering::Release);
        if let Some(task) = self.0.describe_task.lock().unwrap().take() {
            task.abort();
        }
        let services = &self.0.services;
        self.0.evaluator.shutdown().await;
        if let Some(streams) = &services.streams {
            streams.shutdown().await;
        }
        if let Some(calls) = &services.calls {
            calls.shutdown().await;
        }
        let jobs = services.jobs.shutdown().await;
        let usage = services.usage.shutdown().await;
        let routing = services.routing.shutdown().await;
        let context = services.context.shutdown().await;
        if let Some(bus) = self.0.bus.get() {
            bus.shutdown().await;
        }
        jobs.and(usage).and(routing).and(context)
    }

    pub async fn configure_principals(
        &self,
        owners: std::collections::BTreeMap<String, String>,
        readers: std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<(), Refusal> {
        self.0
            .services
            .context
            .configure_principals(owners, readers)
            .await
    }

    pub async fn configure_pack(
        &self,
        agent: &str,
        purpose: &str,
        pack: Value,
    ) -> Result<(), Refusal> {
        self.0
            .services
            .context
            .configure_pack(agent, purpose, pack)
            .await
    }

    pub async fn seed_usage_entry(&self, bytes: Vec<u8>) -> Result<(), Refusal> {
        self.0.services.usage.seed_usage_entry(bytes).await
    }

    /// Recovery hooks have distinct owners and run before any caller is admitted.
    ///
    /// Routing is often still starting when this module starts, for example
    /// after a daemon restart brings every module up at once. Recovery needs
    /// only this module's own store, so it never waits for routing: routing's
    /// describe is learned in the background, and the hooks below that talk to
    /// routing make bounded attempts whose undelivered reports stay saved for
    /// a later retry.
    pub async fn recover(&self) -> Result<(), Refusal> {
        if self.0.recovery_started.swap(true, Ordering::AcqRel) {
            return Err(internal_error("recovery already started"));
        }
        self.learn_routing_in_background();
        let recovered = self.recover_locally().await;
        if recovered.is_err() {
            if let Some(task) = self.0.describe_task.lock().unwrap().take() {
                task.abort();
            }
        }
        recovered
    }

    async fn recover_locally(&self) -> Result<(), Refusal> {
        let services = &self.0.services;
        // Mark interrupted running jobs failed before usage inserts missing records
        // for attempts whose start was persisted before shutdown.
        services.jobs.startup().await?;
        services.usage.startup().await?;
        // Streams and calls make one bounded finish report per unfinished
        // record before callers are admitted; failed reports retry in the
        // background.
        if let Some(streams) = &services.streams {
            streams.recover().await?;
        }
        if let Some(calls) = &services.calls {
            calls.recover().await?;
        }
        // Routing startup reports finished jobs to release their router admissions.
        // Only then may settle restore renewal and expiry timers for queued jobs.
        services.routing.startup().await?;
        services.routing.settle().await?;
        if let Some(calls) = &services.calls {
            calls.settled();
        }
        services.objects.startup().await?;
        if let Some(tools) = self.0.media_tools.get() {
            tools
                .recover()
                .await
                .map_err(|code| internal_error(code.message()))?;
        }
        self.0.ready.store(true, Ordering::Release);
        tracing::info!(
            routing_described = self.routing_groups().is_some(),
            "startup recovery complete"
        );
        Ok(())
    }

    /// Asks routing for its describe until it answers, then keeps its groups
    /// for this handler and, through the routing peer, for the attempt runner.
    /// The task holds only a weak reference, so it ends with the handler.
    fn learn_routing_in_background(&self) {
        let state = Arc::downgrade(&self.0);
        let task = tokio::spawn(async move {
            let started = std::time::Instant::now();
            let mut delay_ms = ROUTING_RETRY_MIN_MS;
            let mut attempts = 0u32;
            loop {
                let Some(state) = state.upgrade() else {
                    return;
                };
                attempts += 1;
                let wait_ms = match state.services.routing.role_describe().await {
                    Ok(describe) => {
                        let _ = state.routing_groups.set(describe.capabilities);
                        tracing::info!(
                            attempts,
                            waited_ms = started.elapsed().as_millis() as u64,
                            "routing describe learned"
                        );
                        return;
                    }
                    Err(refusal) if refusal.detail.class == RefusalClass::Transient => {
                        if attempts == 1 {
                            tracing::info!(
                                code = %refusal.code,
                                "routing not answering yet; asking again in the background"
                            );
                        }
                        let wait_ms = delay_ms;
                        delay_ms = (delay_ms * 2).min(ROUTING_RETRY_MAX_MS);
                        wait_ms
                    }
                    // A permanent refusal must not stop a module that is
                    // already serving; routing may be replaced or fixed.
                    Err(refusal) => {
                        tracing::warn!(
                            code = %refusal.code,
                            "routing refused its describe; asking again in a minute"
                        );
                        ROUTING_REFUSED_RETRY_MS
                    }
                };
                drop(state);
                tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
            }
        });
        *self.0.describe_task.lock().unwrap() = Some(task.abort_handle());
    }

    /// The routing groups held, or routing's describe asked for now when the
    /// background one has not landed: an unknown group list must not read as
    /// routing lacking a group.
    async fn known_routing_groups(&self) -> Result<Vec<String>, Refusal> {
        if let Some(groups) = self.routing_groups() {
            return Ok(groups.to_vec());
        }
        let describe = self.0.services.routing.role_describe().await?;
        Ok(self
            .0
            .routing_groups
            .get_or_init(|| describe.capabilities)
            .clone())
    }

    #[cfg(test)]
    pub(super) async fn dispatch(
        &self,
        principal: &str,
        op: &str,
        params: Value,
        payload: Option<&[u8]>,
    ) -> Result<Value, Refusal> {
        self.dispatch_scoped(principal, None, false, op, params, payload)
            .await
    }

    pub(super) async fn dispatch_scoped(
        &self,
        principal: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        desktop_app: bool,
        op: &str,
        params: Value,
        payload: Option<&[u8]>,
    ) -> Result<Value, Refusal> {
        if matches!(op, "media.stream_transcribe" | "media.stream_audio") {
            crate::realtime::check_local(principal, scope)?;
        }
        let services = &self.0.services;
        if payload.is_some() && op != "media.upload_append" {
            if op == "media.stream_transcribe" {
                self.refuse_stream_open(principal, &params);
            }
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
        let result = match op {
            "media.stream_transcribe" => {
                let request = self.decode_stream_open(principal, params)?;
                let mut call = self.open_stream(principal, scope, request)?;
                loop {
                    tokio::select! {
                        biased;
                        Some(_) = call.events.recv() => {},
                        answer = &mut call.answer => break encode(answer.map_err(|_| internal_error("stream stopped"))??),
                    }
                }
            }
            "media.stream_audio" => {
                services
                    .streams
                    .as_ref()
                    .ok_or_else(crate::realtime::unsupported)?
                    .audio(principal, params)
                    .await?;
                Ok(json!({}))
            }
            "realtime.call_started" => encode(
                services
                    .calls
                    .as_ref()
                    .ok_or_else(crate::realtime::unsupported)?
                    .started(principal, decode(params)?)
                    .await?,
            ),
            "realtime.call_ended" => encode(
                services
                    .calls
                    .as_ref()
                    .ok_or_else(crate::realtime::unsupported)?
                    .ended(principal, decode(params)?)
                    .await?,
            ),
            "realtime.watch" => encode(
                services
                    .calls
                    .as_ref()
                    .ok_or_else(crate::realtime::unsupported)?
                    .watch(principal, decode(params)?)?
                    .initial,
            ),
            "voice_front.reply" => {
                self.admit_voice_reply(principal, scope).await?;
                let reply: crate::realtime::VoiceReply = decode(params)?;
                let outcome = services
                    .calls
                    .as_ref()
                    .map_or("no_call", |calls| calls.voice_reply(reply));
                Ok(json!({"outcome":outcome}))
            }
            "realtime.token" => {
                let mut params = params;
                if let Some(members) = params.as_object_mut() {
                    // Missing decisions follow the same admission order as empty ones.
                    members.entry("decision_id").or_insert_with(|| json!(""));
                }
                let request: cortexkit_role_media::realtime::TokenRequest = decode(params)?;
                crate::realtime::check_token(self.0.token_checks.as_ref(), principal, &request)
                    .await?;
                check_id(&request.call_id, "call_id")?;
                if request.decision_id.is_empty() {
                    return Err(invalid("decision_id"));
                }
                if let Some(calls) = &services.calls {
                    calls.check_purpose_model(&request)?;
                    encode(
                        calls
                            .token_from_route(
                                principal,
                                request,
                                &self.0.realtime_lane,
                                usage_device(scope),
                                crate::budget::attribution(scope),
                            )
                            .await?,
                    )
                } else {
                    let _permit = self.0.realtime_lane.acquire()?;
                    Err(crate::realtime::unsupported())
                }
            }
            "colliculus.eval_start" | "colliculus.eval_status" => {
                // The daemon maps an authenticated local operator to Direct.
                // Reserved modules and agents never inherit filesystem access.
                if principal != "direct" {
                    return Err(crate::eval::refusal("not_allowed"));
                }
                if op == "colliculus.eval_status" {
                    let request: crate::eval::StatusRequestEval = decode(params)?;
                    encode(self.0.evaluator.status(&request.run_id)?)
                } else {
                    if !self
                        .known_routing_groups()
                        .await?
                        .iter()
                        .any(|group| group == "engine_evals")
                    {
                        return Err(crate::eval::refusal("not_implemented"));
                    }
                    let request = decode(params)?;
                    let run_id = self.0.evaluator.start(
                        principal,
                        request,
                        crate::eval::Services {
                            objects: services.objects.clone(),
                            jobs: services.jobs.clone(),
                            routing: services.routing.clone(),
                            clock: services.clock.clone(),
                            engines: self
                                .catalog()?
                                .facts
                                .engines
                                .iter()
                                .filter(|engine| {
                                    !engine.local
                                        && engine.kind
                                            == cortexkit_role_media::describe::Kind::Transcribe
                                })
                                .cloned()
                                .collect(),
                        },
                    )?;
                    encode(serde_json::json!({"run_id":run_id}))
                }
            }
            "role.describe" => encode(&self.catalog()?.facts),
            "colliculus.unpriced_engines" => {
                let engines = self
                    .0
                    .sets
                    .get()
                    .map(|sets| sets.snapshot().map(|snapshot| snapshot.unpriced))
                    .transpose()?
                    .unwrap_or_default();
                encode(serde_json::json!({"engines": engines}))
            }
            "media.upload_begin" => call!(objects, upload_begin),
            "media.upload_append" => {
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
            "media.upload_commit" => call!(objects, upload_commit),
            "media.upload_status" => call!(objects, upload_status),
            "media.read" => call!(objects, read),
            "media.submit" => encode(
                services
                    .jobs
                    .submit_from_route(
                        principal,
                        decode(params)?,
                        usage_device(scope),
                        crate::budget::attribution(scope),
                    )
                    .await?,
            ),
            "media.status" => call!(jobs, status),
            "media.result" => call!(jobs, result),
            "media.cancel" => call!(jobs, cancel),
            // The desktop app reads name lists under its own reader entry, not
            // as `direct`, so a reader list naming it admits no other local
            // operator connection.
            "context.for_agent" => {
                let reader = if desktop_app {
                    DESKTOP_APP_READER
                } else {
                    principal
                };
                encode(services.context.for_agent(reader, decode(params)?).await?)
            }
            "usage.read" => call!(usage, read),
            "usage.ack" => call!(usage, ack),
            _ => Err(Refusal::new(
                "unknown_operation".into(),
                "unknown media operation".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )),
        };
        self.0.changed.notify_one();
        result
    }

    fn refuse_stream_open(&self, principal: &str, params: &Value) {
        if let (Some(streams), Some(id)) = (
            &self.0.services.streams,
            params.get("stream_id").and_then(Value::as_str),
        ) {
            streams.refuse_open(principal, id);
        }
    }

    fn decode_stream_open(
        &self,
        principal: &str,
        params: Value,
    ) -> Result<cortexkit_role_media::streams::StreamRequest, Refusal> {
        decode(params.clone()).inspect_err(|_| self.refuse_stream_open(principal, &params))
    }

    pub fn open_stream(
        &self,
        principal: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        request: cortexkit_role_media::streams::StreamRequest,
    ) -> Result<crate::realtime::StreamCall, Refusal> {
        crate::realtime::check_local(principal, scope)?;
        if let Some(streams) = &self.0.services.streams {
            streams.open(principal, request, &self.0.realtime_lane)
        } else {
            check_id(&request.stream_id, "stream_id")?;
            let _permit = self.0.realtime_lane.acquire()?;
            Err(crate::realtime::unsupported())
        }
    }

    pub fn open_watch(
        &self,
        principal: &str,
        request: cortexkit_role_media::realtime::WatchRequest,
    ) -> Result<crate::realtime::CallWatch, Refusal> {
        self.0
            .services
            .calls
            .as_ref()
            .ok_or_else(crate::realtime::unsupported)?
            .watch(principal, request)
    }

    #[cfg(feature = "test-fakes")]
    pub fn hold_realtime_lane(&self) -> Result<Vec<crate::realtime::Permit>, Refusal> {
        (self.0.realtime_lane.in_use()..self.0.realtime_lane.limit())
            .map(|_| self.0.realtime_lane.acquire())
            .collect()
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
fn check_id(value: &str, field: &str) -> Result<(), Refusal> {
    cortexkit_role_media::check_caller_id(value, field).map_err(|_| invalid(field))
}
fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Refusal> {
    serde_json::from_value(value).map_err(|_| invalid("params"))
}
fn encode(value: impl Serialize) -> Result<Value, Refusal> {
    serde_json::to_value(value).map_err(|_| internal_error("answer encoding"))
}
fn outcome(log: &crate::logging::RequestLog, result: Result<Value, Refusal>) -> HandlerOutcome {
    match result {
        // Every success travels as {"result": <answer>}, the fleet's management
        // reply envelope that Astrocyte, routing and the phone decode; refusals
        // stay ERROR frames.
        Ok(value) => match cortexkit_role_media::wire::reply_body(&value) {
            Ok(bytes) => HandlerOutcome::Response(bytes),
            Err(_) => outcome(log, Err(internal_error("answer encoding"))),
        },
        Err(refusal) => {
            log.refusal(&refusal);
            HandlerOutcome::ErrorWithDetail {
                code: refusal.code,
                message: refusal.message,
                detail: serde_json::to_value(refusal.detail).unwrap_or(Value::Null),
            }
        }
    }
}

async fn tool_request(
    handler: &Handler,
    caller: &Caller,
    body: &[u8],
    json_frame: bool,
    cancelled: image_tool::Cancel,
) -> HandlerOutcome {
    use cortexkit_role_tool_provider::{
        describe::{Major, RoleDescribe},
        errors::invalid_request,
        ops, CATALOG_DIRECT, CATALOG_TOOLS, PROVIDES, REQUIRED_OPS, TOOL_VIEWS_CAPABILITY,
    };

    #[derive(Deserialize)]
    struct NamedRequest {
        name: String,
        arguments: Value,
    }

    let result = async {
        if !json_frame {
            return Err(invalid_request("request", "expected a JSON tool request"));
        }
        let request: NamedRequest = serde_json::from_slice(body)
            .map_err(|_| invalid_request("request", "expected a named tool request"))?;
        let enabled = handler.0.image_tools_enabled;
        match request.name.as_str() {
            ops::ROLE_DESCRIBE => {
                let ops = REQUIRED_OPS
                    .iter()
                    .copied()
                    .chain([ops::TOOL_VIEWS])
                    .chain(media_tools::NAMES.iter().copied().filter(|_| enabled));
                let major = Major {
                    version: PROVIDES.into(),
                    ops: ops.map(str::to_owned).collect(),
                    stability: "alpha".into(),
                };
                let capabilities = [TOOL_VIEWS_CAPABILITY]
                    .into_iter()
                    .chain(
                        enabled
                            .then_some([image_tool::CAPABILITY, CATALOG_TOOLS, CATALOG_DIRECT])
                            .into_iter()
                            .flatten(),
                    )
                    .map(str::to_owned)
                    .collect();
                tool_reply(
                    RoleDescribe::new(vec![major], env!("CARGO_PKG_VERSION"))
                        .with_capabilities(capabilities),
                )
            }
            ops::TOOL_CATALOG => tool_catalog(request.arguments, enabled),
            ops::TOOL_VIEWS => {
                let args = serde_json::from_value(request.arguments)
                    .map_err(|_| invalid_request("pins", "expected an array of pins"))?;
                tool_reply(crate::realtime::notice::views(args)?)
            }
            name if enabled && media_tools::NAMES.contains(&name) => {
                use cortexkit_role_tool_provider::call::{
                    check_call, check_fork_call, ToolCallRequest,
                };
                let subject = Subject::admit(caller.scope.as_ref())?;
                if name == "transcribe_audio" && !media_tools::TRANSCRIPTION_ENABLED {
                    return Err(ToolCode::RouteUnavailable.into());
                }
                let envelope: Value = serde_json::from_slice(body)
                    .map_err(|_| invalid_request("request", "expected a tool call"))?;
                let call: ToolCallRequest = serde_json::from_value(envelope.clone())
                    .map_err(|_| invalid_request("request", "expected a tool call"))?;
                check_call(&call)?;
                check_fork_call(&envelope, name, false, false)?;
                let tools = handler
                    .0
                    .media_tools
                    .get()
                    .ok_or(ToolCode::TaskUnavailable)?;
                let answer = tools
                    .invoke(subject, name, request.arguments, &cancelled)
                    .await?;
                handler.0.media_changed.notify_one();
                tool_reply(answer)
            }
            _ => Err(ErrorBody::new(
                "unknown_operation",
                "this operation is not served on the tool provider route",
            )),
        }
    }
    .await;
    match result {
        Ok(bytes) => HandlerOutcome::Response(bytes),
        Err(error) => HandlerOutcome::ErrorWithDetail {
            code: error.code,
            message: error.message,
            detail: error.detail.unwrap_or(Value::Null),
        },
    }
}

fn tool_reply(answer: impl Serialize) -> Result<Vec<u8>, ErrorBody> {
    serde_json::to_vec(&answer)
        .map_err(|_| ErrorBody::new("internal_error", "tool provider reply encoding failed"))
}

fn tool_catalog(args: Value, image_tools_enabled: bool) -> Result<Vec<u8>, ErrorBody> {
    use cortexkit_role_tool_provider::{
        catalog::{composition_digest, select_direct, select_tools, CatalogAnswer, CatalogRequest},
        errors::invalid_request,
    };
    use sha2::{Digest, Sha256};

    let request: CatalogRequest = serde_json::from_value(args)
        .map_err(|_| invalid_request("arguments", "expected catalog arguments"))?;
    let (tools, guide) = if image_tools_enabled {
        let catalog: Vec<_> = media_tools::NAMES
            .iter()
            .map(|name| media_tools::catalog_tool(name))
            .collect();
        let selected = select_tools(&request.params, &catalog)?;
        let direct = select_direct(&request.params, &selected)?;
        let enabled = |tool: &&cortexkit_role_tool_provider::catalog::CatalogTool| {
            media_tools::TRANSCRIPTION_ENABLED || tool.name != "transcribe_audio"
        };
        let show = request.params.contains_key("tools");
        let guide =
            (show && selected.into_iter().any(|tool| enabled(&tool))).then(media_tools::guide);
        let tools = direct
            .into_iter()
            .filter(|tool| show && enabled(tool))
            .cloned()
            .collect::<Vec<_>>();
        (tools, guide)
    } else {
        (Vec::new(), None)
    };
    let digest_bytes = if let Some(guide) = &guide {
        tool_reply((&tools, guide))?
    } else {
        tool_reply(&tools)?
    };
    let digest = format!("{:x}", Sha256::digest(digest_bytes));
    let mut answer = CatalogAnswer::new(digest.clone(), digest).with_tools(tools);
    if request.digest_only == Some(true) {
        return tool_reply(
            json!({"generation":answer.generation, "catalog_digest":answer.catalog_digest}),
        );
    }
    if let Some(guide) = guide {
        answer = answer.with_capability_guides([(media_tools::GUIDE_TAG.into(), guide)].into());
    }
    if let Some(composition) = request.composition {
        let digest = composition_digest(&Value::Object(composition))
            .map_err(|_| invalid_request("composition", "could not digest composition"))?;
        answer = answer.with_composition_digest(digest);
    }
    tool_reply(answer)
}

#[async_trait]
impl ModuleHandler for Handler {
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let mut log = crate::logging::RequestLog::new("unknown", "unknown", &Value::Null);
        let caller = self
            .0
            .principals
            .lock()
            .unwrap()
            .get(&ctx.route_handle())
            .cloned();
        let Some(caller) = caller else {
            return outcome(&log, Err(invalid("principal")));
        };
        // A tool bind doesn't grant access to the management surface.
        if caller.tool_route {
            let token = ctx.cancellation_token();
            return tool_request(
                self,
                &caller,
                &body,
                matches!(ctx.request_payload(), Ok(None)),
                image_tool::Cancel::new(async move { token.cancelled().await }),
            )
            .await;
        }
        let result = async {
            log.principal.clone_from(&caller.principal);
            let (request, payload): (Request, _) = match ctx.request_payload().map_err(|_| invalid("payload"))? {
                Some((head, payload)) => (decode(head)?, Some(payload)),
                None => (serde_json::from_slice(&body).map_err(|_| invalid("request"))?, None),
            };
            log = self.request_log(&caller.principal, &request);
            // Only tool calls may use this principal for jobs once it is reserved.
            // Decode the envelope first so malformed frames keep their normal error.
            if self.0.image_tools_enabled && caller.principal == colliculus_core::jobs::TOOL_PRINCIPAL {
                return Err(Refusal::new(
                    "not_admitted".into(),
                    "The Colliculus principal is reserved for tool jobs.".into(),
                    RefusalDetail::new(RefusalClass::Permanent),
                ));
            }
            match payload {
                Some(payload) => {
                    self.dispatch_scoped(
                        &caller.principal,
                        caller.scope.as_ref(),
                        caller.desktop_app,
                        &request.method,
                        request.params,
                        Some(payload),
                    )
                    .await
                }
                None => {
                    if request.method == "media.stream_transcribe" {
                        crate::realtime::check_local(&caller.principal, caller.scope.as_ref())?;
                        let mut call = self.open_stream(&caller.principal, caller.scope.as_ref(), self.decode_stream_open(&caller.principal, request.params)?)?;
                        return loop {
                            tokio::select! {
                                biased;
                                Some(event) = call.events.recv() => {
                                    ctx.emit(serde_json::to_vec(&event).map_err(|_| internal_error("stream event encoding"))?).await.map_err(|_| internal_error("stream caller closed"))?;
                                },
                                answer = &mut call.answer => break encode(answer.map_err(|_| internal_error("stream stopped"))??),
                                _ = ctx.cancelled() => break Err(internal_error("stream caller closed")),
                            }
                        };
                    }
                    if request.method == "realtime.watch" {
                        let mut watch = self.0.services.calls.as_ref().ok_or_else(crate::realtime::unsupported)?.watch(&caller.principal, decode(request.params)?)?;
                        ctx.emit(serde_json::to_vec(&watch.initial).map_err(|_| internal_error("watch encoding"))?).await.map_err(|_| internal_error("watch caller closed"))?;
                        if watch.initial.event_type == cortexkit_role_media::realtime::WatchType::Ended { return Ok(json!({})); }
                        return loop {
                            tokio::select! {
                                event = watch.events.recv() => {
                                    let event = event.map_err(|_| internal_error("watch ended"))?;
                                    ctx.emit(serde_json::to_vec(&event).map_err(|_| internal_error("watch encoding"))?).await.map_err(|_| internal_error("watch caller closed"))?;
                                    if event.event_type == cortexkit_role_media::realtime::WatchType::Ended { break Ok(json!({})); }
                                },
                                _ = ctx.cancelled() => break Ok(json!({})),
                            }
                        };
                    }
                    self.unary(&caller.principal, caller.scope.as_ref(), caller.desktop_app, &body)
                        .await
                }
            }
        }
        .await;
        outcome(&log, result)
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
        self.0.principals.lock().unwrap().insert(
            req.handle,
            Caller {
                principal,
                scope: req.scope.clone(),
                tool_route: matches!(req.target, RouteTarget::ToolProvider { .. }),
                desktop_app: req
                    .peer
                    .operator_app
                    .as_ref()
                    .is_some_and(|app| app.app == DESKTOP_APP),
            },
        );
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.0.principals.lock().unwrap().remove(handle);
    }

    async fn health(&self) -> HealthReport {
        let ready = self.0.ready.load(Ordering::Acquire);
        let mut detail = String::from(if ready {
            "startup recovery complete"
        } else {
            "startup recovery pending"
        });
        let bus_unreachable_age_ms = self.0.bus.get().and_then(|bus| {
            let (bus_detail, unreachable_since_ms) = bus.health_snapshot();
            detail.push_str(&format!("; bus {bus_detail}"));
            unreachable_since_ms.map(|since| self.0.services.clock.now_ms().saturating_sub(since))
        });
        let bus_unreachable =
            bus_unreachable_age_ms.is_some_and(|age| age >= BUS_DEGRADED_AFTER_MS);
        if bus_unreachable {
            detail.push_str("; bus_unreachable");
        }
        detail.push_str(&format!(
            "; realtime lane in-use {} limit {}",
            self.0.realtime_lane.in_use(),
            self.0.realtime_lane.limit()
        ));
        // Explain why engines are missing from the live declaration without
        // requiring an operator to inspect the store or logs.
        if let Some(Ok(snapshot)) = self.0.sets.get().map(|sets| sets.snapshot()) {
            detail.push_str(&format!("; {} engines declared", snapshot.runnable.len()));
            for (engine, reason) in &snapshot.unavailable {
                detail.push_str(&format!("; {engine} unavailable: {reason}"));
            }
        }
        // Zero engines stays Ok: a machine whose vault holds no speech, image
        // or video provider key is a valid setup, and the detail already
        // names why each engine is missing.
        let (status, summary) = if !ready {
            (HealthStatus::Degraded, Some("Starting up"))
        } else if bus_unreachable {
            (HealthStatus::Degraded, Some("Can't reach the message bus"))
        } else {
            (HealthStatus::Ok, None)
        };
        HealthReport {
            status,
            detail: Some(detail),
            metrics: Some(serde_json::json!({
                "feed_witness_stale": self.0.services.usage.feed_witness_stale(),
                "bus_unreachable_age_ms": bus_unreachable_age_ms,
            })),
            summary: summary.map(str::to_owned),
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn image_tools_off_preserves_tool_route_wire_bytes() {
    const EMPTY_DIGEST: &str = "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945";
    let handler = super::tests::fake_handler().without_image_tools_for_test();
    let caller = Caller {
        principal: "direct".into(),
        scope: None,
        tool_route: true,
        desktop_app: false,
    };
    let cancel = || image_tool::Cancel::new(std::future::pending());
    let response = async |name, arguments| {
        let body = serde_json::to_vec(&json!({"name": name, "arguments": arguments})).unwrap();
        let HandlerOutcome::Response(body) =
            tool_request(&handler, &caller, &body, true, cancel()).await
        else {
            panic!("expected a tool route response for {name}");
        };
        String::from_utf8(body).unwrap()
    };
    assert_eq!(
        response("role.describe", json!({})).await,
        concat!(
            r#"{"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog","tool.views"],"stability":"alpha"}],"implementation_version":""#,
            env!("CARGO_PKG_VERSION"),
            r#"","capabilities":["tool-views/v1"]}"#,
        ),
    );
    assert_eq!(
        response(
            "tool.catalog",
            json!({"preset":"head","params":{"capabilities":["anything"]}})
        )
        .await,
        format!(
            r#"{{"generation":"{EMPTY_DIGEST}","catalog_digest":"{EMPTY_DIGEST}","tools":[]}}"#
        ),
    );
    assert_eq!(
        response("tool.catalog", json!({"digest_only": true})).await,
        format!(r#"{{"catalog_digest":"{EMPTY_DIGEST}","generation":"{EMPTY_DIGEST}"}}"#),
    );

    for (body, expected) in [
        (
            br#"{"name":"generate_image","arguments":{"prompt":"A fox"}}"#.as_slice(),
            "unknown_operation",
        ),
        (
            br#"{"name":"generate_image"}"#.as_slice(),
            "invalid_request",
        ),
    ] {
        let HandlerOutcome::ErrorWithDetail { code, .. } =
            tool_request(&handler, &caller, body, true, cancel()).await
        else {
            panic!("expected a refusal for an unserved image invocation");
        };
        assert_eq!(code, expected);
    }
}

#[cfg(test)]
mod media_tool_tests {
    use super::*;
    use crate::{
        catalog::{CatalogClient, CatalogService},
        config::Config,
        peers::{PeerError, PeerTransport},
    };
    use colliculus_core::{
        budget::{Approval, Budget, Owner, Unanswered},
        catalog::{self, CatalogAnswer, CatalogEntry as PriceEntry, CatalogValue, Pricing, Rate},
        jobs::EngineBinding,
        store::Store,
    };
    use cortexkit_role_budget::{
        Covers, MediaRule, MediaScope, Period, ReleaseRequest, Scope, SpendLimit, Verdict,
        VerdictRequest,
    };
    use cortexkit_role_media::describe::{Engine, Kind, LatencyClass};
    use cortexkit_role_routing::media_choices::{
        MediaBilling, MediaChoicesAnswer, MediaEngineChoice,
    };
    use std::{
        collections::VecDeque,
        sync::{
            atomic::{AtomicU64, AtomicU8, Ordering},
            RwLock,
        },
        time::Duration,
    };
    use subc_client_rs::CatalogEntry;
    use subc_protocol::{
        manifest::CapabilityDeclarations,
        scope::{ScopeAttributes, ScopeSelector},
    };
    use tokio::sync::Notify;

    const PROVIDER: &str = "fixture-provider";
    const MODEL: &str = "fixture-model";
    const PROMPT: &str = "A painted fox";

    #[derive(Default)]
    struct TestClock(AtomicU64);
    impl Clock for TestClock {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    enum Reply {
        Wire(Value),
        Absent,
        Withheld,
        Blocked(Verdict),
    }

    impl From<Verdict> for Reply {
        fn from(verdict: Verdict) -> Self {
            Self::Wire(json!({"result":verdict}))
        }
    }

    struct Fake {
        store: Arc<Mutex<Store>>,
        local: bool,
        replies: Mutex<VecDeque<Reply>>,
        events: Mutex<Vec<String>>,
        requests: Mutex<Vec<VerdictRequest>>,
        progress: Mutex<Vec<Value>>,
        open_failure: AtomicU8,
        without_card_tag: AtomicBool,
        block_open: AtomicBool,
        entered: Notify,
        resume: Notify,
    }

    impl Fake {
        fn event(&self, event: impl Into<String>) {
            self.events.lock().unwrap().push(event.into());
        }

        async fn verdict(
            &self,
            request: VerdictRequest,
            media: bool,
        ) -> Result<Verdict, Unanswered> {
            self.event(if media {
                "media.verdict"
            } else {
                "stack.verdict"
            });
            if media {
                request.validate().unwrap();
                let task =
                    record(&self.store, &request.request_id).expect("verdict before task insert");
                assert!(matches!(
                    task["status"].as_str(),
                    Some("checking" | "waiting_approval")
                ));
                assert_eq!(request.agent_id.as_deref(), Some("fixture-alfonso"));
                assert_eq!(request.project_id.as_deref(), Some("fixture-project"));
                assert_eq!(request.hold_id, None);
                assert_eq!(request.max_cost_nanos, Some(250));
                assert_eq!(request.est_cost_nanos, 250);
                let media = request.media.as_ref().unwrap();
                assert_eq!(media.provider, PROVIDER);
                assert_eq!(media.model, MODEL);
                assert_eq!(media.output, "2 images, 512x512");
                assert_eq!(task["input"]["prompt"], PROMPT);
                assert_eq!(task["input"]["size"], "512x512");
            }
            self.requests.lock().unwrap().push(request);
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected verdict call");
            match reply {
                Reply::Wire(value) => cortexkit_role_budget::decode_verdict_reply(
                    &serde_json::to_vec(&value).unwrap(),
                )
                .map_err(|error| match error {
                    cortexkit_role_budget::ReplyDecodeError::Refused { code, .. } => {
                        Unanswered::Refused(code)
                    }
                    _ => Unanswered::Unreadable,
                }),
                Reply::Absent => Err(Unanswered::Unavailable),
                Reply::Withheld => std::future::pending().await,
                Reply::Blocked(verdict) => {
                    self.entered.notify_one();
                    self.resume.notified().await;
                    Ok(verdict)
                }
            }
        }
    }

    #[async_trait]
    impl Owner for Fake {
        async fn verdict(&self, request: VerdictRequest) -> Result<Verdict, Unanswered> {
            self.verdict(request, false).await
        }
        async fn media_verdict(&self, request: VerdictRequest) -> Result<Verdict, Unanswered> {
            self.verdict(request, true).await
        }
        async fn release(&self, request: ReleaseRequest) {
            self.event(format!("release:{}", request.hold_id));
        }
    }

    fn catalog_module(name: &str, capabilities: Vec<&str>) -> CatalogEntry {
        let mut entry = CatalogEntry::new(name, vec![], vec![]).with_capabilities(Some(
            CapabilityDeclarations {
                provides: capabilities.into_iter().map(str::to_owned).collect(),
                requires: vec![],
                must_never_reach: vec![],
            },
        ));
        entry.nonce_verified = true;
        entry
    }

    #[async_trait]
    impl image_tool::Peers for Arc<Fake> {
        async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError> {
            self.event("catalog");
            let mut capabilities = vec!["artifact-module-maker/v1", "awaited-work/v1"];
            if !self.without_card_tag.load(Ordering::SeqCst) {
                capabilities.push("awaited-work-card/v1");
            }
            Ok(vec![
                catalog_module("prefrontal", capabilities),
                catalog_module("striatum", vec!["scope-on-behalf-of/v1", "media_choices"]),
            ])
        }

        async fn open(
            &self,
            module: &str,
            scope: ScopeSelector,
            _: Duration,
        ) -> Result<Arc<dyn PeerTransport>, PeerError> {
            assert_eq!(scope.owner, stamp("fixture-alfonso", false).owner);
            assert_eq!(scope.scope_ref, "fixture-scope");
            assert_eq!(scope.scope_epoch, Some(7));
            self.event(format!("bind:{module}"));
            Ok(self.clone())
        }
    }

    #[async_trait]
    impl PeerTransport for Fake {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
            self.event(method);
            let reply = match method {
                "route.media_choices" => {
                    assert_eq!(
                        params,
                        json!({"consumer":"colliculus.agent.image","kind":"image"})
                    );
                    let mut answer =
                        MediaChoicesAnswer::new("fixture", "colliculus.agent.image", "image");
                    answer.engines.push(MediaEngineChoice::new(
                        PROVIDER,
                        MODEL,
                        self.local,
                        MediaBilling::PerUse,
                    ));
                    json!(answer)
                }
                "awaited_work.sync" => json!({"lost":[], "unknown":[]}),
                "awaited_work.open" => {
                    let id = params["key"].as_str().unwrap();
                    let row = record(&self.store, id).expect("open before task insert");
                    assert_eq!(row["status"], "checking");
                    assert_eq!(row["open_attempted"], true);
                    if self.open_failure.load(Ordering::SeqCst) != 0 {
                        if row["card_id"] == "handoff-card" {
                            assert!(row["hold_id"].is_null());
                        } else {
                            assert_eq!(row["hold_id"], "handoff-hold");
                        }
                    }
                    assert_eq!(
                        row["card_id"],
                        if self.without_card_tag.load(Ordering::SeqCst) {
                            row["card_id"].clone()
                        } else {
                            params["card_id"].clone()
                        }
                    );
                    if self.without_card_tag.load(Ordering::SeqCst) {
                        assert!(params.get("card_id").is_none());
                    }
                    if self.block_open.load(Ordering::SeqCst) {
                        self.entered.notify_one();
                        self.resume.notified().await;
                    }
                    match self.open_failure.load(Ordering::SeqCst) {
                        1 => return Err(PeerError::Refused(json!({"code":"too_many_open"}))),
                        2 => return std::future::pending().await,
                        _ => {}
                    }
                    json!({"item":{"key":id,"label":params["label"],"state":"open","opened_at_ms":0}})
                }
                "awaited_work.cancel" => {
                    let id = params["key"].as_str().unwrap();
                    let row = record(&self.store, id).expect("cancel did not name the task");
                    assert!(matches!(
                        row["status"].as_str(),
                        Some("aborted" | "cancelled")
                    ));
                    json!({"item":{"key":id,"label":"fixture","state":"cancelled","opened_at_ms":0}})
                }
                "awaited_work.progress" => {
                    self.progress.lock().unwrap().push(params.clone());
                    json!({"item":{"key":params["key"],"label":"fixture","state":"open","opened_at_ms":0}})
                }
                _ => panic!("unexpected peer operation {method}"),
            };
            Ok(serde_json::to_vec(&reply).unwrap())
        }
    }

    fn record(store: &Mutex<Store>, id: &str) -> Option<Value> {
        let store = store.lock().unwrap();
        let mut stmt = store
            .connection()
            .prepare("SELECT record FROM media_tasks WHERE id = ?1")
            .unwrap();
        let mut rows = stmt.query([id]).unwrap();
        rows.next()
            .unwrap()
            .map(|row| serde_json::from_str(&row.get::<_, String>(0).unwrap()).unwrap())
    }

    fn stamp(agent: &str, worker: bool) -> ScopeStamp {
        let mut attributes = ScopeAttributes::new();
        if worker {
            attributes.on_behalf_of_agent = Some(agent.into());
            attributes.run_id = Some("fixture-run".into());
        } else {
            attributes.agent_id = Some(agent.into());
        }
        let mut stamp = ScopeStamp::new(
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            "fixture-scope",
            7,
            if worker {
                ScopeKind::Ephemeral
            } else {
                ScopeKind::Head
            },
        )
        .with_attributes(attributes);
        stamp.project_id = Some("fixture-project".into());
        stamp
    }

    struct Fixture {
        fake: Arc<Fake>,
        clock: Arc<TestClock>,
        budget: Budget,
        handler: Handler,
    }

    impl Fixture {
        fn new(local: bool, enabled: bool, priced: bool, replies: Vec<Reply>) -> Self {
            let store = Arc::new(Mutex::new(Store::in_memory().unwrap()));
            store
                .lock()
                .unwrap()
                .migrate(catalog::migrations())
                .unwrap();
            if priced {
                let answer = CatalogAnswer {
                    resolved_at_ms: None,
                    value: CatalogValue::Entry(PriceEntry {
                        decommissioned: false,
                        wire_api: None,
                        price_states: Default::default(),
                        pricing: Pricing {
                            usd: [(
                                "rate.output_image.per_image".into(),
                                Rate {
                                    units: 125,
                                    exponent: 9,
                                    per: 1,
                                },
                            )]
                            .into(),
                            ..Pricing::default()
                        },
                    }),
                };
                catalog::apply(&store.lock().unwrap(), PROVIDER, MODEL, &answer).unwrap();
            }
            let fake = Arc::new(Fake {
                store,
                local,
                replies: Mutex::new(replies.into()),
                events: Default::default(),
                requests: Default::default(),
                progress: Default::default(),
                open_failure: AtomicU8::new(0),
                without_card_tag: AtomicBool::new(false),
                block_open: AtomicBool::new(false),
                entered: Notify::new(),
                resume: Notify::new(),
            });
            let clock = Arc::new(TestClock::default());
            let budget = if enabled {
                Budget::new(fake.clone())
            } else {
                Budget::default()
            };
            let mut fixture = Self {
                fake,
                clock,
                budget,
                handler: super::super::tests::fake_handler(),
            };
            fixture.handler = fixture.handler_for(Config::default());
            fixture
        }

        fn handler_for(&self, config: Config) -> Handler {
            let store = self.fake.store.clone();
            let catalog = Arc::new(CatalogService::new(
                store.clone(),
                Arc::new(CatalogClient::new(self.fake.clone())),
            ));
            let bindings = Arc::new(RwLock::new(vec![EngineBinding::from(
                Engine::new(
                    Kind::Image,
                    PROVIDER.into(),
                    MODEL.into(),
                    self.fake.local,
                    vec!["image/png".into()],
                    LatencyClass::Interactive,
                )
                .with_sizes(vec!["512x512".into()]),
            )]));
            let tools = MediaTools::new(
                media_tools::admission::Inputs {
                    config,
                    clock: self.clock.clone(),
                    store,
                    budget: self.budget.clone(),
                    bindings,
                    catalog,
                },
                Arc::new(self.fake.clone()),
            )
            .unwrap();
            super::super::tests::fake_handler().with_media_tools(Arc::new(tools))
        }

        async fn call(
            &self,
            scope: Option<ScopeStamp>,
            name: &str,
            arguments: Value,
        ) -> (Option<String>, Value) {
            let caller = Caller {
                principal: "direct".into(),
                scope,
                tool_route: true,
                desktop_app: false,
            };
            let body = serde_json::to_vec(
                &json!({"name":name,"arguments":arguments, "agent_id":"untrusted"}),
            )
            .unwrap();
            match tool_request(
                &self.handler,
                &caller,
                &body,
                true,
                image_tool::Cancel::new(std::future::pending()),
            )
            .await
            {
                HandlerOutcome::Response(body) => (None, serde_json::from_slice(&body).unwrap()),
                HandlerOutcome::ErrorWithDetail { code, detail, .. } => (Some(code), detail),
                other => panic!("unexpected handler outcome {other:?}"),
            }
        }

        async fn head(&self, name: &str, args: Value) -> (Option<String>, Value) {
            self.call(Some(stamp("fixture-alfonso", false)), name, args)
                .await
        }

        async fn image(&self) -> (Option<String>, Value) {
            self.head("generate_image", image_args()).await
        }

        async fn tick(&self, now: u64) {
            self.clock.0.store(now, Ordering::SeqCst);
            self.handler.fire_media_timer(now).await.unwrap();
        }

        fn events(&self) -> Vec<String> {
            self.fake.events.lock().unwrap().clone()
        }

        fn rows(&self) -> i64 {
            self.fake
                .store
                .lock()
                .unwrap()
                .connection()
                .query_row("SELECT count(*) FROM media_tasks", [], |row| row.get(0))
                .unwrap()
        }
    }

    fn image_args() -> Value {
        json!({"provider":PROVIDER,"model":MODEL,"prompt":PROMPT,"aspect_ratio":"1:1","count":2})
    }

    fn limit() -> SpendLimit {
        SpendLimit::new(Scope::Overall, Period::Day, 500, 300, 8_000)
    }

    fn ask(card: &str) -> Verdict {
        Verdict::Ask {
            rule: MediaRule::new_ask(MediaScope::Overall, Covers::Media),
            card_id: card.into(),
        }
    }

    fn pending(card: &str) -> Verdict {
        Verdict::Pending {
            limit: limit(),
            card_id: card.into(),
        }
    }

    fn declined() -> Verdict {
        Verdict::Declined {
            rule: MediaRule::new_ask(MediaScope::Overall, Covers::Media),
            card_id: "declined-card".into(),
        }
    }

    fn pending_without_card() -> Reply {
        Reply::Wire(json!({"result":{"decision":"pending","limit":limit()}}))
    }

    #[tokio::test(start_paused = true)]
    async fn first_verdicts_choose_visible_state_or_drop_the_checking_row() {
        for (verdict, expected, card) in [
            (Verdict::allow().into(), "accepted", None),
            (
                Verdict::allow_with_hold("first-hold", 60_000).into(),
                "accepted",
                None,
            ),
            (ask("ask-card").into(), "waiting_approval", Some("ask-card")),
            (
                pending("limit-card").into(),
                "waiting_approval",
                Some("limit-card"),
            ),
            (
                Verdict::Refuse { limit: limit() }.into(),
                "spend_limit_reached",
                None,
            ),
            (declined().into(), "declined", None),
            (Reply::Absent, "spend_check_unavailable", None),
            (Reply::Withheld, "spend_check_unavailable", None),
            (pending_without_card(), "spend_check_unavailable", None),
            (
                Reply::Wire(json!({"code":"unavailable","message":"owner lost"})),
                "spend_check_unavailable",
                None,
            ),
        ] {
            let f = Fixture::new(false, true, true, vec![verdict]);
            let (error, answer) = f.image().await;
            let mut events = vec![
                "catalog",
                "bind:striatum",
                "route.media_choices",
                "media.verdict",
            ];
            if matches!(expected, "accepted" | "waiting_approval") {
                assert_eq!(error, None);
                assert_eq!(answer["status"], expected);
                assert_eq!(answer.get("card_id").and_then(Value::as_str), card);
                assert_eq!(
                    answer.as_object().unwrap().len(),
                    if card.is_some() { 3 } else { 2 }
                );
                let id = answer["task_id"].as_str().unwrap();
                let (_, status) = f.head("media_task", json!({"task_id":id})).await;
                assert_eq!(status["status"], expected);
                assert_eq!(status["est_cost_nanos"], 250);
                assert_eq!(status["max_cost_nanos"], 250);
                assert_eq!(f.rows(), 1);
                assert_eq!(f.fake.requests.lock().unwrap()[0].request_id, id);
                events.extend(["bind:prefrontal", "awaited_work.sync", "awaited_work.open"]);
            } else {
                assert_eq!(error.as_deref(), Some(expected));
                assert_eq!(answer["retryable"], expected == "spend_check_unavailable");
                assert_eq!(f.rows(), 0);
                f.tick(86_400_000).await;
            }
            assert_eq!(f.events(), events);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn approval_reasks_keep_the_same_facts_and_schedule_until_the_owner_answers() {
        let f = Fixture::new(
            false,
            true,
            true,
            vec![
                ask("initial").into(),
                ask("second").into(),
                pending("third").into(),
                pending("third").into(),
                Reply::Absent,
                pending_without_card(),
                Reply::Withheld,
                Verdict::allow_with_hold("approved-hold", 240_000).into(),
            ],
        );
        let (error, reply) = f.image().await;
        assert_eq!(error, None);
        let id = reply["task_id"].as_str().unwrap();
        f.tick(29_999).await;
        assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
        for (now, card) in [
            (30_000, "second"),
            (60_000, "third"),
            (90_000, "third"),
            (120_000, "third"),
            (150_000, "third"),
            (180_000, "third"),
        ] {
            f.tick(now).await;
            let (_, row) = f.head("media_task", json!({"task_id":id})).await;
            assert_eq!(row["status"], "waiting_approval");
            assert_eq!(row["card_id"], card);
        }
        f.tick(210_000).await;
        let row = record(&f.fake.store, id).unwrap();
        assert_eq!(row["status"], "running");
        assert_eq!(row["hold_id"], "approved-hold");
        assert!(row["card_id"].is_null());
        let requests = f.fake.requests.lock().unwrap();
        assert_eq!(requests.len(), 8);
        assert!(requests.iter().all(|request| request == &requests[0]));
        let progress = f.fake.progress.lock().unwrap();
        assert_eq!(
            progress.iter().map(|p| &p["card_id"]).collect::<Vec<_>>(),
            [&json!("second"), &json!("third")]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_expiry_and_negative_verdicts_are_terminal_and_erase_input() {
        for (reply, now, code) in [
            (
                Some(Verdict::Refuse { limit: limit() }),
                30_000,
                "spend_limit_reached",
            ),
            (Some(declined()), 30_000, "declined"),
            (None, 86_400_000, "approval_expired"),
        ] {
            let mut replies = vec![ask("first").into()];
            replies.extend(reply.map(Into::<Reply>::into));
            let f = Fixture::new(false, true, true, replies);
            let (_, answer) = f.image().await;
            let id = answer["task_id"].as_str().unwrap();
            f.tick(now).await;
            let (_, row) = f.head("media_task", json!({"task_id":id})).await;
            assert_eq!(row["status"], "failed");
            assert_eq!(row["code"], code);
            assert!(record(&f.fake.store, id).unwrap()["input"].is_null());
            f.tick(now + 30_000).await;
            assert_eq!(
                f.fake.requests.lock().unwrap().len(),
                if code == "approval_expired" { 1 } else { 2 }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_allow_releases_its_hold_if_cancel_or_expiry_won() {
        for cancel in [true, false] {
            let f = Fixture::new(
                false,
                true,
                true,
                vec![
                    ask("first").into(),
                    Reply::Blocked(Verdict::allow_with_hold("late-hold", 99_999_999)),
                ],
            );
            let (_, answer) = f.image().await;
            let id = answer["task_id"].as_str().unwrap();
            let racing = async {
                f.fake.entered.notified().await;
                if cancel {
                    let (code, answer) = f.head("media_cancel", json!({"task_id":id})).await;
                    assert_eq!(code, None);
                    assert_eq!(answer["status"], "cancelled");
                } else {
                    f.clock.0.store(86_400_000, Ordering::SeqCst);
                }
                f.fake.resume.notify_one();
            };
            tokio::join!(f.tick(30_000), racing);
            let row = record(&f.fake.store, id).unwrap();
            assert_eq!(row["status"], if cancel { "cancelled" } else { "failed" });
            assert!(row["hold_id"].is_null());
            assert_eq!(
                f.events()
                    .iter()
                    .filter(|e| e.starts_with("release:"))
                    .collect::<Vec<_>>(),
                ["release:late-hold"]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_or_lost_open_is_cancelled_and_releases_only_its_recorded_hold() {
        for failure in [1, 2] {
            for allow in [true, false] {
                let verdict = if allow {
                    Verdict::allow_with_hold("handoff-hold", 60_000)
                } else {
                    ask("handoff-card")
                };
                let f = Fixture::new(false, true, true, vec![verdict.into()]);
                f.fake.open_failure.store(failure, Ordering::SeqCst);
                let (code, detail) = f.image().await;
                assert_eq!(code.as_deref(), Some("task_unavailable"));
                assert_eq!(detail["retryable"], true);
                let mut expected = vec![
                    "catalog",
                    "bind:striatum",
                    "route.media_choices",
                    "media.verdict",
                    "bind:prefrontal",
                    "awaited_work.sync",
                    "awaited_work.open",
                    "bind:prefrontal",
                    "awaited_work.cancel",
                ];
                if allow {
                    expected.push("release:handoff-hold");
                }
                assert_eq!(f.events(), expected);
                let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
                let (code, _) = f.head("media_task", json!({"task_id":id})).await;
                assert_eq!(code.as_deref(), Some("task_not_found"));
                assert_eq!(f.rows(), 0);
                f.handler_for(Config::default())
                    .0
                    .media_tools
                    .get()
                    .unwrap()
                    .recover()
                    .await
                    .unwrap();
                f.tick(86_400_000).await;
                assert_eq!(f.events(), expected);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_item_acknowledgement_is_the_visibility_barrier_and_card_tag_is_optional() {
        let f = Fixture::new(false, true, true, vec![ask("display-card").into()]);
        f.fake.without_card_tag.store(true, Ordering::SeqCst);
        f.fake.block_open.store(true, Ordering::SeqCst);
        let observe = async {
            f.fake.entered.notified().await;
            let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
            assert_eq!(
                f.head("media_task", json!({"task_id":id}))
                    .await
                    .0
                    .as_deref(),
                Some("task_not_found")
            );
            f.fake.resume.notify_one();
        };
        let ((code, reply), ()) = tokio::join!(f.image(), observe);
        assert_eq!(code, None);
        assert_eq!(reply["status"], "waiting_approval");
        assert_eq!(reply["card_id"], "display-card");
    }

    #[tokio::test]
    async fn workers_cannot_call_any_media_tool_and_other_owners_cannot_read_or_cancel() {
        let f = Fixture::new(false, true, true, vec![Verdict::allow().into()]);
        for &name in media_tools::NAMES {
            let (code, _) = f
                .call(Some(stamp("fixture-alfonso", true)), name, json!({}))
                .await;
            assert_eq!(code.as_deref(), Some("worker_unsupported"), "{name}");
        }
        assert!(f.events().is_empty());
        let (_, reply) = f.image().await;
        let id = reply["task_id"].as_str().unwrap();
        for name in ["media_task", "media_cancel"] {
            let (other, _) = f
                .call(
                    Some(stamp("other-alfonso", false)),
                    name,
                    json!({"task_id":id}),
                )
                .await;
            let (unknown, _) = f.head(name, json!({"task_id":"unknown"})).await;
            assert_eq!(other.as_deref(), Some("task_not_found"));
            assert_eq!(other, unknown);
        }
        let restarted = f.handler_for(Config::default());
        let f = Fixture {
            handler: restarted,
            ..f
        };
        assert_eq!(
            f.head("media_cancel", json!({"task_id":id})).await.1["status"],
            "cancelled"
        );
        assert_eq!(
            f.call(
                Some(stamp("other-alfonso", false)),
                "media_task",
                json!({"task_id":id})
            )
            .await
            .0
            .as_deref(),
            Some("task_not_found")
        );
    }

    #[tokio::test]
    async fn local_calls_skip_verdict_and_remote_disabled_or_unpriced_calls_make_no_task() {
        let mut f = Fixture::new(true, false, false, vec![]);
        let mut config = Config::default();
        config.privacy.insert(
            Kind::Image,
            cortexkit_role_media::bias::PrivacyRule::new(
                cortexkit_role_media::bias::MediaPrivacy::LocalOnly,
                false,
            ),
        );
        f.handler = f.handler_for(config);
        let (error, reply) = f.image().await;
        assert_eq!(error, None);
        assert_eq!(reply["status"], "accepted");
        let id = reply["task_id"].as_str().unwrap();
        let (_, row) = f.head("media_task", json!({"task_id":id})).await;
        assert!(!row.as_object().unwrap().contains_key("est_cost_nanos"));
        assert!(!row.as_object().unwrap().contains_key("max_cost_nanos"));
        assert_eq!(record(&f.fake.store, id).unwrap()["priced"], false);
        assert_eq!(
            f.events(),
            [
                "catalog",
                "bind:striatum",
                "route.media_choices",
                "bind:prefrontal",
                "awaited_work.sync",
                "awaited_work.open"
            ]
        );
        for (enabled, priced, code) in [
            (true, false, "price_unknown"),
            (false, true, "spend_check_unavailable"),
        ] {
            let f = Fixture::new(false, enabled, priced, vec![]);
            assert_eq!(f.image().await.0.as_deref(), Some(code));
            assert_eq!(f.rows(), 0);
            assert_eq!(
                f.events(),
                ["catalog", "bind:striatum", "route.media_choices"]
            );
        }
    }

    #[tokio::test]
    async fn closed_transcription_and_invalid_fields_never_spend() {
        let f = Fixture::new(false, true, true, vec![]);
        assert_eq!(
            f.head(
                "transcribe_audio",
                json!({"provider":PROVIDER,"model":MODEL,"artifact_id":"fixture-artifact"})
            )
            .await
            .0
            .as_deref(),
            Some("route_unavailable")
        );
        assert!(f.events().is_empty());
        let mut args = image_args();
        args["size"] = json!("512x512");
        let (error, detail) = f.head("generate_image", args).await;
        assert_eq!(error.as_deref(), Some("invalid_params"));
        assert_eq!(detail["field"], "size");
        let mut args = image_args();
        args["provider"] = json!("different");
        assert_eq!(
            f.head("generate_image", args).await.0.as_deref(),
            Some("engine_unavailable")
        );
        assert_eq!(f.rows(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stack_pending_still_refuses_and_stack_unanswered_still_proceeds_unchecked() {
        let f = Fixture::new(
            false,
            true,
            true,
            vec![
                pending("stack-card").into(),
                pending("tool-card").into(),
                Reply::Withheld,
                Reply::Withheld,
            ],
        );
        let stack =
            || VerdictRequest::new("stack-request", cortexkit_role_budget::Kind::Media, 250);
        assert_eq!(
            f.budget
                .check(stack())
                .await
                .unwrap_err()
                .card_id
                .as_deref(),
            Some("stack-card")
        );
        assert_eq!(f.image().await.1["status"], "waiting_approval");
        assert_eq!(
            f.budget.check(stack()).await.unwrap(),
            Approval::Unavailable
        );
        assert_eq!(
            f.image().await.0.as_deref(),
            Some("spend_check_unavailable")
        );
    }
}

#[cfg(test)]
mod logging_tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[cfg(feature = "test-fakes")]
    #[tokio::test]
    async fn vault_refusal_logs_classifier_but_outbound_frame_has_no_vault_kind() {
        use crate::{
            peers::fake::{RecordingVault, VaultReply},
            vault::{ScopedVault, VaultService},
        };
        use cortexkit_claustrum_client::CredentialErrorClass;
        use tracing::instrument::WithSubscriber;

        let source = Arc::new(RecordingVault::new());
        source.script(
            "invented-refused-credential",
            vec![VaultReply::Error(CredentialErrorClass::AuthRequired)],
        );
        let vault = ScopedVault::new(source);
        let capture = crate::logging::tests::Capture::default();
        let refusal = vault
            .get_scoped("invented-refused-credential")
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .unwrap_err();
        let events = capture.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["vault_kind"], "credential_auth_required");
        assert_eq!(events[0]["credential_id"], "invented-refused-credential");
        assert_eq!(events[0]["provider"], "unknown");
        assert!(!format!("{events:?}").contains("scripted credential refusal"));

        let log = crate::logging::RequestLog::new(
            "realtime.token",
            "reserved:invented-reader",
            &Value::Null,
        );
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = outcome(&log, Err(refusal))
        else {
            panic!("vault refusal must be an outbound error frame");
        };
        assert_eq!(code, "credential_unavailable");
        assert_eq!(
            message,
            "Credential invented-refused-credential is unavailable"
        );
        assert_eq!(detail, json!({"class":"permanent"}));
        assert!(detail.get("vault_kind").is_none());
    }

    #[test]
    fn refusal_log_contains_codes_and_ids_not_secret_fields() {
        if !crate::logging::tests::in_fresh_process(&format!(
            "{}::refusal_log_contains_codes_and_ids_not_secret_fields",
            module_path!().split_once("::").unwrap().1
        )) {
            return;
        }
        let capture = crate::logging::tests::Capture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::set_global_default(subscriber).unwrap();
        let params = json!({"job_id":"invented-job", "call_id":"invented-call", "agent_id":"invented-agent",
            "decision_id":"invented-decision", "provider":"fixture", "model":"invented-model",
            "key":"private key marker", "client_secret":"private client marker",
            "token_ref":"private token marker", "connect_url":"https://example.invalid/?key=private-query-marker",
            "audio":"private audio marker", "text":"private transcript marker",
            "prompt":"private prompt marker", "context_pack":{"persona":"private context marker"}});
        let log = crate::logging::RequestLog::new(
            "realtime.call_started",
            "reserved:invented-reader",
            &params,
        );
        let mut refusal = invalid("token_ref");
        refusal.message = "private vendor message marker".into();
        refusal
            .detail
            .members
            .insert("untrusted".into(), params.clone());
        refusal
            .detail
            .members
            .insert("routing_code".into(), json!("account_hold"));
        {
            assert!(matches!(
                outcome(&log, Ok(json!({}))),
                HandlerOutcome::Response(_)
            ));
            assert!(capture.0.lock().unwrap().is_empty(), "success must not log");
            let _ = outcome(&log, Err(refusal));
        }
        let events = capture.0.lock().unwrap();
        assert_eq!(events.len(), 1, "one refusal log per reply");
        let fields = &events[0];
        for (field, expected) in [
            ("operation", "realtime.call_started"),
            ("principal", "reserved:invented-reader"),
            ("code", "invalid_params"),
            ("job_id", "invented-job"),
            ("call_id", "invented-call"),
            ("agent_id", "invented-agent"),
            ("decision_id", "invented-decision"),
            ("provider", "fixture"),
            ("model", "invented-model"),
            ("level", "INFO"),
            ("routing_code", "account_hold"),
        ] {
            assert_eq!(
                fields.get(field).map(String::as_str),
                Some(expected),
                "{field}"
            );
        }
        assert!(!format!("{events:?}").contains("private"));
        for forbidden in [
            "key",
            "client_secret",
            "token_ref",
            "connect_url",
            "audio",
            "text",
            "prompt",
            "context_pack",
            "untrusted",
        ] {
            assert!(!fields.contains_key(forbidden), "must not log {forbidden}");
        }
    }
}
