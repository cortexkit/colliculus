use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::Duration,
};

use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    context::{ContextService, CONTEXT_READERS},
    jobs::JobService,
    objects::{ObjectService, UploadAppendHead},
    usage::UsageService,
};
use cortexkit_role_media::{
    bias::{ContextAnswer, ContextRequest, MediaPrivacy, PrivacyRule, UnchangedPack},
    describe::{Engine, Kind},
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    realtime::{WatchEvent, WatchType},
    streams::{Segment, StreamAnswer, StreamFailure},
    usage::{UsageDevice, UsagePurpose},
    MESSAGE_MAX,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{
    BindDecision, HandlerOutcome, HealthAnswer, HealthReport, HealthStatus, ModuleHandler,
    RequestCtx, RouteBindRequest, RouteHandle,
};
use subc_protocol::{
    call_mode::CallMode,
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
use crate::peers::{bus::wakes::Wake, local_speech::LocalSpeech, RoutingPeer};
use crate::{
    causes::{self, Context, Progress, Work},
    config::VoiceMessageOrder,
    describe::EngineCatalog,
};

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
/// How often the driver of the media tasks looks at the clock at least.
const MEDIA_LOOK_MS: u64 = 60_000;
/// A clock that goes back by more than this was set, not corrected a little.
const CLOCK_STEP_MS: u64 = 60_000;

#[derive(Clone)]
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
    call_model: String,
    publisher: OnceLock<Arc<super::LivePublisher>>,
    image_tools_enabled: bool,
    media_tools: OnceLock<Arc<MediaTools>>,
    ready: AtomicBool,
    recovery_started: AtomicBool,
    started_ms: u64,
    /// What goes on in the background after a start, until it is done.
    background: Mutex<Vec<tokio::task::AbortHandle>>,
    principals: Mutex<HashMap<RouteHandle, Caller>>,
    orchestrator_catalog: OnceLock<Arc<dyn CapabilityDirectory>>,
    realtime_lane: crate::realtime::Lane,
    token_checks: Arc<dyn crate::realtime::TokenChecks>,
    catalog: EngineCatalog,
    sets: OnceLock<Arc<super::EngineSets>>,
    local_speech: OnceLock<Arc<LocalSpeech>>,
    bus: OnceLock<Arc<crate::peers::bus::BusSession>>,
    changed: tokio::sync::Notify,
    media_changed: tokio::sync::Notify,
    #[cfg(feature = "operator-eval")]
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
    /// How the daemon says the route was opened: by a session, a code program or
    /// an automation. A request body can't change it.
    call_mode: CallMode,
}

/// Management operations a code program or an automation may call. Both only read
/// what the module declares. Everything else acts for the apps or a chat, and an
/// automation or a program must never pass for either. The manifest lists the
/// same names, so an automation can be checked before it's installed.
pub(super) const PROGRAM_OPERATIONS: &[&str] = &["role.describe", "colliculus.unpriced_engines"];

fn check_management_mode(mode: &CallMode, op: &str) -> Result<(), Refusal> {
    let admitted = match mode {
        CallMode::Classic => true,
        CallMode::Codemode | CallMode::Flow => PROGRAM_OPERATIONS.contains(&op),
        // A newer daemon's mode may stand for a caller this build knows nothing about.
        CallMode::Unknown(_) => false,
    };
    if admitted {
        return Ok(());
    }
    Err(Refusal::new(
        "not_admitted".into(),
        "This operation can't be called from an automation or a code program.".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    ))
}

fn is_live_dictation(op: &str) -> bool {
    matches!(op, "media.stream_transcribe" | "media.stream_audio")
}

fn check_dictation_caller(
    principal: &str,
    scope: Option<&ScopeStamp>,
    desktop_app: bool,
    mode: &CallMode,
) -> Result<(), Refusal> {
    crate::realtime::check_local(principal, scope)?;
    // A module carrying a session scope is acting for that session, not itself.
    if scope.is_none()
        && matches!(mode, CallMode::Classic)
        && (desktop_app || principal.starts_with("reserved:"))
    {
        return Ok(());
    }
    Err(Refusal::new(
        "not_admitted".into(),
        "Only Alfonso and CortexKit's own modules can use live dictation.".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    ))
}

pub use colliculus_core::context::DESKTOP_APP_READER;
const DESKTOP_APP: &str = "alfonso-desktop";

fn app_reader(principal: &str, desktop_app: bool) -> &str {
    if desktop_app {
        DESKTOP_APP_READER
    } else {
        principal
    }
}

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

    /// Tells live calls about a turn, a board or memories. It never waits, so the
    /// event that brought the news can be confirmed at once.
    pub(crate) fn call_wake(&self, wake: &Wake) {
        if let Some(calls) = &self.0.services.calls {
            calls.bus_wake(wake);
        }
    }

    /// Reads again what a catalog event announced and returns once the answers
    /// are saved or have failed. Every read has its own time limit.
    pub(crate) async fn catalog_wake(&self, wake: &Wake) {
        let Some(sets) = self.0.sets.get() else {
            return;
        };
        match wake {
            Wake::Catalog => sets.refresh_from_bus().await,
            Wake::CatalogTrust => sets.trust_from_bus().await,
            Wake::Board { .. } | Wake::Memory | Wake::Turn(_) | Wake::LocalModels => {}
        }
    }

    /// Has the models of the Local AI Engine looked up again. It never waits.
    pub(crate) fn local_models_wake(&self) {
        if let Some(sets) = self.0.sets.get() {
            sets.look_at_local_models();
        }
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
            started_ms: services.clock.now_ms(),
            services,
            call_model: crate::config::DEFAULT_CALL_MODEL.into(),
            publisher: OnceLock::new(),
            image_tools_enabled: super::IMAGE_TOOLS_ENABLED,
            media_tools: OnceLock::new(),
            ready: AtomicBool::new(false),
            recovery_started: AtomicBool::new(false),
            background: Mutex::default(),
            principals: Mutex::default(),
            orchestrator_catalog: OnceLock::new(),
            realtime_lane,
            token_checks,
            catalog,
            sets: OnceLock::new(),
            local_speech: OnceLock::new(),
            bus: OnceLock::new(),
            changed: tokio::sync::Notify::new(),
            media_changed: tokio::sync::Notify::new(),
            #[cfg(feature = "operator-eval")]
            evaluator: crate::eval::Evaluator::default(),
        }))
    }

    pub(super) fn with_call_model(mut self, call_model: String) -> Self {
        Arc::get_mut(&mut self.0).expect("new handler").call_model = call_model;
        self
    }

    pub fn with_engine_sets(self, sets: Arc<super::EngineSets>) -> Self {
        assert!(
            self.0.sets.set(sets).is_ok(),
            "engine sets already attached"
        );
        self
    }

    pub fn with_local_speech(self, speech: Arc<LocalSpeech>) -> Self {
        assert!(
            self.0.local_speech.set(speech).is_ok(),
            "local speech already attached"
        );
        self
    }

    async fn context_for_agent(
        &self,
        reader: &str,
        mut request: ContextRequest,
    ) -> Result<Value, Refusal> {
        let context = &self.0.services.context;
        let Some(order) = self.0.local_speech.get().and_then(|speech| speech.order()) else {
            return encode(context.for_agent(reader, request).await?);
        };
        // The core pack can be reused across changes to this live setting. Compare
        // versions at the wire boundary, where the complete reply is known.
        let requested = request.if_version.take();
        let pack = context.for_agent(reader, request).await?;
        let base_version = match &pack {
            ContextAnswer::Bias(pack) => &pack.version,
            ContextAnswer::Front(pack) => &pack.version,
            _ => return Err(internal_error("expected a full context pack")),
        };
        let order = match order {
            VoiceMessageOrder::LocalFirst => "local_first",
            VoiceMessageOrder::OnlineFirst => "online_first",
        };
        let version_input = format!("{base_version}:{order}");
        let version = format!("{:x}", Sha256::digest(version_input.as_bytes()));
        if requested.as_ref() == Some(&version) {
            return encode(ContextAnswer::Unchanged(UnchangedPack::new(true, version)));
        }
        // The typed privacy rule has no order field, so add it to the encoded pack.
        let mut reply = encode(pack)?;
        reply["version"] = json!(version);
        let transcribe = &mut reply["privacy"]["transcribe"];
        if transcribe.is_null() {
            *transcribe = encode(PrivacyRule::new(MediaPrivacy::LocalOnly, false))?;
        }
        transcribe["order"] = json!(order);
        if serde_json::to_vec(&reply)
            .map_err(|_| internal_error("could not measure context pack"))?
            .len()
            > MESSAGE_MAX
        {
            return Err(Refusal::new(
                "pack_too_large".into(),
                "The context pack does not fit in one message.".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            ));
        }
        Ok(reply)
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

    fn next_call_timer(&self) -> Result<Option<u64>, Refusal> {
        self.0
            .services
            .calls
            .as_ref()
            .map_or(Ok(None), |calls| calls.next_timer_ms())
    }

    async fn fire_call_timer(&self, now: u64) -> Result<(), Refusal> {
        match &self.0.services.calls {
            Some(calls) => calls.fire_timer(now).await,
            None => Ok(()),
        }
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

    /// Test fakes admit one named orchestrator through the production capability check.
    #[cfg(feature = "test-fakes")]
    pub fn with_test_orchestrator(self, module_id: &'static str) -> Self {
        struct Catalog(&'static str);

        #[async_trait]
        impl CapabilityDirectory for Catalog {
            async fn modules(
                &self,
                capability: &str,
            ) -> Result<Vec<String>, crate::peers::PeerError> {
                assert_eq!(capability, HEAD_CAPABILITY);
                Ok(vec![self.0.to_owned()])
            }
        }

        self.with_orchestrator_catalog(Arc::new(Catalog(module_id)))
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

    pub(super) async fn recover_managed(
        &self,
        handle: subc_client_rs::ModuleHandle,
        publisher: &Arc<super::LivePublisher>,
        bootstrap_catalog: &EngineCatalog,
    ) -> Result<(), Refusal> {
        self.set_module_handle(handle);
        self.recover().await?;
        publisher
            .activate_call_model(&self.0.call_model, bootstrap_catalog)
            .await;
        let _ = self.0.publisher.set(publisher.clone());
        Ok(())
    }

    /// Failed startup never enters the normal shutdown path. Stop realtime
    /// recovery workers that could otherwise keep settling earlier calls.
    pub(super) async fn abort_realtime_recovery(&self) {
        let services = &self.0.services;
        tokio::join!(
            async {
                if let Some(streams) = &services.streams {
                    streams.shutdown().await;
                }
            },
            async {
                if let Some(calls) = &services.calls {
                    calls.shutdown().await;
                }
            },
        );
    }

    /// Why AI Model Routing doesn't know the chosen call model yet. Until then it
    /// would send every call to another model than the chosen one.
    fn unannounced_call_model(&self) -> Option<&'static str> {
        self.0.publisher.get()?.unannounced_call_model()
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
        let (catalog, voice_message_model) = match self.0.sets.get() {
            Some(sets) => sets.declared_routing()?,
            None => (self.0.catalog.clone(), None),
        };
        super::manifest::manifest_for(
            &catalog,
            self.0.image_tools_enabled,
            &self.0.call_model,
            voice_message_model,
        )
    }

    fn catalog(&self) -> Result<EngineCatalog, Refusal> {
        match self.0.sets.get() {
            Some(sets) => sets.declared_catalog(),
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

    /// A test's tool-provider request enters the same dispatcher as an SDK call
    /// on the tool route.
    #[cfg(feature = "test-fakes")]
    pub async fn tool_request_as(&self, principal: &str, body: &[u8]) -> HandlerOutcome {
        let caller = Caller {
            principal: principal.into(),
            scope: None,
            tool_route: true,
            desktop_app: false,
            call_mode: CallMode::Classic,
        };
        let cancelled = image_tool::Cancel::new(std::future::pending());
        tool_request(self, &caller, body, true, cancelled).await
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
        let request = serde_json::from_slice::<Request>(body);
        let log = match &request {
            Ok(request) => self.request_log(principal, request),
            Err(_) => crate::logging::RequestLog::new("unknown", principal, &Value::Null),
        };
        if !self.0.ready.load(Ordering::Acquire) {
            return outcome(
                &log,
                Err(internal_error("startup recovery has not completed")),
            );
        }
        let result = match request {
            Ok(Request { method, params }) => {
                self.dispatch_scoped(principal, scope, desktop_app, &method, params, None)
                    .await
            }
            Err(_) => Err(invalid("request")),
        };
        outcome(&log, result)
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
        if !log.model.is_empty() {
            self.describe_engine_log(&mut log);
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

    /// Every request passes here, so the declared engines are read in place
    /// instead of being copied into a catalog.
    fn describe_engine_log(&self, log: &mut crate::logging::RequestLog) {
        let Some(sets) = self.0.sets.get() else {
            let engines = &self.0.catalog.facts.engines;
            log.describe_engine(engines.iter().map(|engine| (engine, &engine.provider)));
            return;
        };
        let declared = sets.declared();
        let Ok(declared) = declared.read() else {
            return;
        };
        log.describe_engine(
            declared
                .iter()
                .map(|binding| (&binding.engine, &binding.account_provider)),
        );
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
        let Some(tools) = self.0.media_tools.get() else {
            return Ok(());
        };
        let mut work = tools.timer();
        let mut last = 0;
        loop {
            // Both remember a signal that comes before they are waited for, so
            // nothing that changes after the look below is missed.
            let changed = self.0.media_changed.notified();
            let ended = tools.job_ended();
            let now = self.0.services.clock.now_ms();
            if now.saturating_add(CLOCK_STEP_MS) < last {
                tools
                    .look_at_all()
                    .map_err(|code| internal_error(code.message()))?;
            }
            last = now;
            let due = work
                .schedule(now)
                .await
                .map_err(|code| internal_error(code.message()))?;
            // Sleeping doesn't count the time in which the computer itself slept,
            // and doesn't notice a clock that is set. So look at the clock often.
            let wait = due.map_or(MEDIA_LOOK_MS, |due| {
                due.saturating_sub(now).min(MEDIA_LOOK_MS)
            });
            let timer = tokio::time::sleep(std::time::Duration::from_millis(wait));
            tokio::select! {
                result = work.complete(), if work.has_work() => {
                    result.map_err(|code| internal_error(code.message()))?;
                }
                _ = changed => {},
                _ = ended => {},
                _ = timer => {},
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
                services.usage.next_timer_ms().await?.map(|due| (due, 3)),
                self.next_call_timer()?.map(|due| (due, 4)),
            ]
            .into_iter()
            .flatten()
            .min();
            let now = services.clock.now_ms();
            if let Some((_, owner)) = next.filter(|(due, _)| *due <= now) {
                match owner {
                    0 => services.routing.fire_timer(now).await?,
                    1 => services.jobs.fire_timer(now).await?,
                    2 => services.objects.fire_timer(now).await?,
                    3 => services.usage.fire_timer(now).await?,
                    _ => self.fire_call_timer(now).await?,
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
                services.usage.next_timer_ms().await?.map(|t| (t, 4)),
                self.next_call_timer()?.map(|t| (t, 5)),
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
                3 => self.fire_media_timer(now).await?,
                4 => services.usage.fire_timer(now).await?,
                _ => self.fire_call_timer(now).await?,
            }
            self.settle().await?;
        }
        advance_by(target.saturating_sub(services.clock.now_ms()));
        Ok(())
    }

    /// Every owner is drained, even if another owner's shutdown reports a failure.
    pub async fn shutdown(&self) -> Result<(), Refusal> {
        self.0.ready.store(false, Ordering::Release);
        self.stop_background();
        let services = &self.0.services;
        #[cfg(feature = "operator-eval")]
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
    /// describe is learned in the background, and what routing still has to hear
    /// of the last process is saved and sent in the background too.
    pub async fn recover(&self) -> Result<(), Refusal> {
        if self.0.recovery_started.swap(true, Ordering::AcqRel) {
            return Err(internal_error("recovery already started"));
        }
        self.learn_routing_in_background();
        let recovered = self.recover_locally().await;
        if recovered.is_err() {
            self.stop_background();
        } else {
            self.report_in_background();
        }
        recovered
    }

    fn stop_background(&self) {
        for task in self.0.background.lock().unwrap().drain(..) {
            task.abort();
        }
    }

    /// Tells routing how the jobs of the last process ended. When routing is slow,
    /// each report can take seconds, and nobody has to wait for that.
    fn report_in_background(&self) {
        let routing = self.0.services.routing.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = routing.settle().await {
                tracing::warn!(code = %error.code, "routing did not get every report after the start");
            }
        });
        self.0.background.lock().unwrap().push(task.abort_handle());
    }

    async fn recover_locally(&self) -> Result<(), Refusal> {
        let services = &self.0.services;
        // Mark interrupted running jobs failed before usage inserts missing records
        // for attempts whose start was persisted before shutdown.
        services.jobs.startup().await?;
        services.usage.startup().await?;
        crate::realtime::recover(services.streams.as_deref(), services.calls.as_ref()).await?;
        // Saves which admissions routing still has to be told about. After the
        // start they are reported, and timers run again for the queued jobs.
        services.routing.startup().await?;
        // Expired files are removed from here on. The jobs' startup above has
        // already kept those that unfinished media tasks still have to deliver.
        services.objects.startup().await?;
        if let Some(tools) = self.0.media_tools.get() {
            tools.recover().await?;
        }
        // Last, so that a stop before this repeats what jobs and media tasks do
        // on an older copy of the store.
        services.usage.recovery_finished().await?;
        self.0.ready.store(true, Ordering::Release);
        tracing::info!("startup recovery complete");
        Ok(())
    }

    /// Asks routing for its describe until it answers. The routing peer keeps
    /// the answer and its own refresh keeps it current from then on. The task
    /// holds only a weak reference, so it ends with the handler.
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
                    Ok(_) => {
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
        self.0.background.lock().unwrap().push(task.abort_handle());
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
        if is_live_dictation(op) {
            check_dictation_caller(principal, scope, desktop_app, &CallMode::Classic)?;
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
            "realtime.tool_call" => encode(
                services
                    .calls
                    .as_ref()
                    .ok_or_else(|| crate::realtime::permanent("unknown_call"))?
                    .gemini_tool_call(principal, decode(params)?)
                    .await?,
            ),
            "realtime.call_report" => encode(
                services
                    .calls
                    .as_ref()
                    .ok_or_else(|| crate::realtime::permanent("unknown_call"))?
                    .gemini_call_report(principal, decode(params)?)?,
            ),
            "realtime.watch" => {
                let watch = self.open_watch(principal, decode(params)?)?;
                encode(Self::watch_answer(&watch, watch.initial.clone()))
            }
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
                let agent =
                    crate::realtime::check_token(self.0.token_checks.as_ref(), principal, &request)
                        .await?;
                check_id(&request.call_id, "call_id")?;
                if request.decision_id.is_empty() {
                    return Err(invalid("decision_id"));
                }
                if let Some(reason) = self.unannounced_call_model() {
                    return Err(super::sets::call_model_refusal(reason));
                }
                if let Some(calls) = &services.calls {
                    let input = crate::realtime::TokenInput {
                        request,
                        agent,
                        lane: self.0.realtime_lane.clone(),
                        device: usage_device(scope),
                        attribution: crate::budget::attribution(scope),
                        ttl_ms: self.0.catalog.facts.token_max_ttl_ms,
                        caller: None,
                    };
                    encode(calls.token_from_route(principal, input).await?)
                } else {
                    let _permit = self.0.realtime_lane.acquire()?;
                    Err(crate::realtime::unsupported())
                }
            }
            #[cfg(feature = "operator-eval")]
            "colliculus.eval_start" | "colliculus.eval_status" => {
                // `direct` is any program of this user that can read the daemon's
                // connection key. It doesn't prove that a person asks. Modules and
                // other devices never get at files by way of a path they name.
                if principal != "direct" {
                    return Err(crate::eval::refusal("not_allowed"));
                }
                if op == "colliculus.eval_status" {
                    let request: crate::eval::StatusRequestEval = decode(params)?;
                    encode(self.0.evaluator.status(&request.run_id)?)
                } else {
                    // An evaluation runs on cloud engines only.
                    services.jobs.check_privacy(&Kind::Transcribe, false)?;
                    // The peer answers from the describe it holds, and asks
                    // routing when it holds none: an unknown group list must
                    // not read as routing lacking a group.
                    if !services
                        .routing
                        .role_describe()
                        .await?
                        .serves("engine_evals")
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
                                .filter(|engine| !engine.local && engine.kind == Kind::Transcribe)
                                .cloned()
                                .collect(),
                        },
                    )?;
                    encode(serde_json::json!({"run_id":run_id}))
                }
            }
            "role.describe" => self
                .catalog()?
                .declaration()
                .map_err(|_| internal_error("describe encoding")),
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
            "colliculus.engines" => {
                // Availability reveals which providers have usable keys, so
                // admit only the same app readers that get spelling hints.
                if !CONTEXT_READERS.contains(&app_reader(principal, desktop_app)) {
                    return Err(Refusal::new(
                        "not_admitted".into(),
                        "Only Alfonso and paired devices can read which models are available."
                            .into(),
                        RefusalDetail::new(RefusalClass::Permanent),
                    ));
                }
                if params.as_object().is_none_or(|members| !members.is_empty()) {
                    return Err(invalid("params"));
                }
                let sets = self
                    .0
                    .sets
                    .get()
                    .ok_or_else(|| internal_error("engine availability unavailable"))?;
                encode(sets.availability()?)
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
            "media.submit" => {
                return self
                    .submit_from_request(
                        principal,
                        scope,
                        desktop_app,
                        params,
                        std::future::pending(),
                    )
                    .await;
            }
            "media.prepare" => {
                let request: PrepareRequest = decode(params)?;
                // Nobody waits for the model or could act on a refusal, so a kind or a
                // model that isn't here gets the same answer.
                if let Some(speech) = self.0.local_speech.get() {
                    if request.kind == Kind::Transcribe {
                        let only_local = services
                            .jobs
                            .check_privacy(&Kind::Transcribe, false)
                            .is_err();
                        speech.prepare(request.model.as_deref(), only_local);
                    }
                }
                Ok(json!({}))
            }
            "media.status" => {
                let status = services
                    .jobs
                    .status_with_context(principal, decode(params)?)
                    .await?;
                let mut answer = status.answer;
                if let Some(failure) = &answer.failure {
                    let progress = if colliculus_core::jobs::is_unsent(failure)
                        || colliculus_core::jobs::is_not_started(failure)
                    {
                        Progress::NotSent
                    } else if status.attempt_started {
                        Progress::Attempted
                    } else {
                        Progress::Unspecified
                    };
                    answer.causes = failure_causes(
                        failure,
                        Context {
                            kind: status.kind,
                            provider: status.provider.as_deref(),
                            model: status.model.as_deref(),
                            work: Some(Work::Job),
                            progress,
                            ..Context::default()
                        },
                    );
                }
                encode(answer)
            }
            "media.result" => call!(jobs, result),
            "media.cancel" => call!(jobs, cancel),
            // The desktop app reads name lists under its own reader entry, not
            // as `direct`, so a reader list naming it admits no other local
            // operator connection.
            "context.for_agent" => {
                let reader = app_reader(principal, desktop_app);
                self.context_for_agent(reader, decode(params)?).await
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

    pub(crate) async fn submit_from_request(
        &self,
        principal: &str,
        scope: Option<&ScopeStamp>,
        desktop_app: bool,
        params: Value,
        disconnected: impl std::future::Future<Output = ()>,
    ) -> Result<Value, Refusal> {
        let request: cortexkit_role_media::jobs::SubmitRequest = decode(params)?;
        let device_app = scope
            .filter(|scope| scope.kind == ScopeKind::Federated)
            .and_then(|scope| scope.attributes.federated.as_ref())
            .is_some_and(|facts| {
                matches!(
                    facts.peer_class,
                    FederatedPeerClass::App
                        | FederatedPeerClass::Phone
                        | FederatedPeerClass::Computer
                )
            });
        let purpose = (request.kind == Kind::Transcribe && (desktop_app || device_app))
            .then_some(UsagePurpose::VoiceMessage);
        let caller = colliculus_core::usage::caller_attribution(None, usage_device(scope), purpose);
        let (connected, connection) = tokio::sync::watch::channel(());
        let mut attribution = crate::budget::attribution(scope);
        attribution.caller = Some(connection);
        let (kind, model) = (request.kind.clone(), request.model.clone());
        let submit =
            self.0
                .services
                .jobs
                .submit_from_route(principal, request, caller, attribution);
        tokio::pin!(submit);
        // Only the initial spending check may stop when the caller leaves.
        // Finish the rest of the submit so any account permission is used or returned.
        let answer = tokio::select! {
            biased;
            _ = disconnected => {
                drop(connected);
                submit.await
            }
            result = &mut submit => result,
        }
        .map_err(|mut refusal| {
            let detail = &refusal.detail.members;
            if refusal.code == "unsupported"
                && detail.get("field").and_then(Value::as_str) == Some("model")
                && !detail.contains_key("reason")
            {
                if let Some((
                    provider,
                    reason @ (crate::vault::CREDENTIAL_UNAVAILABLE_REASON
                    | "credential_scope_mismatch"
                    | "keys_unread"),
                )) = self
                    .0
                    .sets
                    .get()
                    .and_then(|sets| sets.unoffered_reason(&kind, &model, None))
                {
                    crate::vault::add_unavailable_reason(&mut refusal, provider, reason);
                }
            }
            refusal
        })?;
        self.0.changed.notify_one();
        encode(answer)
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
            streams.open(
                principal,
                request,
                &self.0.realtime_lane,
                crate::budget::attribution(scope),
            )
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

    /// Builds the same outgoing event for a live subscription and a replay.
    pub fn watch_answer(watch: &crate::realtime::CallWatch, mut event: WatchEvent) -> WatchEvent {
        if event.event_type == WatchType::Ended {
            event.causes = event.failure.as_ref().and_then(|failure| {
                failure_causes(
                    failure,
                    Context {
                        kind: Some(Kind::Realtime),
                        provider: Some(&watch.provider),
                        model: Some(&watch.model),
                        work: Some(Work::Call),
                        progress: Progress::Running,
                        ..Context::default()
                    },
                )
            });
        }
        event
    }

    pub(crate) fn stream_failure_answer(
        segments: Vec<Segment>,
        failure: Failure,
        engine: &Engine,
        progress: Progress,
    ) -> StreamAnswer {
        let causes = failure_causes(
            &failure,
            Context {
                kind: Some(Kind::StreamTranscribe),
                provider: Some(&engine.provider),
                model: Some(&engine.model),
                work: Some(Work::Dictation),
                progress,
                ..Context::default()
            },
        );
        let mut answer = StreamFailure::new(segments, failure);
        answer.causes = causes;
        StreamAnswer::Failure(answer)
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
/// Says that a recording will probably come soon.
#[derive(serde::Deserialize)]
struct PrepareRequest {
    kind: Kind,
    #[serde(default)]
    model: Option<String>,
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Refusal> {
    serde_json::from_value(value).map_err(|_| invalid("params"))
}
fn encode(value: impl Serialize) -> Result<Value, Refusal> {
    serde_json::to_value(value).map_err(|_| internal_error("answer encoding"))
}

fn failure_causes(failure: &Failure, context: Context<'_>) -> Option<Value> {
    causes::for_failure(failure, context).map(|causes| json!(causes))
}

fn refusal_context(log: &crate::logging::RequestLog) -> Context<'_> {
    let (kind, work, progress) = match log.operation.as_str() {
        // A job is dispatched by the worker after it has been accepted, not by submit.
        "media.submit" => (
            Some(Kind::new(&log.requested_kind)),
            Some(Work::Job),
            Progress::NotSent,
        ),
        "media.stream_transcribe" | "media.stream_audio" => (
            Some(Kind::StreamTranscribe),
            Some(Work::Dictation),
            Progress::Unspecified,
        ),
        operation if operation.starts_with("realtime.") => (
            Some(Kind::Realtime),
            Some(Work::Call),
            Progress::Unspecified,
        ),
        _ => (None, None, Progress::Unspecified),
    };
    // The log can also carry unverified request members or an engine of a
    // different kind. Only use the declared engine of the requested kind.
    let declared_engine = matches!(
        log.operation.as_str(),
        "media.submit" | "media.stream_transcribe" | "realtime.token"
    ) && kind
        .as_ref()
        .is_some_and(|kind| kind.as_str() == log.engine_kind);
    let fonso = matches!(
        log.operation.as_str(),
        "realtime.token" | "context.for_agent"
    )
    .then_some(log.agent_id.as_str())
    .filter(|id| cortexkit_role_media::check_caller_id(id, "agent_id").is_ok());
    Context {
        kind,
        provider: declared_engine.then_some(log.provider.as_str()),
        model: declared_engine.then_some(log.model.as_str()),
        fonso,
        work,
        progress,
    }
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
            let causes = crate::causes::for_refusal(&refusal, refusal_context(log));
            let detail = serde_json::to_value(refusal.detail).unwrap_or(Value::Null);
            HandlerOutcome::ErrorWithDetail {
                code: refusal.code,
                message: refusal.message,
                detail: match causes {
                    Some(causes) => causes.add_to_detail(Some(detail)),
                    None => detail,
                },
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
                    .chain(enabled.then_some(media_tools::NAME));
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
            name @ media_tools::NAME if enabled => {
                use cortexkit_role_tool_provider::call::{check_fork_call, ToolCallRequest};
                media_tools::catalog::check_mode(&caller.call_mode)?;
                let subject = Subject::admit(caller.scope.as_ref())?;
                let envelope: Value = serde_json::from_slice(body)
                    .map_err(|_| invalid_request("request", "expected a tool call"))?;
                let call: ToolCallRequest = serde_json::from_value(envelope.clone())
                    .map_err(|_| invalid_request("request", "expected a tool call"))?;
                media_tools::catalog::check_pin(&call)?;
                check_fork_call(&envelope, name, false, false)?;
                let tools = handler
                    .0
                    .media_tools
                    .get()
                    .ok_or(ToolCode::TaskUnavailable)?;
                let answer = tools.invoke(subject, request.arguments, &cancelled).await;
                // A refused request can leave a row to clean up on a timer too.
                handler.0.media_changed.notify_one();
                tool_reply(answer?)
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
        Err(error) => {
            tracing::info!(code = %error.code, "tool request refused");
            HandlerOutcome::ErrorWithDetail {
                code: error.code,
                message: error.message,
                detail: error.detail.unwrap_or(Value::Null),
            }
        }
    }
}

fn tool_reply(answer: impl Serialize) -> Result<Vec<u8>, ErrorBody> {
    serde_json::to_vec(&answer)
        .map_err(|_| ErrorBody::new("internal_error", "tool provider reply encoding failed"))
}

fn tool_catalog(args: Value, image_tools_enabled: bool) -> Result<Vec<u8>, ErrorBody> {
    use cortexkit_role_tool_provider::{
        catalog::{composition_digest, CatalogAnswer, CatalogRequest},
        errors::invalid_request,
    };
    use sha2::{Digest, Sha256};

    let request: CatalogRequest = serde_json::from_value(args)
        .map_err(|_| invalid_request("arguments", "expected catalog arguments"))?;
    let (tools, guides) = if image_tools_enabled {
        media_tools::catalog::select(request.preset.as_deref(), &request.params)?
    } else {
        (Vec::new(), Default::default())
    };
    let digest_bytes = if guides.is_empty() {
        tool_reply(&tools)?
    } else {
        tool_reply((&tools, &guides))?
    };
    let digest = format!("{:x}", Sha256::digest(digest_bytes));
    let mut answer = CatalogAnswer::new(digest.clone(), digest).with_tools(tools);
    if request.digest_only == Some(true) {
        return tool_reply(
            json!({"generation":answer.generation, "catalog_digest":answer.catalog_digest}),
        );
    }
    if !guides.is_empty() {
        answer = answer.with_capability_guides(guides);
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
            if is_live_dictation(&request.method) {
                check_dictation_caller(&caller.principal, caller.scope.as_ref(), caller.desktop_app, &caller.call_mode)?;
            } else {
                check_management_mode(&caller.call_mode, &request.method)?;
            }
            // Only tool calls may use this principal for jobs once it is reserved.
            // Decode the envelope first so malformed frames keep their normal error.
            if self.0.image_tools_enabled && caller.principal == colliculus_core::jobs::TOOL_PRINCIPAL {
                return Err(Refusal::new(
                    "not_admitted".into(),
                    "The Colliculus principal is reserved for tool jobs.".into(),
                    RefusalDetail::new(RefusalClass::Permanent),
                ));
            }
            if payload.is_none() {
                    if request.method == "media.stream_transcribe" {
                        let mut call = self.open_stream(&caller.principal, caller.scope.as_ref(), self.decode_stream_open(&caller.principal, request.params)?)?;
                        return loop {
                            tokio::select! {
                                // A cancellation comes first: events that keep
                                // coming would otherwise put it off.
                                biased;
                                _ = ctx.cancelled() => break Err(internal_error("stream caller closed")),
                                Some(event) = call.events.recv() => {
                                    ctx.emit(serde_json::to_vec(&event).map_err(|_| internal_error("stream event encoding"))?).await.map_err(|_| internal_error("stream caller closed"))?;
                                },
                                answer = &mut call.answer => break encode(answer.map_err(|_| internal_error("stream stopped"))??),
                            }
                        };
                    }
                    if request.method == "realtime.watch" {
                        let mut watch = self.open_watch(&caller.principal, decode(request.params)?)?;
                        let initial = Self::watch_answer(&watch, watch.initial.clone());
                        ctx.emit(serde_json::to_vec(&initial).map_err(|_| internal_error("watch encoding"))?).await.map_err(|_| internal_error("watch caller closed"))?;
                        if initial.event_type == WatchType::Ended { return Ok(json!({})); }
                        for event in std::mem::take(&mut watch.replay) {
                            let event = Self::watch_answer(&watch, event);
                            ctx.emit(serde_json::to_vec(&event).map_err(|_| internal_error("watch encoding"))?).await.map_err(|_| internal_error("watch caller closed"))?;
                            if event.event_type == WatchType::Ended { return Ok(json!({})); }
                        }
                        return loop {
                            tokio::select! {
                                event = watch.events.recv() => {
                                    let event = Self::watch_answer(&watch, event.map_err(|_| internal_error("watch ended"))?);
                                    ctx.emit(serde_json::to_vec(&event).map_err(|_| internal_error("watch encoding"))?).await.map_err(|_| internal_error("watch caller closed"))?;
                                    if event.event_type == WatchType::Ended { break Ok(json!({})); }
                                },
                                _ = ctx.cancelled() => break Ok(json!({})),
                            }
                        };
                    }
            }
            if request.method == "media.submit" && payload.is_none() {
                return self.submit_from_request(&caller.principal, caller.scope.as_ref(), caller.desktop_app, request.params, ctx.cancelled()).await;
            }
            let cancellable = request.method == "realtime.token";
            let dispatch = self.dispatch_scoped(
                &caller.principal,
                caller.scope.as_ref(),
                caller.desktop_app,
                &request.method,
                request.params,
                payload,
            );
            tokio::select! {
                biased;
                _ = ctx.cancelled(), if cancellable => Err(internal_error("caller closed")),
                result = dispatch => result,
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
            // Nothing says who this is. All such callers would share one name, and with
            // it each other's jobs.
            Some(Principal::Unverified) => {
                return BindDecision::reject("not_admitted", "caller principal is unverified")
            }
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
                call_mode: req.call_mode.clone(),
            },
        );
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.0.principals.lock().unwrap().remove(handle);
    }

    async fn health(&self) -> HealthReport {
        self.health_answer().await.into_parts().0
    }

    async fn health_answer(&self) -> HealthAnswer {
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
        let unannounced_call_model = self.unannounced_call_model();
        if let Some(code) = unannounced_call_model {
            detail.push_str(&format!(
                "; {code}: calls are refused until AI Model Routing knows the chosen call model"
            ));
        }
        detail.push_str(&format!(
            "; realtime lane in-use {} limit {}",
            self.0.realtime_lane.in_use(),
            self.0.realtime_lane.limit()
        ));
        // Together with the calls and dictation above, this is what a restart or an
        // update now would cut off.
        let jobs = self.0.services.jobs.health();
        detail.push_str(&format!(
            "; jobs waiting {} running {}",
            jobs.queued, jobs.running
        ));
        let mut orders_waiting_for_tracker = 0;
        if let Some(tools) = self.0.media_tools.get() {
            detail.push_str(&format!("; media orders open {}", tools.open_orders()));
            orders_waiting_for_tracker = tools.orders_waiting_for_tracker();
            if orders_waiting_for_tracker != 0 {
                detail.push_str(&format!(
                    "; orders_waiting_for_tracker {orders_waiting_for_tracker}"
                ));
            }
        }
        let sets = self.0.sets.get();
        let keys_unreadable = ready && sets.is_some_and(|sets| sets.inventory.unread());
        let snapshot = sets.and_then(|sets| sets.snapshot().ok());
        // Explain why engines are missing from the live declaration without
        // requiring an operator to inspect the store or logs.
        if let Some(snapshot) = &snapshot {
            detail.push_str(&format!("; {} engines declared", snapshot.runnable.len()));
            if let Some((engine, reason)) = &snapshot.voice_message_unavailable {
                detail.push_str(&format!(
                    "; The voice message model you picked isn't available: {engine} ({reason})"
                ));
            }
            for (engine, reason) in &snapshot.unavailable {
                detail.push_str(&format!("; {engine} unavailable: {reason}"));
            }
            if !snapshot.untried.is_empty() {
                detail.push_str(&format!("; not tried yet: {}", snapshot.untried.join(", ")));
            }
        }
        // Zero engines stays Ok: a machine whose vault holds no speech, image
        // or video provider key is a valid setup, and the detail already
        // names why each engine is missing.
        let (status, summary) = if !ready {
            let now = self.0.services.clock.now_ms();
            let waited = Duration::from_millis(now.saturating_sub(self.0.started_ms));
            (super::starting_status(waited), Some(super::STARTING))
        } else if bus_unreachable {
            (HealthStatus::Degraded, Some("Can't reach the message bus"))
        } else if unannounced_call_model.is_some() {
            (
                HealthStatus::Degraded,
                Some("Calls are off: the call model setting isn't applied yet"),
            )
        } else if keys_unreadable {
            // Local engines don't need the vault, so the module is still usable.
            (HealthStatus::Ok, Some("Can't read the saved keys"))
        } else if snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.engine_switched_off)
        {
            // Every other engine works, so nothing here needs attention.
            (HealthStatus::Ok, Some("An engine is switched off"))
        } else if orders_waiting_for_tracker != 0 {
            (HealthStatus::Ok, Some("Waiting for Spending Tracker"))
        } else {
            (HealthStatus::Ok, None)
        };
        let causes = causes::for_health(
            summary == Some(super::STARTING),
            bus_unreachable,
            unannounced_call_model,
            keys_unreadable,
            snapshot.iter().flat_map(|snapshot| &snapshot.switched_off),
        );
        HealthAnswer::new(HealthReport {
            status,
            detail: Some(detail),
            metrics: Some(serde_json::json!({
                "feed_witness_stale": self.0.services.usage.feed_witness_stale(),
                "bus_unreachable_age_ms": bus_unreachable_age_ms,
            })),
            summary: summary.map(str::to_owned),
        })
        .with_causes(causes)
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
        call_mode: CallMode::Classic,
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
            br#"{"name":"media","arguments":{"action":"generate","kind":"image","prompt":"A fox"}}"#.as_slice(),
            "unknown_operation",
        ),
        (
            br#"{"name":"media"}"#.as_slice(),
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
mod media_tool_tests;

#[cfg(test)]
mod refusal_wire_tests;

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
        assert_eq!(
            detail,
            json!({"class":"permanent","causes":[{"code":"keys_unreadable","group":"connection"}]})
        );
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
