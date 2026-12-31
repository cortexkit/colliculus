use crate::peers::{
    local_speech::{LocalSpeechPeer, Presence},
    voice_call_delivery::{self as call_delivery, CallDeliveryPeer},
    PeerError, PeerTransport, SubcPeerTransport,
};
use async_trait::async_trait;
use cortexkit_role_tool_display::NOTICE_RECORD_DISPLAY_CAPABILITY;
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{
    consumer::{CallOptions, ReverseRequestRegistry, SubcConsumer},
    CatalogEntry,
};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{
    sync::{watch, Notify},
    time::Instant,
};

/// Routing is whichever module declares this capability, never a module id.
/// The routing module has been renamed once already; finding it in the catalog
/// means a rename needs no colliculus change, and no call is spent opening a
/// route to an id that no longer serves.
const ROUTING_CAPABILITY: &str = "routing/v1";
pub(crate) const HEAD_CAPABILITY: &str = "agent-orchestrator/v1";
/// Names the Local AI Engine. It declares the media role too, but so does this module.
const LOCAL_AI_CAPABILITY: &str = "local-embed-rerank/v1";
/// The feed of catalog changes ends when the connection does, and an older daemon has
/// none.
const WATCH_RETRY: Duration = Duration::from_secs(30);

// The pinned SDK retries some route-open refusals internally until this budget
// runs out. Keep it short so a module that stopped serving (target_unavailable)
// hands control back in time to look routing up again within the call deadline.
pub(crate) const ROUTE_OPEN_BUDGET: Duration = Duration::from_millis(750);

/// Tells routing that Voice and Media passes over members that it doesn't know. Routing
/// adds causes to some details, such as that of a spending limit, only for such readers.
const READS_CAUSES: &str = "causes/v1";

fn route_options(mut options: CallOptions) -> CallOptions {
    options.route_retry_deadline = ROUTE_OPEN_BUDGET;
    options
}

fn declares(module: &CatalogEntry, capability: &str) -> bool {
    module.capabilities.as_ref().is_some_and(|capabilities| {
        capabilities
            .provides
            .iter()
            .any(|provided| provided == capability)
    })
}

/// Only modules whose launch nonce the daemon verified may receive privileged
/// peer calls; a capability declaration alone is not an authenticated provider.
/// The catalog also lists installed modules that are stopped or starting, and
/// those can't answer, so only running ones (or entries with no state, from a
/// daemon that lists only running modules) are candidates.
fn capability_providers(modules: Vec<CatalogEntry>, capability: &str) -> Vec<String> {
    modules
        .into_iter()
        .filter(|module| {
            module.is_running() && module.nonce_verified && declares(module, capability)
        })
        .map(|module| module.module_id)
        .collect()
}

#[async_trait]
pub(crate) trait CapabilityDirectory: Send + Sync {
    async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError>;

    /// `None` means the provider does not serve the required capability. Otherwise
    /// the result says whether the same provider also serves the optional one.
    async fn required_support(
        &self,
        module_id: &str,
        required: &str,
        _optional: Option<&str>,
    ) -> Result<Option<bool>, PeerError> {
        Ok(self
            .modules(required)
            .await?
            .iter()
            .any(|id| id == module_id)
            .then_some(false))
    }

    async fn provider(&self, capability: &str) -> Result<ResolvedProvider, PeerError> {
        let [id] = <[String; 1]>::try_from(self.modules(capability).await?)
            .map_err(|_| PeerError::Unavailable)?;
        Ok(ResolvedProvider {
            id,
            limits_known: false,
        })
    }

    /// An installed provider may not yet be a candidate for opening a route.
    async fn installed(&self, _capability: &str) -> Result<bool, PeerError> {
        Err(PeerError::Unavailable)
    }
}

pub(super) struct DaemonCatalog(pub(super) Arc<SubcConsumer>);

struct ModuleCatalog {
    entries: Vec<CatalogEntry>,
    complete: bool,
}

impl DaemonCatalog {
    async fn snapshot(&self) -> Result<ModuleCatalog, PeerError> {
        self.0
            .catalog_snapshot(None)
            .await
            .map(|list| ModuleCatalog {
                entries: list.modules,
                complete: list.catalog_complete != Some(false),
            })
            .map_err(|_| PeerError::Unavailable)
    }
}

#[async_trait]
impl CapabilityDirectory for DaemonCatalog {
    async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
        Ok(capability_providers(
            self.snapshot().await?.entries,
            capability,
        ))
    }

    async fn required_support(
        &self,
        module_id: &str,
        required: &str,
        optional: Option<&str>,
    ) -> Result<Option<bool>, PeerError> {
        let snapshot = self.snapshot().await?;
        Ok(snapshot
            .entries
            .iter()
            .find(|module| {
                module.module_id == module_id
                    && module.is_running()
                    && module.nonce_verified
                    && declares(module, required)
            })
            .map(|module| optional.is_some_and(|capability| declares(module, capability))))
    }

    async fn provider(&self, capability: &str) -> Result<ResolvedProvider, PeerError> {
        let snapshot = self.snapshot().await?;
        let mut providers = snapshot.entries.into_iter().filter(|module| {
            module.is_running() && module.nonce_verified && declares(module, capability)
        });
        let provider = providers.next().ok_or(PeerError::Unavailable)?;
        if providers.next().is_some() {
            return Err(PeerError::Unavailable);
        }
        let limits_known = declares(&provider, cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY);
        Ok(ResolvedProvider {
            id: provider.module_id,
            limits_known,
        })
    }

    async fn installed(&self, capability: &str) -> Result<bool, PeerError> {
        let snapshot = self.snapshot().await?;
        capability_installed(&snapshot.entries, snapshot.complete, capability)
    }
}

fn capability_installed(
    entries: &[CatalogEntry],
    complete: bool,
    capability: &str,
) -> Result<bool, PeerError> {
    if entries.iter().any(|entry| declares(entry, capability)) {
        Ok(true)
    } else if complete {
        Ok(false)
    } else {
        Err(PeerError::Unavailable)
    }
}

#[derive(Debug)]
enum RouteError {
    Open(Value),
    Final(PeerError),
}

#[async_trait]
trait RouteAttempt: Send + Sync {
    async fn call(
        &self,
        module_id: &str,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, RouteError>;

    /// Opens the route ahead of a call, so the call itself pays no open.
    async fn open(&self, _module_id: &str, _timeout: Duration) {}
}

struct ManagementRoute {
    consumer: Arc<SubcConsumer>,
    identity: BindIdentity,
    options: CallOptions,
}

pub(crate) fn management_request(method: &str, params: Value) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&serde_json::json!({"method":method, "params":params}))
}

#[async_trait]
impl RouteAttempt for ManagementRoute {
    async fn call(
        &self,
        module_id: &str,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, RouteError> {
        let body = management_request(method, params)
            .map_err(|_| RouteError::Final(PeerError::InvalidReply))?;
        self.consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: module_id.into(),
                },
                self.identity.clone(),
                body,
                self.options.clone(),
            )
            .await
            .map_err(|error| {
                // Route-open refusals are NotSent in this SDK, distinct from module
                // replies. Preserve their code instead of flattening them to transport loss.
                if let Some(body) = error.route_open_refusal() {
                    return RouteError::Open(serde_json::to_value(body).unwrap_or(Value::Null));
                }
                RouteError::Final(PeerError::from_call_error(&error))
            })
    }

    async fn open(&self, module_id: &str, timeout: Duration) {
        // The SDK keeps the opened route and hands it to later calls with the
        // same target, identity and options; only the timeout differs here.
        let mut options = self.options.clone();
        options.timeout = timeout;
        options.route_retry_deadline = timeout;
        let _ = self
            .consumer
            .open_route(
                RouteTarget::ManagementSurface {
                    module_id: module_id.into(),
                },
                self.identity.clone(),
                options,
            )
            .await;
    }
}

pub(super) struct NoticeDisplayTransport {
    consumer: Arc<SubcConsumer>,
    options: CallOptions,
}

impl NoticeDisplayTransport {
    pub(super) fn new(consumer: Arc<SubcConsumer>, mut options: CallOptions) -> Self {
        options
            .role_versions
            .get_or_insert_with(Default::default)
            .insert("tool-provider".into(), "v1".into());
        Self {
            consumer,
            options: route_options(options),
        }
    }
}

#[async_trait]
impl PeerTransport for NoticeDisplayTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let catalog = self
            .consumer
            .catalog_list()
            .await
            .map_err(|_| PeerError::Unavailable)?;
        // A notice belongs at the only live display server. A cached route could
        // otherwise keep writing to the old server while two advertise the role.
        let provider = live_owner(&catalog.modules, NOTICE_RECORD_DISPLAY_CAPABILITY)?
            .ok_or(PeerError::Unavailable)?;
        SubcPeerTransport::tool(
            self.consumer.clone(),
            &provider.module_id,
            BindIdentity::new("colliculus", "voice-notice"),
            self.options.clone(),
        )
        .call(method, params)
        .await
    }
}

/// No provider is different from one that cannot serve yet.
fn live_owner<'a>(
    entries: &'a [CatalogEntry],
    capability: &str,
) -> Result<Option<&'a CatalogEntry>, PeerError> {
    let mut installed = entries.iter().filter(|entry| declares(entry, capability));
    let Some(first) = installed.next() else {
        return Ok(None);
    };
    let mut running = std::iter::once(first)
        .chain(installed)
        .filter(|entry| entry.is_running());
    match (running.next(), running.next()) {
        (Some(entry), None) if entry.nonce_verified => Ok(Some(entry)),
        _ => Err(PeerError::Unavailable),
    }
}

fn call_delivery_route(entries: &[CatalogEntry], complete: bool) -> call_delivery::Route {
    use call_delivery::Route;
    let head = live_owner(entries, HEAD_CAPABILITY);
    let display = live_owner(entries, NOTICE_RECORD_DISPLAY_CAPABILITY);
    if matches!(head, Ok(Some(entry)) if !declares(entry, call_delivery::DELIVERY))
        || matches!(display, Ok(Some(entry)) if !declares(entry, call_delivery::WAKE))
    {
        return Route::Direct;
    }
    match (head, display) {
        (Ok(Some(head)), Ok(Some(_))) => Route::Coordinate(head.module_id.clone()),
        (Err(_), _) | (_, Err(_)) => Route::Wait,
        _ if !complete => Route::Wait,
        _ => Route::Direct,
    }
}

pub(super) struct VoiceCallDeliveryTransport {
    catalog: DaemonCatalog,
    route: ManagementRoute,
}

impl VoiceCallDeliveryTransport {
    pub(super) fn new(consumer: Arc<SubcConsumer>, options: CallOptions) -> Self {
        Self {
            catalog: DaemonCatalog(consumer.clone()),
            route: ManagementRoute {
                consumer,
                identity: BindIdentity::new("colliculus", "voice-call-delivery"),
                options: route_options(options),
            },
        }
    }
}

#[async_trait]
impl CallDeliveryPeer for VoiceCallDeliveryTransport {
    async fn discover(&self) -> call_delivery::Route {
        match self.catalog.snapshot().await {
            Ok(snapshot) => call_delivery_route(&snapshot.entries, snapshot.complete),
            Err(_) => call_delivery::Route::Wait,
        }
    }

    async fn deliver(&self, module_id: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.route
            .call(module_id, call_delivery::METHOD, params)
            .await
            .map_err(|error| match error {
                RouteError::Open(_) => PeerError::Unavailable,
                RouteError::Final(error) => error,
            })
    }
}

/// A management peer selected by its verified capability, not its module id.
pub(crate) struct CapabilityTransport {
    capability: &'static str,
    directory: Arc<dyn CapabilityDirectory>,
    route: Arc<dyn RouteAttempt>,
    resolved: Mutex<ProviderCache>,
    deadline: Duration,
}

#[derive(Default)]
struct ProviderCache {
    generation: u64,
    provider: Option<ResolvedProvider>,
}

#[derive(Clone)]
pub(crate) struct ResolvedProvider {
    pub(crate) id: String,
    pub(crate) limits_known: bool,
}

pub(crate) enum CapabilityReply {
    Answer(Vec<u8>, ResolvedProvider),
    Unsupported,
    OtherOwner,
}

pub(crate) struct OptionalParams {
    pub capability: &'static str,
    pub omit: fn(&mut Value),
}

impl CapabilityTransport {
    pub(crate) async fn installed(&self) -> Result<bool, PeerError> {
        let installed = self.directory.installed(self.capability).await?;
        if !installed {
            // A reinstalled provider need not have the same module id.
            self.rediscover();
        }
        Ok(installed)
    }

    /// Only a fresh catalog lookup can prove that work belongs to another owner.
    async fn provider(&self, expected_owner: Option<&str>) -> Result<ResolvedProvider, PeerError> {
        let generation = {
            let cache = self.resolved.lock().unwrap();
            if let Some(provider) = &cache.provider {
                if expected_owner.is_none_or(|owner| owner == provider.id) {
                    return Ok(provider.clone());
                }
            }
            cache.generation
        };
        let provider = self.directory.provider(self.capability).await?;
        let mut cache = self.resolved.lock().unwrap();
        // A catalog notification may arrive while discovery is still in flight.
        if cache.generation == generation {
            cache.provider = Some(provider.clone());
        }
        Ok(provider)
    }

    /// Finds the provider and opens its route without the call deadline, so a
    /// tightly bounded call later finds both ready.
    pub(crate) async fn warm(&self, timeout: Duration) {
        if let Ok(provider) = self.provider(None).await {
            self.route.open(&provider.id, timeout).await;
        }
    }

    /// Send only if the verified owner also advertises the required capability.
    /// `None` means the owner is running without it, and nothing was sent.
    #[cfg(test)]
    pub(crate) async fn call_requiring(
        &self,
        capability: &str,
        method: &str,
        params: Value,
    ) -> Result<Option<Vec<u8>>, PeerError> {
        match self
            .call_resolved(method, params, Some(capability), None)
            .await?
        {
            CapabilityReply::Answer(body, _) => Ok(Some(body)),
            CapabilityReply::Unsupported => Ok(None),
            CapabilityReply::OtherOwner => unreachable!("no owner was requested"),
        }
    }

    async fn requiring_provider(
        &self,
        capability: &str,
        optional: Option<&str>,
        mut provider: ResolvedProvider,
        expected_owner: Option<&str>,
    ) -> Result<Result<(ResolvedProvider, bool), CapabilityReply>, PeerError> {
        loop {
            if expected_owner.is_some_and(|owner| owner != provider.id) {
                return Ok(Err(CapabilityReply::OtherOwner));
            }
            if let Some(supports_optional) = self
                .directory
                .required_support(&provider.id, capability, optional)
                .await?
            {
                return Ok(Ok((provider, supports_optional)));
            }
            // An owner that stopped, or was replaced under another module id,
            // isn't listed either. Look the owner up again to tell those apart
            // from one that is running without the capability.
            self.forget(&provider.id);
            let next = self.provider(expected_owner).await?;
            if next.id == provider.id {
                return Ok(Err(CapabilityReply::Unsupported));
            }
            provider = next;
        }
    }

    fn forget(&self, id: &str) {
        let mut cache = self.resolved.lock().unwrap();
        if cache
            .provider
            .take_if(|provider| provider.id == id)
            .is_some()
        {
            cache.generation += 1;
        }
    }

    pub(crate) fn rediscover(&self) {
        let mut cache = self.resolved.lock().unwrap();
        cache.generation += 1;
        cache.provider = None;
    }

    #[cfg(all(test, feature = "test-fakes"))]
    pub(crate) async fn lists(&self, capability: &str) -> bool {
        self.directory
            .modules(capability)
            .await
            .is_ok_and(|entries| !entries.is_empty())
    }

    pub(crate) fn with_consumer(
        consumer: Arc<SubcConsumer>,
        capability: &'static str,
        identity: BindIdentity,
        options: CallOptions,
    ) -> Self {
        let deadline = options.route_retry_deadline.min(options.timeout);
        Self::new(consumer, capability, identity, options, deadline)
    }

    fn new(
        consumer: Arc<SubcConsumer>,
        capability: &'static str,
        identity: BindIdentity,
        options: CallOptions,
        deadline: Duration,
    ) -> Self {
        Self {
            capability,
            directory: Arc::new(DaemonCatalog(consumer.clone())),
            route: Arc::new(ManagementRoute {
                consumer,
                identity,
                options,
            }),
            resolved: Mutex::default(),
            deadline,
        }
    }

    /// Calls `peer` as whichever module `directory` names.
    #[cfg(all(test, feature = "test-fakes"))]
    pub(crate) fn over_peer(
        capability: &'static str,
        directory: Arc<dyn CapabilityDirectory>,
        peer: Arc<dyn PeerTransport>,
        deadline: Duration,
    ) -> Self {
        struct Peer(Arc<dyn PeerTransport>);
        #[async_trait]
        impl RouteAttempt for Peer {
            async fn call(
                &self,
                _: &str,
                method: &str,
                params: Value,
            ) -> Result<Vec<u8>, RouteError> {
                self.0.call(method, params).await.map_err(RouteError::Final)
            }
        }
        Self {
            capability,
            directory,
            route: Arc::new(Peer(peer)),
            resolved: Mutex::default(),
            deadline,
        }
    }

    /// One attempt: find the provider (from the cache or the catalog), then call it.
    async fn attempt(
        &self,
        method: &str,
        params: &Value,
        required: Option<&str>,
        expected_owner: Option<&str>,
        optional: Option<&OptionalParams>,
    ) -> Attempt {
        let provider = match self.provider(expected_owner).await {
            Ok(provider) => provider,
            Err(error) if required.is_some() => return Attempt::Done(Err(error)),
            Err(error) => return Attempt::Retry(error),
        };
        let (provider, supports_optional) = if let Some(capability) = required {
            match self
                .requiring_provider(
                    capability,
                    optional.map(|params| params.capability),
                    provider,
                    expected_owner,
                )
                .await
            {
                Ok(Ok(provider)) => provider,
                Ok(Err(reply)) => return Attempt::Done(Ok(reply)),
                Err(error) => return Attempt::Done(Err(error)),
            }
        } else {
            let supports_optional = if let Some(optional) =
                optional.filter(|_| expected_owner.is_none_or(|owner| owner == provider.id))
            {
                // A missing declaration must not prevent the legacy request.
                self.directory
                    .modules(optional.capability)
                    .await
                    .is_ok_and(|owners| owners.iter().any(|owner| owner == &provider.id))
            } else {
                false
            };
            (provider, supports_optional)
        };
        // Check the provider for this attempt, not the one before a route was refused.
        if expected_owner.is_some_and(|owner| owner != provider.id) {
            return Attempt::Done(Ok(CapabilityReply::OtherOwner));
        }
        let mut params = params.clone();
        // A retry can reach a different installation, even under the same module id.
        if let Some(optional) = optional.filter(|_| !supports_optional) {
            (optional.omit)(&mut params);
        }
        match self.route.call(&provider.id, method, params).await {
            Ok(answer) => Attempt::Done(Ok(CapabilityReply::Answer(answer, provider))),
            Err(RouteError::Open(value)) => match value["code"].as_str() {
                _ if required.is_some() && expected_owner.is_none() => {
                    self.forget(&provider.id);
                    Attempt::Done(Err(PeerError::Refused(value)))
                }
                Some("unknown_module" | "target_unavailable") => {
                    self.forget(&provider.id);
                    Attempt::Retry(PeerError::Refused(value))
                }
                Some("module_warming") => Attempt::Retry(PeerError::Refused(value)),
                _ => Attempt::Done(Err(PeerError::Refused(value))),
            },
            Err(RouteError::Final(error)) => Attempt::Done(Err(error)),
        }
    }
}

enum Attempt {
    Done(Result<CapabilityReply, PeerError>),
    Retry(PeerError),
}

#[async_trait]
impl PeerTransport for CapabilityTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        match self.call_resolved(method, params, None, None).await? {
            CapabilityReply::Answer(body, _) => Ok(body),
            _ => unreachable!("no owner or extra capability was requested"),
        }
    }
}

impl CapabilityTransport {
    pub(crate) async fn call_resolved(
        &self,
        method: &str,
        params: Value,
        required: Option<&str>,
        expected_owner: Option<&str>,
    ) -> Result<CapabilityReply, PeerError> {
        self.call_resolved_with_optional(method, params, required, expected_owner, None)
            .await
    }

    pub(crate) async fn call_resolved_with_optional(
        &self,
        method: &str,
        params: Value,
        required: Option<&str>,
        expected_owner: Option<&str>,
        optional: Option<OptionalParams>,
    ) -> Result<CapabilityReply, PeerError> {
        let until = Instant::now() + self.deadline;
        let mut delay = Duration::from_millis(100);
        let mut last = PeerError::Unavailable;
        loop {
            let attempt =
                self.attempt(method, &params, required, expected_owner, optional.as_ref());
            // Calls that require a capability but name no owner keep their
            // single attempt; their caller owns the deadline and any retries.
            let result = if required.is_some() && expected_owner.is_none() {
                Ok(attempt.await)
            } else {
                tokio::time::timeout_at(until, attempt).await
            };
            match result {
                Ok(Attempt::Done(result)) => return result,
                Ok(Attempt::Retry(error)) => last = error,
                Err(_) => return Err(last),
            }
            // Only route-open codes and catalog lookups retry; a module's own
            // refusal is its answer and never triggers another attempt.
            if Instant::now() + delay >= until {
                return Err(last);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }
}

pub(super) struct RoutingTransport(CapabilityTransport);

impl RoutingTransport {
    pub(super) fn with_consumer(consumer: Arc<SubcConsumer>, mut options: CallOptions) -> Self {
        let deadline = options.route_retry_deadline.min(options.timeout);
        // Clones of the options share what they declare, so without a list of its
        // own this route would declare it for every other module, too.
        options.reverse_requests = ReverseRequestRegistry::new();
        let options = route_options(options)
            .with_consumer_capability(READS_CAUSES)
            .expect("a constant and valid capability name");
        Self(CapabilityTransport::new(
            consumer,
            ROUTING_CAPABILITY,
            BindIdentity::new("colliculus", "peers"),
            options,
            deadline,
        ))
    }
}

#[async_trait]
impl PeerTransport for RoutingTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.0.call(method, params).await
    }
}

/// The Local AI Engine of this computer.
pub(super) struct LocalAiTransport {
    calls: CapabilityTransport,
    catalog: DaemonCatalog,
    catalog_changed: watch::Sender<()>,
}

impl LocalAiTransport {
    pub(super) fn with_consumer(
        consumer: Arc<SubcConsumer>,
        options: CallOptions,
        catalog_changed: watch::Sender<()>,
    ) -> Self {
        let deadline = options.route_retry_deadline.min(options.timeout);
        Self {
            calls: CapabilityTransport::new(
                consumer.clone(),
                LOCAL_AI_CAPABILITY,
                BindIdentity::new("colliculus", "peers"),
                route_options(options),
                deadline,
            ),
            catalog: DaemonCatalog(consumer),
            catalog_changed,
        }
    }
}

#[async_trait]
impl PeerTransport for LocalAiTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.calls.call(method, params).await
    }
}

#[async_trait]
impl LocalSpeechPeer for LocalAiTransport {
    async fn presence(&self) -> Result<Presence, PeerError> {
        let snapshot = self.catalog.snapshot().await?;
        presence(snapshot.entries, snapshot.complete, LOCAL_AI_CAPABILITY)
    }

    async fn watch(&self, changed: &Notify) {
        loop {
            if let Ok(mut generations) = self.catalog.0.catalog_watch().await {
                while let Ok(Some(_)) = generations.next().await {
                    changed.notify_one();
                    self.catalog_changed.send_replace(());
                }
            }
            tokio::time::sleep(WATCH_RETRY).await;
        }
    }
}

fn presence(
    entries: Vec<CatalogEntry>,
    complete: bool,
    capability: &str,
) -> Result<Presence, PeerError> {
    Ok(if !capability_installed(&entries, complete, capability)? {
        Presence::Absent
    } else if capability_providers(entries, capability).is_empty() {
        Presence::Stopped
    } else {
        Presence::Running
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::VecDeque;
    use subc_protocol::manifest::CapabilityDeclarations;

    type Log = Arc<Mutex<Vec<String>>>;

    struct Directory {
        log: Log,
        answers: Mutex<VecDeque<Vec<&'static str>>>,
    }
    #[async_trait]
    impl CapabilityDirectory for Directory {
        async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
            assert_eq!(capability, ROUTING_CAPABILITY);
            self.log.lock().unwrap().push("catalog".into());
            let answer = self.answers.lock().unwrap().pop_front();
            Ok(answer
                .expect("unexpected catalog read")
                .into_iter()
                .map(str::to_owned)
                .collect())
        }

        async fn installed(&self, capability: &str) -> Result<bool, PeerError> {
            Ok(!self.modules(capability).await?.is_empty())
        }
    }

    struct Route {
        log: Log,
        replies: Mutex<VecDeque<Result<Vec<u8>, RouteError>>>,
    }
    #[async_trait]
    impl RouteAttempt for Route {
        async fn call(
            &self,
            module_id: &str,
            method: &str,
            _: Value,
        ) -> Result<Vec<u8>, RouteError> {
            self.log
                .lock()
                .unwrap()
                .push(format!("{module_id}:{method}"));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected hidden retry")
        }

        async fn open(&self, module_id: &str, timeout: Duration) {
            self.log
                .lock()
                .unwrap()
                .push(format!("{module_id}:open:{}s", timeout.as_secs()));
        }
    }

    fn refused(code: &str) -> Result<Vec<u8>, RouteError> {
        Err(RouteError::Open(
            json!({"code":code, "message":"message deliberately unrelated to the code"}),
        ))
    }

    fn transport(
        catalog: Vec<Vec<&'static str>>,
        replies: Vec<Result<Vec<u8>, RouteError>>,
    ) -> (RoutingTransport, Log) {
        let log = Log::default();
        (
            RoutingTransport(CapabilityTransport {
                capability: ROUTING_CAPABILITY,
                directory: Arc::new(Directory {
                    log: log.clone(),
                    answers: Mutex::new(catalog.into()),
                }),
                route: Arc::new(Route {
                    log: log.clone(),
                    replies: Mutex::new(replies.into()),
                }),
                resolved: Mutex::default(),
                deadline: Duration::from_secs(5),
            }),
            log,
        )
    }

    #[test]
    fn only_nonce_verified_routing_providers_count() {
        let module = |id: &str, provides: &[&str], verified: bool| {
            let mut entry = CatalogEntry::new(id, vec![], vec![]).with_capabilities(Some(
                CapabilityDeclarations {
                    provides: provides.iter().map(|value| value.to_string()).collect(),
                    requires: vec![],
                    must_never_reach: vec![],
                },
            ));
            entry.nonce_verified = verified;
            entry
        };
        assert_eq!(
            capability_providers(
                vec![
                    module("striatum", &["routing/v1", "flow-scopes/v1"], true),
                    module("impostor", &["routing/v1"], false),
                    module("fusiform", &["model-catalog/v1"], true),
                    CatalogEntry::new("bare", vec![], vec![]),
                ],
                ROUTING_CAPABILITY
            ),
            ["striatum"]
        );
    }

    #[test]
    fn finished_calls_require_both_capabilities_on_the_verified_owners() {
        use subc_client_rs::CatalogState;

        let module = |id, provides: &[&str]| {
            let mut entry = CatalogEntry::new(id, vec![], vec![]).with_capabilities(Some(
                CapabilityDeclarations {
                    provides: provides.iter().map(|value| value.to_string()).collect(),
                    requires: vec![],
                    must_never_reach: vec![],
                },
            ));
            entry.nonce_verified = true;
            entry
        };
        let owner = module("coordination", &[HEAD_CAPABILITY, call_delivery::DELIVERY]);
        let display = module(
            "views",
            &[NOTICE_RECORD_DISPLAY_CAPABILITY, call_delivery::WAKE],
        );
        let legacy_owner = module("owner", &[HEAD_CAPABILITY]);
        let legacy_display = module("old-views", &[NOTICE_RECORD_DISPLAY_CAPABILITY]);
        let decoy = module("decoy", &[call_delivery::DELIVERY, call_delivery::WAKE]);
        assert_eq!(call_delivery_route(&[], true), call_delivery::Route::Direct);
        assert_eq!(
            call_delivery_route(std::slice::from_ref(&owner), false),
            call_delivery::Route::Wait,
            "Chat Views might still register"
        );
        assert_eq!(
            call_delivery_route(std::slice::from_ref(&display), false),
            call_delivery::Route::Wait,
            "Agent Coordination might still register"
        );
        assert_eq!(
            call_delivery_route(&[owner.clone(), display.clone()], false),
            call_delivery::Route::Coordinate("coordination".into())
        );
        assert_eq!(
            call_delivery_route(&[legacy_owner, display.clone(), decoy.clone()], true),
            call_delivery::Route::Direct
        );
        assert_eq!(
            call_delivery_route(&[owner.clone(), legacy_display, decoy], true),
            call_delivery::Route::Direct
        );
        let mut stopped = display.clone();
        stopped.state = Some(CatalogState::Starting);
        let mut unverified = owner.clone();
        unverified.nonce_verified = false;
        assert_eq!(
            call_delivery_route(&[owner, stopped], true),
            call_delivery::Route::Wait
        );
        assert_eq!(
            call_delivery_route(&[unverified, display], true),
            call_delivery::Route::Wait
        );
    }

    #[test]
    fn the_local_ai_engine_runs_only_as_a_verified_module() {
        use subc_client_rs::CatalogState;
        let listed = |state: CatalogState, verified: bool| {
            let mut entry = CatalogEntry::new("synapse", vec![], vec![]).with_capabilities(Some(
                CapabilityDeclarations {
                    provides: vec![LOCAL_AI_CAPABILITY.into(), "media-provider/v1".into()],
                    requires: vec![],
                    must_never_reach: vec![],
                },
            ));
            entry.state = Some(state);
            entry.nonce_verified = verified;
            presence(vec![entry], false, LOCAL_AI_CAPABILITY).unwrap()
        };
        assert_eq!(listed(CatalogState::Running, true), Presence::Running);
        assert_eq!(listed(CatalogState::Running, false), Presence::Stopped);
        assert_eq!(listed(CatalogState::Starting, true), Presence::Stopped);
        let other = CatalogEntry::new("other", vec![], vec![]);
        assert!(matches!(
            presence(vec![other.clone()], false, LOCAL_AI_CAPABILITY),
            Err(PeerError::Unavailable)
        ));
        assert_eq!(
            presence(vec![other], true, LOCAL_AI_CAPABILITY).unwrap(),
            Presence::Absent
        );
    }

    #[tokio::test]
    async fn extra_capability_must_belong_to_the_chosen_owner() {
        struct DirectoryWithMedia;
        #[async_trait]
        impl CapabilityDirectory for DirectoryWithMedia {
            async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
                let module = if capability == "budget/v1" {
                    "stack-owner"
                } else {
                    "media-only-peer"
                };
                Ok(vec![module.into()])
            }
        }
        let log = Log::default();
        let transport = CapabilityTransport {
            capability: "budget/v1",
            directory: Arc::new(DirectoryWithMedia),
            route: Arc::new(Route {
                log: log.clone(),
                replies: Mutex::new([Ok(vec![1])].into()),
            }),
            resolved: Mutex::default(),
            deadline: Duration::from_secs(1),
        };
        assert!(matches!(
            transport
                .call_requiring("budget-media/v1", "budget.verdict", json!({}))
                .await,
            Ok(None)
        ));
        assert!(log.lock().unwrap().is_empty());
        assert_eq!(
            transport.call("budget.verdict", json!({})).await.unwrap(),
            [1]
        );
        assert_eq!(*log.lock().unwrap(), ["stack-owner:budget.verdict"]);
    }

    #[tokio::test]
    async fn a_stopped_or_replaced_owner_is_not_taken_for_one_without_the_capability() {
        type Answers = Vec<(&'static str, Vec<&'static str>)>;
        struct Scripted(Mutex<VecDeque<(&'static str, Vec<&'static str>)>>);
        #[async_trait]
        impl CapabilityDirectory for Scripted {
            async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
                let (asked, modules) = self.0.lock().unwrap().pop_front().unwrap();
                assert_eq!(asked, capability);
                Ok(modules.into_iter().map(str::to_owned).collect())
            }
        }
        let (owner, extra) = ("budget/v1", "budget-unpriced/v1");
        let call = |answers: Answers| async move {
            let log = Log::default();
            let transport = CapabilityTransport {
                capability: owner,
                directory: Arc::new(Scripted(Mutex::new(answers.into()))),
                route: Arc::new(Route {
                    log: log.clone(),
                    replies: Mutex::new([Ok(vec![1])].into()),
                }),
                resolved: Mutex::default(),
                deadline: Duration::from_secs(1),
            };
            let reply = transport
                .call_requiring(extra, "budget.verdict", json!({}))
                .await;
            let calls = log.lock().unwrap().clone();
            (reply, calls)
        };

        let (reply, calls) = call(vec![
            (owner, vec!["tracker"]),
            (extra, vec![]),
            (owner, vec!["tracker"]),
        ])
        .await;
        assert!(matches!(reply, Ok(None)));
        assert!(calls.is_empty());

        let (reply, calls) = call(vec![
            (owner, vec!["tracker"]),
            (extra, vec![]),
            (owner, vec![]),
        ])
        .await;
        assert!(matches!(reply, Err(PeerError::Unavailable)));
        assert!(calls.is_empty());

        let (reply, calls) = call(vec![
            (owner, vec!["old-tracker"]),
            (extra, vec!["new-tracker"]),
            (owner, vec!["new-tracker"]),
            (extra, vec!["new-tracker"]),
        ])
        .await;
        assert_eq!(reply.unwrap(), Some(vec![1]));
        assert_eq!(calls, ["new-tracker:budget.verdict"]);
    }

    #[test]
    fn only_running_providers_count() {
        use subc_client_rs::CatalogState;
        let module = |id: &str, state: Option<CatalogState>| {
            let mut entry = CatalogEntry::new(id, vec![], vec![]).with_capabilities(Some(
                CapabilityDeclarations {
                    provides: vec![ROUTING_CAPABILITY.into()],
                    requires: vec![],
                    must_never_reach: vec![],
                },
            ));
            entry.nonce_verified = true;
            entry.state = state;
            entry
        };
        assert_eq!(
            capability_providers(
                vec![
                    module("stopped", Some(CatalogState::Stopped)),
                    module("starting", Some(CatalogState::Starting)),
                    module("running", Some(CatalogState::Running)),
                    module("unstated", None),
                ],
                ROUTING_CAPABILITY
            ),
            ["running", "unstated"]
        );
    }

    #[test]
    fn a_starting_or_unverified_budget_provider_is_installed_but_cannot_be_routed_to() {
        use cortexkit_role_budget::CONTRACT;
        let mut entry = CatalogEntry::new("warming", vec![], vec![])
            .with_ready(false)
            .with_capabilities(Some(CapabilityDeclarations {
                provides: vec![CONTRACT.into()],
                requires: vec![],
                must_never_reach: vec![],
            }));
        entry.state = Some(subc_client_rs::CatalogState::Starting);
        assert!(capability_installed(std::slice::from_ref(&entry), false, CONTRACT).unwrap());
        assert!(capability_providers(vec![entry], CONTRACT).is_empty());
        assert!(!capability_installed(
            &[CatalogEntry::new("other", vec![], vec![])],
            true,
            CONTRACT
        )
        .unwrap());
    }

    #[test]
    fn an_incomplete_catalog_cannot_establish_routing_is_absent() {
        assert!(matches!(
            capability_installed(&[], false, ROUTING_CAPABILITY),
            Err(PeerError::Unavailable)
        ));
        assert!(!capability_installed(&[], true, ROUTING_CAPABILITY).unwrap());
    }

    #[tokio::test]
    async fn warming_finds_the_provider_and_opens_its_route_before_any_call() {
        let (transport, log) = transport(vec![vec!["striatum"]], vec![Ok(vec![42])]);
        transport.0.warm(Duration::from_secs(5)).await;
        assert_eq!(
            transport
                .call("route.account_for", json!({}))
                .await
                .unwrap(),
            vec![42]
        );
        // The call reuses what warming found: no second catalog read, and the
        // route was opened with the warm timeout rather than the call's.
        assert_eq!(
            *log.lock().unwrap(),
            ["catalog", "striatum:open:5s", "striatum:route.account_for"]
        );
    }

    #[tokio::test]
    async fn confirmed_absence_evicts_the_old_provider_before_a_reinstall() {
        let (transport, log) = transport(
            vec![
                vec!["old-owner"],
                vec![],
                vec!["new-owner"],
                vec!["new-owner"],
            ],
            vec![Ok(vec![42])],
        );
        transport.0.warm(Duration::from_secs(5)).await;
        assert!(!transport.0.installed().await.unwrap());
        assert!(transport.0.installed().await.unwrap());
        assert_eq!(transport.call("method", json!({})).await.unwrap(), [42]);
        assert_eq!(
            *log.lock().unwrap(),
            [
                "catalog",
                "old-owner:open:5s",
                "catalog",
                "catalog",
                "catalog",
                "new-owner:method"
            ]
        );
    }

    #[tokio::test]
    async fn routing_is_found_once_and_reused_for_every_method() {
        let methods = [
            "route.account_for",
            "route.account_observe",
            "route.engine_report",
            "route.engine_eval",
            "role.describe",
        ];
        let (transport, log) = transport(
            vec![vec!["striatum"]],
            methods.iter().map(|_| Ok(vec![42])).collect(),
        );
        for method in methods {
            assert_eq!(transport.call(method, json!({})).await.unwrap(), vec![42]);
        }
        let mut expected = vec!["catalog".to_owned()];
        expected.extend(methods.iter().map(|method| format!("striatum:{method}")));
        assert_eq!(*log.lock().unwrap(), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_gone_module_is_looked_up_again() {
        for gone in ["unknown_module", "target_unavailable"] {
            let (transport, log) = transport(
                vec![vec!["prefrontal-routing"], vec!["striatum"]],
                vec![refused(gone), Ok(vec![42])],
            );
            assert_eq!(
                transport.call("role.describe", json!({})).await.unwrap(),
                vec![42]
            );
            assert_eq!(
                *log.lock().unwrap(),
                [
                    "catalog",
                    "prefrontal-routing:role.describe",
                    "catalog",
                    "striatum:role.describe"
                ]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn budget_hold_owner_is_checked_again_after_a_refused_route() {
        let (transport, log) = transport(
            vec![vec!["astrocyte"], vec!["replacement-tracker"]],
            vec![Ok(vec![42]), refused("target_unavailable")],
        );
        let CapabilityReply::Answer(_, owner) = transport
            .0
            .call_resolved("budget.verdict", json!({}), None, None)
            .await
            .unwrap()
        else {
            panic!("the first owner should answer");
        };
        assert_eq!(owner.id, "astrocyte");
        let reply = transport
            .0
            .call_resolved(
                "budget.release",
                json!({"hold_id":"example-hold"}),
                None,
                Some(&owner.id),
            )
            .await
            .unwrap();
        assert!(matches!(reply, CapabilityReply::OtherOwner));
        assert_eq!(
            *log.lock().unwrap(),
            [
                "catalog",
                "astrocyte:budget.verdict",
                "astrocyte:budget.release",
                "catalog"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rediscover_does_not_cache_a_lookup_that_was_already_running() {
        use tokio::sync::Notify;

        #[derive(Default)]
        struct ChangingDirectory {
            lookup_started: Notify,
            finish_lookup: Notify,
            first: std::sync::atomic::AtomicBool,
        }

        #[async_trait]
        impl CapabilityDirectory for ChangingDirectory {
            async fn modules(&self, _: &str) -> Result<Vec<String>, PeerError> {
                use std::sync::atomic::Ordering;

                let id = if !self.first.swap(true, Ordering::Relaxed) {
                    self.lookup_started.notify_one();
                    self.finish_lookup.notified().await;
                    "old-owner"
                } else {
                    "new-owner"
                };
                Ok(vec![id.into()])
            }
        }

        let (mut transport, log) = transport(vec![], vec![Ok(vec![42])]);
        let directory = Arc::new(ChangingDirectory::default());
        transport.0.directory = directory.clone();
        let mut warming = Box::pin(transport.0.warm(Duration::from_secs(5)));
        tokio::select! {
            () = &mut warming => panic!("the first lookup should still be waiting"),
            () = directory.lookup_started.notified() => {},
        }
        transport.0.rediscover();
        directory.finish_lookup.notify_one();
        warming.await;
        assert_eq!(transport.call("method", json!({})).await.unwrap(), [42]);
        assert_eq!(
            *log.lock().unwrap(),
            ["old-owner:open:5s", "new-owner:method"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cached_owner_mismatch_is_checked_against_the_catalog() {
        let (transport, log) = transport(
            vec![vec!["cached-owner"], vec!["expected-owner"]],
            vec![Ok(vec![42])],
        );
        transport.0.warm(Duration::from_secs(5)).await;
        let reply = transport
            .0
            .call_resolved("method", json!({}), None, Some("expected-owner"))
            .await
            .unwrap();
        assert!(matches!(reply, CapabilityReply::Answer(body, owner)
            if body == [42] && owner.id == "expected-owner"));
        assert_eq!(
            *log.lock().unwrap(),
            [
                "catalog",
                "cached-owner:open:5s",
                "catalog",
                "expected-owner:method"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn warming_retries_the_same_module_with_backoff() {
        let (transport, log) = transport(
            vec![vec!["striatum"]],
            vec![refused("module_warming"), Ok(vec![42])],
        );
        let started = Instant::now();
        assert_eq!(
            transport.call("role.describe", json!({})).await.unwrap(),
            vec![42]
        );
        assert_eq!(
            *log.lock().unwrap(),
            [
                "catalog",
                "striatum:role.describe",
                "striatum:role.describe"
            ]
        );
        assert_eq!(Instant::now() - started, Duration::from_millis(100));
    }

    #[tokio::test]
    async fn other_refusals_are_final() {
        let module_refusal =
            json!({"code":"unknown_module", "message":"already reached the module"});
        for (reply, code) in [
            (refused("unauthorized"), "unauthorized"),
            // A module answering unknown_module itself was reached: that is its
            // answer, not a sign that routing moved.
            (
                Err(RouteError::Final(PeerError::Refused(
                    module_refusal.clone(),
                ))),
                "unknown_module",
            ),
        ] {
            let (transport, log) = transport(vec![vec!["striatum"]], vec![reply]);
            let PeerError::Refused(refusal) = transport
                .call("role.describe", json!({}))
                .await
                .unwrap_err()
            else {
                panic!("expected refusal");
            };
            assert_eq!(refusal["code"], code);
            assert_eq!(log.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn no_provider_or_two_providers_never_calls_anyone() {
        for providers in [vec![], vec!["striatum", "prefrontal-routing"]] {
            let (transport, log) = transport(vec![providers; 64], vec![]);
            assert!(matches!(
                transport.call("role.describe", json!({})).await,
                Err(PeerError::Unavailable)
            ));
            assert!(log.lock().unwrap().iter().all(|entry| entry == "catalog"));
        }
    }
}
