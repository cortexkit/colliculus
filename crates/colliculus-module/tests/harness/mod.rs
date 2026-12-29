//! In-process adapter: wire answers always come from the module's handler.
// Each integration-test crate uses only part of this shared conformance adapter.
#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, RwLock},
};

use async_trait::async_trait;
use colliculus_core::{budget::Budget, clock::Clock, privacy::MediaRules, store::Store};
use colliculus_engines::{engine::fake::ScriptedEngine, gemini_live::LiveModel};
use colliculus_module::{
    config::Config,
    describe::EngineCatalog,
    peers::fake::{RecordingContextInputs, RecordingVault, RoutingPeerFake},
    service::{migrate, Handler, Services},
};
use cortexkit_role_media::{
    bias::{MediaPrivacy, PrivacyRule},
    describe::{Engine, Kind, PreferredEngine},
    errors::Refusal,
};
use cortexkit_role_media_conformance::{
    checks::{run_case as kit_run_case, Outcome},
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{
        Capabilities, MediaSubject, Principals, Request, Script, SubjectError, SubjectResult,
    },
};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;

mod empty;
mod front;
pub mod gemini;
mod inputs;
mod live;
pub mod openai_live;
pub(super) mod real;

pub use inputs::HarnessInputs;

pub fn empty_services(fixtures: &Fixtures) -> Services {
    empty::services(fixtures)
}

// The kit names its two test callers without assigning a daemon route identity.
fn dictation_principal(principal: &str) -> &str {
    match principal {
        "alice" => "reserved:alice",
        "bob" => "reserved:bob",
        _ => principal,
    }
}

fn name_stream_usage_callers(reply: &mut Value) -> SubjectResult<()> {
    let Some(entries) = reply
        .get_mut("result")
        .and_then(|result| result.get_mut("entries"))
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };
    for entry in entries {
        let Some(record) = entry
            .get_mut("record")
            .filter(|record| record["stream_id"].is_string())
        else {
            continue;
        };
        match record["principal"].as_str() {
            Some("reserved:alice") => record["principal"] = json!("alice"),
            Some("reserved:bob") => record["principal"] = json!("bob"),
            Some("alice" | "bob") => {
                return Err(SubjectError::new(
                    "stream usage did not name its registered caller",
                ))
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Clone)]
pub struct PeerClock(Arc<RwLock<RoutingPeerFake>>);

impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.read().unwrap().peer().now_ms()
    }
}

impl PeerClock {
    fn advance_by(&self, ms: u64) {
        self.0.read().unwrap().peer().advance_clock(ms);
    }
}

type Packs = BTreeMap<(String, String), Value>;
type Access = (BTreeMap<String, String>, BTreeMap<String, Vec<String>>);

/// Inputs survive a module restart, while each factory invocation creates a new instance.
#[derive(Clone)]
pub struct Fixtures {
    pub bus: Arc<colliculus_module::peers::bus::BusSession>,
    pub bus_fake: Arc<colliculus_module::peers::fake::bus::RecordingBus>,
    pub directory: Arc<tempfile::TempDir>,
    pub store: Arc<Mutex<Store>>,
    pub config: Arc<RwLock<Config>>,
    /// The running services' rules, once the real assembly has run.
    pub media_rules: Arc<RwLock<Option<MediaRules>>>,
    pub(super) usage_reader: Arc<RwLock<Option<String>>>,
    pub clock: PeerClock,
    pub engine: Arc<ScriptedEngine>,
    /// Serves the local engines of the catalog, if a scenario has any of them.
    pub local_speech: Arc<RwLock<Option<Arc<colliculus_module::peers::local_speech::LocalSpeech>>>>,
    pub live: Arc<live::Vendor>,
    pub openai_live: Arc<openai_live::Connections>,
    pub vault: Arc<RecordingVault>,
    pub inventory: Arc<RwLock<colliculus_module::vault::VaultInventory>>,
    pub inputs: Arc<HarnessInputs>,
    pub routing: Arc<RwLock<RoutingPeerFake>>,
    pub vendor: Arc<RwLock<RecordingVendor>>,
    pub catalog: Arc<RwLock<EngineCatalog>>,
    pub runner: colliculus_module::peers::fake::RunnerFake,
    /// The display server: it records every write and answers none.
    pub display: colliculus_module::peers::fake::RunnerFake,
    pub call_delivery: Arc<RwLock<Option<Arc<colliculus_module::peers::fake::CallDeliveryFake>>>>,
    pub(super) access: Arc<RwLock<Access>>,
    pub(super) packs: Arc<RwLock<Packs>>,
    held: Arc<RwLock<BTreeSet<String>>>,
}

pub type ServiceFactory = Arc<dyn Fn(&Fixtures) -> Services + Send + Sync>;

pub struct Harness {
    pub fixtures: Fixtures,
    factory: ServiceFactory,
    instance: tokio::sync::Mutex<Handler>,
    /// The running handler already admits the kit's orchestrator.
    orchestrated: Mutex<bool>,
    /// The model the kit runs its call cases on over `gemini_live`, if any.
    gemini_model: Option<LiveModel>,
    /// The kit reads spilled dictation answers under the same caller it opened them as.
    dictation_objects: Mutex<BTreeMap<String, String>>,
}

/// The orchestrator module whose voice replies the kit pushes.
const KIT_ORCHESTRATOR: &str = "kit-orchestrator";

fn setup_error(error: impl std::fmt::Debug) -> SubjectError {
    SubjectError::new(format!("{error:?}"))
}

impl Harness {
    pub async fn new() -> SubjectResult<Self> {
        Self::with_factory(Arc::new(real::services)).await
    }

    /// Fixed invented Gemini answers keep generated phone exchanges stable.
    /// A fixed feed id does the same for the usage pages.
    pub async fn gemini_samples(
        budget: Option<Budget>,
        feed_id: Option<&str>,
    ) -> SubjectResult<Self> {
        let factory: ServiceFactory =
            Arc::new(move |fixtures| real::sample_services(fixtures, budget.clone()));
        Self::with_initial_feed(factory, feed_id).await
    }

    pub async fn with_factory(factory: ServiceFactory) -> SubjectResult<Self> {
        Self::with_initial_feed(factory, None).await
    }

    pub async fn with_sample_feed_id(id: &str) -> SubjectResult<Self> {
        Self::with_initial_feed(Arc::new(real::services), Some(id)).await
    }

    async fn with_initial_feed(factory: ServiceFactory, id: Option<&str>) -> SubjectResult<Self> {
        let directory = Arc::new(tempfile::tempdir().map_err(setup_error)?);
        let mut store = Store::open(directory.path().join("media.sqlite")).map_err(setup_error)?;
        migrate(&mut store).map_err(setup_error)?;
        if let Some(id) = id {
            store
                .connection()
                .execute(
                    "UPDATE usage_feed_identity SET feed_id=?1 WHERE singleton=1",
                    [id],
                )
                .map_err(setup_error)?;
        }
        let routing = Arc::new(RwLock::new(RoutingPeerFake::new(
            RecordingRoutingPeer::new(),
        )));
        let fixtures = Fixtures {
            bus: Arc::new(colliculus_module::peers::bus::BusSession::default()),
            bus_fake: Arc::new(colliculus_module::peers::fake::bus::RecordingBus::default()),
            directory,
            store: Arc::new(Mutex::new(store)),
            config: Arc::new(RwLock::new(Config::default())),
            media_rules: Arc::default(),
            usage_reader: Arc::default(),
            clock: PeerClock(routing.clone()),
            engine: Arc::new(ScriptedEngine::new()),
            local_speech: Arc::default(),
            live: Arc::default(),
            openai_live: Arc::default(),
            vault: Arc::new(RecordingVault::new()),
            inventory: Default::default(),
            inputs: Arc::new(HarnessInputs::new(RecordingContextInputs::new())),
            routing,
            vendor: Arc::new(RwLock::new(RecordingVendor::new())),
            catalog: Arc::new(RwLock::new(EngineCatalog::default())),
            runner: colliculus_module::peers::fake::RunnerFake::new(),
            display: colliculus_module::peers::fake::RunnerFake::new(),
            call_delivery: Arc::default(),
            access: Arc::default(),
            packs: Arc::default(),
            held: Arc::default(),
        };
        // Conformance must keep working with the optional bus unavailable.
        fixtures
            .bus_fake
            .failed
            .store(true, std::sync::atomic::Ordering::Release);
        fixtures.bus.install(fixtures.bus_fake.clone());
        let handler = Self::start(&fixtures, &factory).await?;
        Ok(Self {
            fixtures,
            factory,
            instance: tokio::sync::Mutex::new(handler),
            orchestrated: Mutex::new(false),
            gemini_model: Some(LiveModel::Live1),
            dictation_objects: Mutex::default(),
        })
    }

    async fn start(fixtures: &Fixtures, factory: &ServiceFactory) -> SubjectResult<Handler> {
        let facts = fixtures.catalog.read().unwrap().facts.engines.clone();
        let (rows, _) = colliculus_engines::rows::synthetic_inventory(&facts);
        let inventory =
            colliculus_module::service::fake::synthetic_inventory(&fixtures.vault, &rows).await;
        *fixtures.inventory.write().unwrap() = inventory;
        let mut services = factory(fixtures);
        services.clock = Arc::new(fixtures.clock.clone());
        let (owners, readers) = fixtures.access.read().unwrap().clone();
        let authorized = owners
            .values()
            .cloned()
            .chain(readers.values().flatten().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let handler = Handler::with_realtime(
            services,
            fixtures.catalog.read().unwrap().clone(),
            colliculus_module::realtime::Lane::new(
                std::num::NonZeroUsize::new(fixtures.config.read().unwrap().realtime_concurrency)
                    .unwrap(),
            ),
            Arc::new(
                colliculus_module::realtime::DirectoryTokenChecks::new(
                    Arc::new(colliculus_module::context::DirectoryInputs::new(
                        fixtures.inputs.clone(),
                    )),
                    colliculus_core::realtime::RealtimeStore::new(fixtures.store.clone()),
                )
                .with_test_readers(authorized),
            ),
        )
        .with_bus(fixtures.bus.clone());
        let held = fixtures.held.read().unwrap().clone();
        for model in held {
            handler
                .set_model_available(&model, false)
                .await
                .map_err(setup_error)?;
        }
        let (owners, readers) = fixtures.access.read().unwrap().clone();
        handler
            .configure_principals(owners, readers)
            .await
            .map_err(setup_error)?;
        let packs = fixtures.packs.read().unwrap().clone();
        for ((agent, purpose), pack) in packs {
            handler
                .configure_pack(&agent, &purpose, pack)
                .await
                .map_err(setup_error)?;
        }
        if let Err(error) = handler.recover().await {
            // A later recovery hook may fail after an earlier owner spawned tasks.
            let _ = handler.shutdown().await;
            return Err(setup_error(error));
        }
        Ok(handler)
    }

    pub async fn handler(&self) -> Handler {
        self.instance.lock().await.clone()
    }

    pub async fn call_as_scoped(
        &self,
        principal: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        request: Request,
    ) -> SubjectResult<Value> {
        let reads_its_dictation = request.method == "media.read"
            && request.params["object_id"].as_str().is_some_and(|id| {
                self.dictation_objects
                    .lock()
                    .unwrap()
                    .get(id)
                    .is_some_and(|owner| owner == principal)
            });
        let principal = if reads_its_dictation
            || matches!(
                request.method.as_str(),
                "media.stream_transcribe" | "media.stream_audio"
            ) {
            dictation_principal(principal)
        } else {
            principal
        };
        let body = serde_json::to_vec(&json!({"method":request.method, "params":request.params}))
            .map_err(setup_error)?;
        let handler = self.handler().await;
        let outcome = handler.request_as_scoped(principal, scope, &body).await;
        match outcome {
            HandlerOutcome::Response(bytes) => {
                let mut reply: Value = serde_json::from_slice(&bytes).map_err(setup_error)?;
                if request.method == "usage.read" {
                    name_stream_usage_callers(&mut reply)?;
                }
                if request.method == "realtime.token" {
                    self.fixtures
                        .live
                        .called
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                if request.method == "realtime.call_ended" {
                    self.settle_calls().await;
                }
                Ok(reply)
            }
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => Err(SubjectError::refused(
                json!({"code":code, "message":message, "detail":detail}),
            )),
            HandlerOutcome::Error { code, message } => Err(SubjectError::refused(
                json!({"code":code, "message":message}),
            )),
            HandlerOutcome::Streamed => {
                Err(SubjectError::new("unary request unexpectedly streamed"))
            }
        }
    }

    /// Lets what an ended call still sends to its peers get there. The module never
    /// makes a caller wait for it, but the kit counts it at once.
    async fn settle_calls(&self) {
        for _ in 0..256 {
            tokio::task::yield_now().await;
        }
    }

    pub async fn shutdown(&self) -> SubjectResult<()> {
        self.instance
            .lock()
            .await
            .shutdown()
            .await
            .map_err(setup_error)
    }
}

pub fn run_case(name: &str) -> Outcome {
    run_case_on(name, Some(LiveModel::Live1))
}

/// The kit takes one model for each protocol, so Gemini Live Duplex gets a run
/// of its own in place of Live 1.
pub fn run_case_on_duplex(name: &str) -> Outcome {
    run_case_on(name, Some(LiveModel::Duplex1))
}

/// A fresh runtime enables Tokio time without replacing the kit's wall-clock polling.
fn run_case_on(name: &str, gemini_model: Option<LiveModel>) -> Outcome {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("conformance runtime")
        .block_on(async {
            let mut subject = Harness::new().await.expect("conformance subject");
            subject.gemini_model = gemini_model;
            let outcome = kit_run_case(&subject, name).await;
            subject.shutdown().await.expect("conformance shutdown");
            outcome
        })
}

#[async_trait]
impl MediaSubject for Harness {
    fn stream_principal(&self, caller: &str) -> String {
        dictation_principal(caller).to_owned()
    }

    async fn configure_voice_front(&self, _: &str, reason: Option<&str>) -> SubjectResult<()> {
        front::configure(&self.fixtures, reason);
        Ok(())
    }

    /// Sends `voice_front.reply` as the agent orchestrator does. The reply
    /// names the call's first hand-off send id, so it reaches a call only
    /// when that call handed a request off.
    async fn push_voice_front_reply(
        &self,
        principal: &str,
        call_id: &str,
        text: &str,
    ) -> SubjectResult<()> {
        let handler = self.handler().await;
        {
            let mut orchestrated = self.orchestrated.lock().unwrap();
            if !*orchestrated {
                let _ = handler.with_test_orchestrator(KIT_ORCHESTRATOR);
                *orchestrated = true;
            }
        }
        let send_id = cortexkit_role_media::handoff::hand_off_send_id(call_id, principal, 1);
        self.call_as(
            &format!("reserved:{KIT_ORCHESTRATOR}"),
            Request::new(
                "voice_front.reply",
                json!({"agent_id":"agent","session":"kit-head","send_id":send_id,
                    "mid":"kit-message","call_key":"kit-reply","text":text,
                    "has_media":false,"level":"chat"}),
            ),
        )
        .await
        .map(|_| ())
    }

    async fn open_stream(&self, principal: &str, params: Value) -> SubjectResult<()> {
        let principal = dictation_principal(principal);
        let request: cortexkit_role_media::streams::StreamRequest =
            serde_json::from_value(params).map_err(setup_error)?;
        let wait = self
            .fixtures
            .live
            .prepare(&request.model, principal, &request.stream_id);
        let key = (principal.to_owned(), request.stream_id.clone());
        let model = request.model.clone();
        let handler = self.handler().await;
        let _held = if std::mem::take(&mut *self.fixtures.live.refuse.lock().unwrap()) {
            Some(handler.hold_realtime_lane().map_err(setup_error)?)
        } else {
            None
        };
        let mut call = handler
            .open_stream(principal, None, request)
            .map_err(|error| {
                self.fixtures.live.unprepare(&model, principal, &key.1);
                SubjectError::refused(serde_json::to_value(error).unwrap())
            })?;
        if wait {
            match (&mut call.accepted).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    self.fixtures.live.unprepare(&model, principal, &key.1);
                    return Err(SubjectError::refused(serde_json::to_value(error).unwrap()));
                }
                Err(_) => {
                    self.fixtures.live.unprepare(&model, principal, &key.1);
                    let result = (&mut call.answer).await.map_err(setup_error)?;
                    return match result {
                        Err(error) => {
                            Err(SubjectError::refused(serde_json::to_value(error).unwrap()))
                        }
                        Ok(_) => Err(SubjectError::new(
                            "stream ended before setup acknowledgement",
                        )),
                    };
                }
            }
        } else {
            // Settle an immediate routing refusal without waiting on a deliberately held vendor.
            tokio::task::yield_now().await;
            if let Ok(Err(error)) = call.answer.try_recv() {
                self.fixtures.live.unprepare(&model, principal, &key.1);
                return Err(SubjectError::refused(serde_json::to_value(error).unwrap()));
            }
        }
        self.fixtures.live.streams.lock().await.insert(
            key,
            live::Observation {
                call,
                terminal: None,
                closed: false,
            },
        );
        Ok(())
    }

    async fn poll_stream(
        &self,
        principal: &str,
        stream_id: &str,
    ) -> SubjectResult<cortexkit_role_media_conformance::subject::StreamObservation> {
        let registered = dictation_principal(principal);
        let observed = self.fixtures.live.observe(registered, stream_id).await?;
        if registered != principal {
            if let Some(id) = observed
                .answer
                .as_ref()
                .and_then(|answer| answer["result"]["output_object"]["object_id"].as_str())
            {
                self.dictation_objects
                    .lock()
                    .unwrap()
                    .insert(id.into(), principal.into());
            }
        }
        Ok(observed)
    }

    async fn stream_audio_inputs(
        &self,
        principal: &str,
        stream_id: &str,
    ) -> SubjectResult<Vec<Vec<u8>>> {
        Ok(self
            .fixtures
            .live
            .audio(dictation_principal(principal), stream_id))
    }

    async fn close_stream(&self, principal: &str, stream_id: &str) -> SubjectResult<()> {
        let principal = dictation_principal(principal);
        if let Some(observed) = self
            .fixtures
            .live
            .streams
            .lock()
            .await
            .get_mut(&(principal.into(), stream_id.into()))
        {
            observed.call.cancel();
        }
        tokio::task::yield_now().await;
        Ok(())
    }

    async fn refuse_next_stream(&self, code: &str) -> SubjectResult<()> {
        if code != "realtime_lane_full" {
            return Err(SubjectError::new(
                "refuse_next_stream only accepts realtime_lane_full",
            ));
        }
        *self.fixtures.live.refuse.lock().unwrap() = true;
        Ok(())
    }

    async fn open_watch(&self, principal: &str, call_id: &str) -> SubjectResult<()> {
        let watch = self
            .handler()
            .await
            .open_watch(
                principal,
                cortexkit_role_media::realtime::WatchRequest::new(call_id.into()),
            )
            .map_err(|error| SubjectError::refused(serde_json::to_value(error).unwrap()))?;
        self.fixtures
            .live
            .watches
            .lock()
            .unwrap()
            .insert((principal.into(), call_id.into()), watch);
        Ok(())
    }

    async fn poll_watch(&self, principal: &str, call_id: &str) -> SubjectResult<Vec<Value>> {
        tokio::task::yield_now().await;
        let mut watches = self.fixtures.live.watches.lock().unwrap();
        let watch = watches
            .get_mut(&(principal.into(), call_id.into()))
            .ok_or_else(|| SubjectError::new("watch not opened"))?;
        let mut events = Vec::new();
        for event in std::mem::take(&mut watch.replay) {
            events.push(
                serde_json::to_value(Handler::watch_answer(watch, event)).map_err(setup_error)?,
            );
        }
        while let Ok(event) = watch.events.try_recv() {
            events.push(
                serde_json::to_value(Handler::watch_answer(watch, event)).map_err(setup_error)?,
            );
        }
        Ok(events)
    }
    fn capabilities(&self) -> Capabilities {
        let capabilities = Capabilities::new()
            .with_jobs_survive_restart(true)
            .with_retries_transient(false)
            .with_has_speech_check(false)
            .with_vendor_job_kind(Kind::Transcribe)
            .with_openai_live_model("gpt-live-1.2");
        match self.gemini_model {
            Some(model) => capabilities.with_gemini_live_model(model.name()),
            None => capabilities,
        }
    }

    async fn configure_engines(&self, engines: Vec<Engine>) -> SubjectResult<()> {
        let catalog = EngineCatalog::from_engines(engines);
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        *self.fixtures.catalog.write().unwrap() = catalog;
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        *self.orchestrated.lock().unwrap() = false;
        Ok(())
    }

    async fn engine_declaration(&self) -> SubjectResult<Vec<Engine>> {
        let manifest = self.instance.lock().await.manifest().map_err(setup_error)?;
        let manifest = serde_json::to_value(manifest).map_err(setup_error)?;
        serde_json::from_value(
            manifest["role_declarations"]["media-provider/v1"]["engines"].clone(),
        )
        .map_err(setup_error)
    }

    async fn configure_preferred(&self, preferred: Vec<PreferredEngine>) -> SubjectResult<()> {
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        {
            let mut catalog = self.fixtures.catalog.write().unwrap();
            *catalog = EngineCatalog::new(catalog.facts.clone().with_preferred(preferred));
        }
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        *self.orchestrated.lock().unwrap() = false;
        Ok(())
    }

    async fn preferred_declaration(&self) -> SubjectResult<Vec<PreferredEngine>> {
        let manifest = self.instance.lock().await.manifest().map_err(setup_error)?;
        let manifest = serde_json::to_value(manifest).map_err(setup_error)?;
        serde_json::from_value(
            manifest["role_declarations"]["media-provider/v1"]["preferred"].clone(),
        )
        .map_err(setup_error)
    }

    async fn declares_preferred(&self) -> SubjectResult<bool> {
        let manifest = self.instance.lock().await.manifest().map_err(setup_error)?;
        let manifest = serde_json::to_value(manifest).map_err(setup_error)?;
        Ok(manifest["role_declarations"]["media-provider/v1"]
            .get("preferred")
            .is_some())
    }
    async fn configure_peers(
        &self,
        routing: RecordingRoutingPeer,
        vendor: RecordingVendor,
    ) -> SubjectResult<()> {
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        *self.fixtures.routing.write().unwrap() = RoutingPeerFake::new(routing);
        *self.fixtures.vendor.write().unwrap() = vendor;
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        *self.orchestrated.lock().unwrap() = false;
        Ok(())
    }

    async fn configure_principals(&self, principals: Principals) -> SubjectResult<()> {
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        let owners = principals
            .agents
            .iter()
            .map(|agent| (agent.agent_id.clone(), agent.owner.clone()))
            .collect();
        let readers = principals
            .agents
            .iter()
            .map(|agent| (agent.agent_id.clone(), agent.context_readers.clone()))
            .collect();
        *self.fixtures.usage_reader.write().unwrap() = Some(principals.usage_reader);
        self.fixtures.inputs.configure_agents(&principals.agents);
        front::configure(&self.fixtures, None);
        for agent in &principals.agents {
            self.fixtures
                .packs
                .write()
                .unwrap()
                .entry((agent.agent_id.clone(), "front".into()))
                .or_insert_with(|| {
                    json!({
                        "version":"invented-front-v1", "persona":"Invented agent persona",
                        "memories":[], "board":{}, "recent":[], "built_at_ms":0, "privacy":{}
                    })
                });
        }
        *self.fixtures.access.write().unwrap() = (owners, readers);
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        *self.orchestrated.lock().unwrap() = false;
        Ok(())
    }

    async fn call_as(&self, principal: &str, request: Request) -> SubjectResult<Value> {
        self.call_as_scoped(principal, None, request).await
    }

    async fn configure_pack(
        &self,
        agent_id: &str,
        purpose: &str,
        pack: Value,
    ) -> SubjectResult<()> {
        self.instance
            .lock()
            .await
            .configure_pack(agent_id, purpose, pack.clone())
            .await
            .map_err(setup_error)?;
        self.fixtures
            .packs
            .write()
            .unwrap()
            .insert((agent_id.into(), purpose.into()), pack);
        Ok(())
    }

    /// Changes the rules the running services enforce. A restart would not do:
    /// it ends a running call, and the kit checks that the rule alone doesn't.
    async fn configure_media_rule(&self, kind: Kind, rule: MediaPrivacy) -> SubjectResult<()> {
        let rules = self.fixtures.media_rules.read().unwrap().clone();
        let rules = rules
            .ok_or_else(|| SubjectError::new("only the real assembly enforces media rules"))?;
        let rule = PrivacyRule::new(rule, false);
        // Keep the choice for the next instance, as the settings file does.
        self.fixtures
            .config
            .write()
            .unwrap()
            .privacy
            .insert(kind.clone(), rule.clone());
        rules.set(kind, Some(rule));
        Ok(())
    }

    async fn script_engine(&self, model: &str, script: Script) -> SubjectResult<()> {
        self.fixtures.live.script(model, script.clone());
        self.fixtures.engine.script_engine(model, script);
        Ok(())
    }

    async fn engine_inputs(&self, model: &str) -> SubjectResult<Vec<Value>> {
        Ok(self.fixtures.engine.engine_inputs(model))
    }

    async fn hold_engine(&self, model: &str) -> SubjectResult<()> {
        if self
            .fixtures
            .catalog
            .read()
            .unwrap()
            .facts
            .engines
            .iter()
            .any(|engine| {
                engine.model == model
                    && engine.kind == cortexkit_role_media::describe::Kind::StreamTranscribe
            })
        {
            self.fixtures.live.held.lock().unwrap().insert(model.into());
            return Ok(());
        }
        self.fixtures.held.write().unwrap().insert(model.to_owned());
        self.handler()
            .await
            .set_model_available(model, false)
            .await
            .map_err(setup_error)?;
        self.fixtures.engine.hold_engine(model);
        Ok(())
    }

    async fn release_engine(&self, model: &str) -> SubjectResult<()> {
        self.fixtures.live.release(model);
        self.fixtures.engine.release_engine(model);
        self.fixtures.held.write().unwrap().remove(model);
        self.handler()
            .await
            .set_model_available(model, true)
            .await
            .map_err(setup_error)?;
        self.instance
            .lock()
            .await
            .settle()
            .await
            .map_err(setup_error)
    }

    async fn restart(&self) -> SubjectResult<()> {
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        *self.orchestrated.lock().unwrap() = false;
        self.settle_calls().await;
        Ok(())
    }

    async fn advance_clock(&self, ms: u64) -> SubjectResult<()> {
        if !self.fixtures.live.has_work().await {
            return self
                .handler()
                .await
                .advance_clock(ms, |delta| self.fixtures.clock.advance_by(delta))
                .await
                .map_err(setup_error);
        }
        // Keep asynchronous stream/call timers on the same clock as durable job timers.
        // Small steps let renewal run before an admission's expiry, just as in real time.
        tokio::time::pause();
        let handler = self.handler().await;
        let mut remaining = ms;
        let mut result = Ok(());
        while remaining > 0 {
            let delta = remaining.min(10);
            result = handler
                .advance_clock(delta, |delta| self.fixtures.clock.advance_by(delta))
                .await
                .map_err(setup_error);
            if result.is_err() {
                break;
            }
            tokio::time::advance(std::time::Duration::from_millis(delta)).await;
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            remaining -= delta;
        }
        tokio::time::resume();
        self.settle_calls().await;
        result
    }

    async fn seed_usage_entry(&self, bytes: Vec<u8>) -> SubjectResult<()> {
        self.instance
            .lock()
            .await
            .seed_usage_entry(bytes)
            .await
            .map_err(setup_error)
    }
}
