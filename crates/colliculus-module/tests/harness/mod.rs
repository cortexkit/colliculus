//! In-process adapter: wire answers always come from the module's handler.
// Each integration-test crate uses only part of this shared conformance adapter.
#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, RwLock},
};

use async_trait::async_trait;
use colliculus_core::{clock::Clock, store::Store};
use colliculus_engines::engine::fake::ScriptedEngine;
use colliculus_module::{
    config::Config,
    describe::EngineCatalog,
    peers::fake::{RecordingContextInputs, RecordingVault, RoutingPeerFake},
    service::{migrate, Handler, Services},
};
use cortexkit_role_media::{
    describe::{Describe, Engine, Group},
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
mod inputs;
mod real;
#[cfg(test)]
mod tests;

pub use inputs::HarnessInputs;

pub fn empty_services(fixtures: &Fixtures) -> Services {
    empty::services(fixtures)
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
    pub directory: Arc<tempfile::TempDir>,
    pub store: Arc<Mutex<Store>>,
    pub config: Arc<RwLock<Config>>,
    pub clock: PeerClock,
    pub engine: Arc<ScriptedEngine>,
    pub vault: Arc<RecordingVault>,
    pub inputs: Arc<HarnessInputs>,
    pub routing: Arc<RwLock<RoutingPeerFake>>,
    pub vendor: Arc<RwLock<RecordingVendor>>,
    pub catalog: Arc<RwLock<EngineCatalog>>,
    access: Arc<RwLock<Access>>,
    packs: Arc<RwLock<Packs>>,
    held: Arc<RwLock<BTreeSet<String>>>,
}

pub type ServiceFactory = Arc<dyn Fn(&Fixtures) -> Services + Send + Sync>;

pub struct Harness {
    pub fixtures: Fixtures,
    factory: ServiceFactory,
    instance: tokio::sync::Mutex<Handler>,
}

fn setup_error(error: impl std::fmt::Debug) -> SubjectError {
    SubjectError::new(format!("{error:?}"))
}

/// Opens the `{"result": <answer>}` envelope a real caller receives, refusing
/// a bare reply or extra keys so the kit checks the wire shape, not a looser one.
fn unwrap_result(bytes: &[u8]) -> SubjectResult<Value> {
    match serde_json::from_slice::<Value>(bytes).map_err(setup_error)? {
        Value::Object(mut body) if body.len() == 1 && body.contains_key("result") => {
            Ok(body.remove("result").unwrap_or(Value::Null))
        }
        other => Err(setup_error(format!(
            "reply is not a result envelope: {other}"
        ))),
    }
}

impl Harness {
    pub async fn new() -> SubjectResult<Self> {
        Self::with_factory(Arc::new(real::services)).await
    }

    pub async fn with_factory(factory: ServiceFactory) -> SubjectResult<Self> {
        let directory = Arc::new(tempfile::tempdir().map_err(setup_error)?);
        let mut store = Store::open(directory.path().join("media.sqlite")).map_err(setup_error)?;
        migrate(&mut store).map_err(setup_error)?;
        let routing = Arc::new(RwLock::new(RoutingPeerFake::new(
            RecordingRoutingPeer::new(),
        )));
        let fixtures = Fixtures {
            directory,
            store: Arc::new(Mutex::new(store)),
            config: Arc::new(RwLock::new(Config {
                bias_forwarding: true,
                ..Config::default()
            })),
            clock: PeerClock(routing.clone()),
            engine: Arc::new(ScriptedEngine::new()),
            vault: Arc::new(RecordingVault::new()),
            inputs: Arc::new(HarnessInputs::new(RecordingContextInputs::new())),
            routing,
            vendor: Arc::new(RwLock::new(RecordingVendor::new())),
            catalog: Arc::new(RwLock::new(EngineCatalog::default())),
            access: Arc::default(),
            packs: Arc::default(),
            held: Arc::default(),
        };
        let handler = Self::start(&fixtures, &factory).await?;
        Ok(Self {
            fixtures,
            factory,
            instance: tokio::sync::Mutex::new(handler),
        })
    }

    async fn start(fixtures: &Fixtures, factory: &ServiceFactory) -> SubjectResult<Handler> {
        let mut services = factory(fixtures);
        services.clock = Arc::new(fixtures.clock.clone());
        let handler = Handler::with_catalog(services, fixtures.catalog.read().unwrap().clone());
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

    pub async fn shutdown(&self) -> SubjectResult<()> {
        self.instance
            .lock()
            .await
            .shutdown()
            .await
            .map_err(setup_error)
    }
}

/// A fresh runtime enables Tokio time without replacing the kit's wall-clock polling.
pub fn run_case(name: &str) -> Outcome {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("conformance runtime")
        .block_on(async {
            let subject = Harness::new().await.expect("conformance subject");
            let outcome = kit_run_case(&subject, name).await;
            subject.shutdown().await.expect("conformance shutdown");
            outcome
        })
}

#[async_trait]
impl MediaSubject for Harness {
    fn capabilities(&self) -> Capabilities {
        Capabilities::new()
            .with_jobs_survive_restart(true)
            .with_retries_transient(false)
            .with_has_speech_check(false)
    }

    async fn configure_engines(&self, engines: Vec<Engine>) -> SubjectResult<()> {
        let providers = engines
            .iter()
            .map(|engine| engine.provider.clone())
            .chain(["fixture".into(), "local".into()])
            .collect::<BTreeSet<_>>();
        let catalog = EngineCatalog::new(
            Describe::new(
                vec![
                    Group::Jobs,
                    Group::UsageFeed,
                    Group::BiasPacks,
                    Group::StreamTranscribe,
                ],
                engines,
            )
            .with_jobs_survive_restart(true),
        );
        let mut instance = self.instance.lock().await;
        instance.shutdown().await.map_err(setup_error)?;
        self.fixtures.config.write().unwrap().bias_remote_providers =
            providers.into_iter().collect();
        *self.fixtures.catalog.write().unwrap() = catalog;
        // Concrete services may snapshot immutable startup config in their constructors.
        *instance = Self::start(&self.fixtures, &self.factory).await?;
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
        {
            let mut config = self.fixtures.config.write().unwrap();
            config.usage_reader = principals.usage_reader.clone();
            config.context_readers = principals
                .agents
                .iter()
                .flat_map(|agent| agent.context_readers.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        self.fixtures.inputs.configure_agents(&principals.agents);
        *self.fixtures.access.write().unwrap() = (owners, readers);
        *instance = Self::start(&self.fixtures, &self.factory).await?;
        Ok(())
    }

    async fn call_as(&self, principal: &str, request: Request) -> SubjectResult<Value> {
        let body = serde_json::to_vec(&json!({"method":request.method, "params":request.params}))
            .map_err(setup_error)?;
        let handler = self.handler().await;
        match handler.request_as(principal, &body).await {
            HandlerOutcome::Response(bytes) => unwrap_result(&bytes),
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

    async fn script_engine(&self, model: &str, script: Script) -> SubjectResult<()> {
        self.fixtures.engine.script_engine(model, script);
        Ok(())
    }

    async fn engine_inputs(&self, model: &str) -> SubjectResult<Vec<Value>> {
        Ok(self.fixtures.engine.engine_inputs(model))
    }

    async fn hold_engine(&self, model: &str) -> SubjectResult<()> {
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
        Ok(())
    }

    async fn advance_clock(&self, ms: u64) -> SubjectResult<()> {
        self.instance
            .lock()
            .await
            .advance_clock(ms, |delta| self.fixtures.clock.advance_by(delta))
            .await
            .map_err(setup_error)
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
