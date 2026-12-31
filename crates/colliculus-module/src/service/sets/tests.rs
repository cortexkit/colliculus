use super::*;
use crate::{
    catalog::{fake::RecordingCatalog, CatalogAnswer, CatalogEntry, CatalogError},
    config::{Config, LocalSpeechModel},
    peers::{
        bus::{wakes::Wake, BusSession, Delivery, Event},
        fake::{
            bus::{RecordingBus, RecordingSettlement},
            LocalAiFake, RecordingVault, RoutingPeerFake, VaultCall, VaultListReply,
        },
    },
    service::{migrate, AssemblyInputs, Handler},
    vault::{ListedKey, ScopedVault},
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{clock::SystemClock, context::StubContext, store::Store};
use colliculus_engines::{engine::fake::ScriptedEngine, rows::compiled_rows};
use cortexkit_role_media::describe::Engine;
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use serde::Deserialize;
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};
use subc_client_rs::ModuleHandler;
use tokio::sync::watch;

const SEED: &str = include_str!("../../../../colliculus-engines/src/rows/seed-fixture.json");
const BATCH1: &str = include_str!("../../../../colliculus-engines/src/rows/fusiform-batch1.json");

fn bus_event(module: &str, event: &str, body: &str, headers: &[(&str, &str)]) -> Event {
    Event {
        module: module.into(),
        event: event.into(),
        version: 1,
        body: body.into(),
        headers: headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    }
}

fn catalog_changed() -> Event {
    bus_event(
        "fusiform",
        "catalog_changed",
        r#"{"catalog_version":9}"#,
        &[],
    )
}

fn deliver(bus: &RecordingBus, event: Result<Event, &'static str>) -> Arc<RecordingSettlement> {
    let settlement = Arc::new(RecordingSettlement::default());
    bus.push(Delivery {
        event,
        settlement: Box::new(settlement.clone()),
    });
    settlement
}

fn read_bus(bus: &Arc<RecordingBus>, handler: &Handler) -> tokio::task::JoinHandle<()> {
    let session = BusSession::default();
    session.install(bus.clone());
    let handler = handler.clone();
    tokio::spawn(async move { session.run_reader(&handler).await })
}

async fn reached_one(count: &AtomicUsize) {
    for _ in 0..10_000 {
        if count.load(Ordering::Acquire) == 1 {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the event was not settled");
}

#[tokio::test]
async fn bus_catalog_delivery_acks_after_refresh_and_terminates_unknown_and_malformed_records() {
    let f = Fixture::new();
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let before = f.source.calls().len();
    let release = f.source.push_blocked(Err(CatalogError::Unavailable));
    let bus = Arc::new(RecordingBus::default());
    let catalog = deliver(&bus, Ok(catalog_changed()));
    let unknown = deliver(&bus, Ok(bus_event("fusiform", "unknown", "{}", &[])));
    let malformed = deliver(&bus, Err("bad_subject"));
    let task = read_bus(&bus, &handler);
    f.source.wait_for_calls(before + 1).await;
    reached_one(&unknown.terms).await;
    reached_one(&malformed.terms).await;
    assert_eq!(catalog.acks.load(Ordering::Acquire), 0);
    release.add_permits(1);
    reached_one(&catalog.acks).await;
    assert_eq!(catalog.terms.load(Ordering::Acquire), 0);
    let models: std::collections::BTreeSet<_> = f
        .rows
        .iter()
        .map(|r| (&r.engine.provider, &r.engine.model))
        .collect();
    assert_eq!(f.source.calls().len(), before + models.len());
    task.abort();
    let _ = task.await;
    assert_eq!(
        handler.shutdown().await.unwrap_err().message,
        "context.shutdown is not implemented"
    );
}

#[tokio::test]
async fn call_news_passes_a_slow_catalog_refresh_and_waiting_catalog_events_share_the_next() {
    let f = Fixture::new();
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let before = f.source.calls().len();
    let release = f.source.push_blocked(Err(CatalogError::Unavailable));
    let bus = Arc::new(RecordingBus::default());
    let first = deliver(&bus, Ok(catalog_changed()));
    let task = read_bus(&bus, &handler);
    f.source.wait_for_calls(before + 1).await;

    let waiting = [(); 3].map(|()| deliver(&bus, Ok(catalog_changed())));
    let trust = json!({"state":"verified","id":SECOND_TRUST}).to_string();
    for event in [
        bus_event(
            "thalamus-harness",
            "turn_ended",
            "{}",
            &[("session_ref", "invented-session")],
        ),
        bus_event(
            "prefrontal",
            "board_changed",
            r#"{"agent_id":"no-live-call","seq":1}"#,
            &[],
        ),
        bus_event(
            "magic-context",
            "memory_changed",
            "{}",
            &[("revision", "1"), ("level", "global")],
        ),
        // The same event reports a withdrawn catalog, which can't wait either.
        bus_event("fusiform", "catalog_trust", &trust, &[]),
    ] {
        reached_one(&deliver(&bus, Ok(event)).acks).await;
    }
    for catalog in std::iter::once(&first).chain(&waiting) {
        assert_eq!(catalog.acks.load(Ordering::Acquire), 0);
    }

    release.add_permits(1);
    for catalog in std::iter::once(&first).chain(&waiting) {
        reached_one(&catalog.acks).await;
    }
    // One refresh for the first event and one more for the three that followed.
    assert_eq!(f.source.calls().len(), before + 2 * f.rows.len());
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn shutdown_does_not_wait_for_a_catalog_refresh_and_leaves_its_event_unconfirmed() {
    let f = Fixture::new();
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let before = f.source.calls().len();
    let _never_released = f.source.push_blocked(Err(CatalogError::Unavailable));
    let bus = Arc::new(RecordingBus::default());
    let catalog = deliver(&bus, Ok(catalog_changed()));
    let task = read_bus(&bus, &handler);
    f.source.wait_for_calls(before + 1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        handler.shutdown().await.unwrap_err().message,
        "context.shutdown is not implemented"
    );
    assert_eq!(catalog.acks.load(Ordering::Acquire), 0);
    assert_eq!(catalog.terms.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn a_request_that_names_no_model_never_looks_at_the_declared_engines() {
    let f = Fixture::new();
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let facts = f.sets.declared();
    let (answered, answer) = std::sync::mpsc::channel();
    let held = facts.write().unwrap();
    std::thread::spawn(move || {
        let outcome = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(handler.request_as(
                "direct",
                br#"{"method":"media.status","params":{"job_id":"invented-job"}}"#,
            ));
        let _ = answered.send(outcome);
    });
    // Looking at the engines would block for as long as they are held here.
    let outcome = answer
        .recv_timeout(Duration::from_secs(30))
        .expect("the request waited for the declared engines");
    drop(held);
    assert!(matches!(
        outcome,
        subc_client_rs::HandlerOutcome::ErrorWithDetail { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn missing_bus_durable_retries_without_blocking_snapshot_recovery_or_health() {
    let f = Fixture::new();
    let declared = f.sets.initialize().await.unwrap();
    let bus = Arc::new(BusSession::default());
    let fake = Arc::new(RecordingBus::default());
    fake.attach_failed.store(true, Ordering::Release);
    bus.install(fake.clone());
    let handler = f.handler(declared).with_bus(bus.clone());
    let task = tokio::spawn({
        let bus = bus.clone();
        let handler = handler.clone();
        async move { bus.run_reader(&handler).await }
    });
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    handler.recover().await.unwrap();
    let health = handler.health().await;
    assert_eq!(health.status, subc_client_rs::HealthStatus::Ok);
    assert!(health.detail.unwrap().contains("fake_not_found"));
    assert_eq!(fake.attachments.load(Ordering::Acquire), 1);
    tokio::time::advance(Duration::from_millis(249)).await;
    assert_eq!(fake.attachments.load(Ordering::Acquire), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fake.attachments.load(Ordering::Acquire), 2);
    fake.attach_failed.store(false, Ordering::Release);
    let receipt = Arc::new(RecordingSettlement::default());
    fake.push(Delivery {
        event: Ok(Event {
            module: "prefrontal-core".into(),
            event: "board_changed".into(),
            version: 1,
            body: br#"{"agent_id":"no-live-call","seq":1}"#.to_vec(),
            headers: Default::default(),
        }),
        settlement: Box::new(receipt.clone()),
    });
    tokio::time::advance(Duration::from_millis(500)).await;
    for _ in 0..100 {
        if receipt.acks.load(Ordering::Acquire) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(receipt.acks.load(Ordering::Acquire), 1);
    assert!(bus.health().contains("\"reader_attached\":true"));
    task.abort();
    let _ = task.await;
    assert_eq!(
        handler.shutdown().await.unwrap_err().message,
        "context.shutdown is not implemented"
    );
}

#[derive(Deserialize)]
struct CatalogFixture {
    engines: Vec<CatalogEngine>,
}

#[derive(Deserialize)]
struct CatalogEngine {
    provider: String,
    model: String,
    wire_api: String,
    rate_keys: Vec<String>,
    url: String,
}

impl CatalogEngine {
    fn row<'a>(&self, rows: &'a [EngineRow]) -> Option<&'a EngineRow> {
        rows.iter()
            .find(|row| row.engine.provider == self.provider && row.engine.model == self.model)
    }

    fn priced(&self) -> CatalogAnswer {
        CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(10),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some(self.wire_api.clone()),
                price_states: self
                    .rate_keys
                    .iter()
                    .map(|key| (key.clone(), "priced".into()))
                    .collect(),
            }),
        }
    }

    fn host_allowed_key(&self) -> ListedKey {
        let mut listed = key(&self.provider);
        listed.hosts = Some(vec![reqwest::Url::parse(&self.url)
            .unwrap()
            .host_str()
            .unwrap()
            .into()]);
        listed
    }
}

fn catalog_fixture(source: &str) -> Vec<CatalogEngine> {
    serde_json::from_str::<CatalogFixture>(source)
        .unwrap()
        .engines
}

fn present_batch1_rows() -> Vec<(EngineRow, CatalogEngine)> {
    // Some fixture entries are not compiled yet. Match by provider/model so
    // newly compiled engines automatically use the pinned catalog facts.
    let rows = compiled_rows().unwrap();
    catalog_fixture(BATCH1)
        .into_iter()
        .filter_map(|entry| entry.row(&rows).cloned().map(|row| (row, entry)))
        .collect()
}

struct Publisher {
    calls: Mutex<Vec<Vec<Engine>>>,
    /// The ordered `preferred` list of each declaration, empty if none go first.
    preferred: Mutex<Vec<serde_json::Value>>,
    online_models: Mutex<Vec<Option<OnlineVoiceModel>>>,
    changed: watch::Sender<usize>,
    result: Mutex<PublishResult>,
    unannounced: std::sync::atomic::AtomicBool,
}

impl Default for Publisher {
    fn default() -> Self {
        Self {
            calls: Mutex::default(),
            preferred: Mutex::default(),
            online_models: Mutex::default(),
            changed: watch::channel(0).0,
            result: Mutex::new(PublishResult::Accepted),
            unannounced: Default::default(),
        }
    }
}

#[async_trait]
impl EngineSetPublisher for Publisher {
    fn unannounced(&self) -> bool {
        self.unannounced.load(Ordering::Acquire)
    }

    async fn publish(
        &self,
        catalog: &EngineCatalog,
        voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult {
        self.online_models.lock().unwrap().push(voice_message_model);
        self.preferred
            .lock()
            .unwrap()
            .push(catalog.declaration().unwrap()["preferred"].clone());
        let count = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(catalog.facts.engines.clone());
            calls.len()
        };
        self.changed.send_replace(count);
        *self.result.lock().unwrap()
    }
}

impl Publisher {
    async fn wait_for(&self, expected: &[Engine]) {
        let mut changed = self.changed.subscribe();
        loop {
            if self
                .calls
                .lock()
                .unwrap()
                .last()
                .is_some_and(|engines| engines == expected)
            {
                return;
            }
            changed.changed().await.unwrap();
        }
    }
}

fn key(provider: &str) -> ListedKey {
    ListedKey {
        credential_id: "invented-inventory-id".into(),
        provider_ids: vec![provider.into()],
        fusiform_provider_id: None,
        usable: true,
        hosts: None,
    }
}

fn platform_key() -> ListedKey {
    ListedKey {
        credential_id: "fixture-credential".into(),
        fusiform_provider_id: Some("openai".into()),
        ..key("openai-platform")
    }
}

fn priced(row: &EngineRow) -> CatalogAnswer {
    catalog_fixture(SEED)
        .into_iter()
        .find(|entry| entry.row(std::slice::from_ref(row)).is_some())
        .expect("seed row must have catalog facts")
        .priced()
}

struct Fixture {
    rows: Vec<EngineRow>,
    vault: Arc<RecordingVault>,
    source: Arc<RecordingCatalog>,
    catalog: Arc<CatalogService>,
    store: Arc<Mutex<Store>>,
    publisher: Arc<Publisher>,
    sets: Arc<EngineSets>,
    trust: Arc<crate::catalog::fake::ScriptedTrust>,
}

impl Fixture {
    fn new() -> Self {
        let compiled = compiled_rows().unwrap();
        let entries = catalog_fixture(SEED);
        let rows = entries
            .iter()
            .map(|entry| {
                entry
                    .row(&compiled)
                    .expect("seed row must be compiled")
                    .clone()
            })
            .collect();
        Self::from_catalog_fixture(rows, &entries)
    }

    /// Beside the cloud engines, a Local AI Engine that has no model yet.
    async fn with_local_ai() -> (Self, Arc<LocalAiFake>, Arc<LocalSpeech>) {
        let mut f = Self::new();
        let fake = Arc::new(LocalAiFake::default());
        let speech = fake.client();
        speech.configure(VoiceMessageModel::Automatic);
        speech.refresh().await;
        f.sets = Arc::new(
            EngineSets::new(
                f.rows.clone(),
                Arc::new(ScopedVault::new(f.vault.clone())),
                f.catalog.clone(),
                f.publisher.clone(),
            )
            .with_local_speech(speech.clone()),
        );
        (f, fake, speech)
    }

    fn from_catalog_fixture(rows: Vec<EngineRow>, entries: &[CatalogEngine]) -> Self {
        let mut store = Store::in_memory().unwrap();
        migrate(&mut store).unwrap();
        let store = Arc::new(Mutex::new(store));
        let vault = Arc::new(RecordingVault::new());
        let source = Arc::new(RecordingCatalog::default());
        for row in &rows {
            let entry = entries
                .iter()
                .find(|entry| entry.row(std::slice::from_ref(row)).is_some())
                .expect("row must have fixture catalog facts");
            source.set(&row.engine.provider, &row.engine.model, entry.priced());
        }
        let trust = crate::catalog::fake::ScriptedTrust::verified();
        let catalog = Arc::new(
            CatalogService::new(store.clone(), source.clone(), trust.clone()).with_rows(&rows),
        );
        let publisher = Arc::new(Publisher::default());
        let sets = Arc::new(EngineSets::new(
            rows.clone(),
            Arc::new(ScopedVault::new(vault.clone())),
            catalog.clone(),
            publisher.clone(),
        ));
        Self {
            rows,
            vault,
            source,
            catalog,
            store,
            publisher,
            sets,
            trust,
        }
    }

    fn keys(&self, keys: Vec<ListedKey>) {
        self.vault.script_list(vec![VaultListReply::Entries(keys)]);
    }

    fn facts(&self) -> cortexkit_role_media::describe::Describe {
        EngineCatalog::from_engines(self.rows.iter().map(|row| row.engine.clone()).collect()).facts
    }

    async fn assert_unavailable(&self, declared: EngineCatalog, reason: &'static str) {
        let [row] = self.rows.as_slice() else {
            panic!("unavailable assertion requires one row")
        };
        let id = format!("{}/{}", row.engine.provider, row.engine.model);
        assert!(declared.facts.engines.is_empty(), "{id}: {reason}");
        let snapshot = self.sets.snapshot().unwrap();
        assert!(snapshot.runnable.is_empty(), "{id}: {reason}");
        assert_eq!(snapshot.unavailable, vec![(id.clone(), reason)]);
        let detail = self.handler(declared).health().await.detail.unwrap();
        assert!(detail.contains("0 engines declared"), "{detail}");
        assert!(
            detail.contains(&format!("{id} unavailable: {reason}")),
            "{detail}"
        );
    }

    fn handler(&self, declared: EngineCatalog) -> Handler {
        self.handler_with_routing(declared, RecordingRoutingPeer::new())
    }

    fn handler_with_routing(&self, declared: EngineCatalog, peer: RecordingRoutingPeer) -> Handler {
        self.handler_with_engine(
            declared,
            peer,
            Config::default(),
            Arc::new(ScriptedEngine::new()),
        )
    }

    fn handler_with_engine(
        &self,
        declared: EngineCatalog,
        peer: RecordingRoutingPeer,
        config: Config,
        engine: Arc<dyn colliculus_engines::engine::Engine>,
    ) -> Handler {
        let services = self.services(&declared, peer, config, engine);
        Handler::with_catalog(services, declared).with_engine_sets(self.sets.clone())
    }

    fn services(
        &self,
        declared: &EngineCatalog,
        peer: RecordingRoutingPeer,
        config: Config,
        engine: Arc<dyn colliculus_engines::engine::Engine>,
    ) -> crate::service::Services {
        use colliculus_core::clock::Clock;
        // The peer counts from zero, so its permissions would have run out long ago.
        peer.advance_clock(SystemClock.now_ms().saturating_sub(peer.now_ms()));
        crate::service::assembly::assemble_with_declared(
            AssemblyInputs {
                voice_front: None,
                stream_engines: None,
                store: self.store.clone(),
                clock: Arc::new(SystemClock),
                routing: Arc::new(RoutingPeerFake::new(peer).client()),
                vault: Arc::new(ScopedVault::new(self.vault.clone())),
                inventory: self.sets.inventory.clone(),
                context: Arc::new(StubContext),
                engines: self
                    .rows
                    .iter()
                    .map(|row| (row.key(), engine.clone()))
                    .collect(),
                rows: self.rows.clone(),
                catalog: self.catalog.clone(),
                facts: declared.facts.engines.clone(),
                config,
            },
            self.sets.clone(),
        )
        .unwrap()
    }
}

#[tokio::test]
async fn openai_declaration_uses_the_vault_account_provider_and_prefers_platform() {
    for (keys, expected) in [
        (vec![key("openai")], "openai"),
        (vec![platform_key()], "openai-platform"),
        (vec![key("openai"), platform_key()], "openai-platform"),
        (vec![platform_key(), key("openai")], "openai-platform"),
    ] {
        let f = Fixture::new();
        f.keys(keys);
        let declared = f.sets.initialize().await.unwrap();
        assert_eq!(declared.facts.engines.len(), 1);
        assert_eq!(declared.facts.engines[0].provider, expected);
        assert_eq!(declared.facts.engines[0].model, "gpt-transcribe");
        assert_eq!(
            f.sets.snapshot().unwrap().runnable[0].engine.provider,
            "openai"
        );
        assert_eq!(f.source.calls()[0].0, "openai");
        let handler = f.handler(declared);
        let declaration = &handler.manifest().unwrap().role_declarations["media-provider/v1"];
        assert_eq!(declaration["engines"][0]["provider"], expected);
    }
}

#[tokio::test]
async fn openai_platform_job_routes_to_its_key_but_uses_openai_catalog_privacy_and_usage() {
    use colliculus_engines::engine::{
        ClassifiedOutcome, EngineFailure, EngineReport, EngineRequest,
    };
    use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};

    #[derive(Default)]
    struct Probe(Mutex<Vec<(String, usize)>>);

    #[async_trait]
    impl colliculus_engines::engine::Engine for Probe {
        async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
            Ok(request.decoded_duration_ms)
        }

        async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
            self.0
                .lock()
                .unwrap()
                .push((request.url, request.terms.len()));
            assert!(request.credential.is_some());
            Ok(EngineReport::new(
                Err(EngineFailure::Classified {
                    outcome: ClassifiedOutcome::CredentialInvalid,
                    message: "fixture refusal".into(),
                    provider_code: None,
                    retry_after_ms: None,
                }),
                None,
                None,
                request.decoded_duration_ms,
            ))
        }
    }

    let f = Fixture::new();
    f.keys(vec![key("openai"), platform_key()]);
    let declared = f.sets.initialize().await.unwrap();
    let row = f
        .rows
        .iter()
        .find(|row| row.engine.provider == "openai")
        .unwrap();
    let routing = RecordingRoutingPeer::new();
    routing.set_admission_ttl_ms(60_000);
    let mut config = Config::default();
    config.privacy.insert(
        Kind::Transcribe,
        PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
    );
    let engine = Arc::new(Probe::default());
    let handler = f.handler_with_engine(declared, routing.clone(), config, engine.clone());
    let mut request = submission("invented-platform-job", row);
    request["input"]["bias"] = json!({"terms":[{"text":"Juniper","weight":1.0}]});
    let answer = handler
        .dispatch("direct", "media.submit", request, None)
        .await
        .unwrap();
    handler.settle().await.unwrap();

    let admission = routing
        .calls()
        .into_iter()
        .find(|(method, _)| method == "route.account_for")
        .unwrap()
        .1;
    assert_eq!(admission["provider"], "openai-platform");
    assert_eq!(admission["model"], "gpt-transcribe");
    assert_eq!(admission["decision_id"], "invented-decision");
    let status = handler
        .dispatch(
            "direct",
            "media.status",
            json!({"job_id":answer["job_id"]}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(status["failure"]["code"], "credential_invalid", "{status}");
    assert_eq!(
        f.vault.calls(),
        [
            VaultCall::List,
            VaultCall::GetScoped {
                credential_id: "fixture-credential".into()
            },
            VaultCall::ReportAuthFailure {
                credential_id: "fixture-credential".into(),
                record_version: 1,
                provider_status: 401
            },
        ]
    );
    let record: Vec<u8> = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT bytes FROM usage_entries", [], |row| row.get(0))
        .unwrap();
    let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
    assert_eq!(record["job_id"], answer["job_id"]);
    assert_eq!(record["provider"], "openai");
    assert_eq!(record["credential_ref"], "fixture-credential");
    assert_eq!(
        *engine.0.lock().unwrap(),
        [("https://api.openai.com/v1/audio/transcriptions".into(), 1)]
    );
    // The context stub has no shutdown operation; the other owners still drain.
    let _ = handler.shutdown().await;
}

#[tokio::test]
async fn priced_stream_row_is_declared_and_submit_refuses_the_model() {
    let rows: Vec<_> = compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| {
            row.engine.provider == "openai"
                && matches!(
                    row.engine.model.as_str(),
                    "gpt-transcribe" | "gpt-live-transcribe"
                )
        })
        .collect();
    assert_eq!(rows.len(), 2);
    let mut entries = catalog_fixture(SEED);
    entries.push(CatalogEngine {
        provider: "openai".into(),
        model: "gpt-live-transcribe".into(),
        wire_api: "https://api.openai.com/v1".into(),
        rate_keys: vec!["rate.input_audio.per_second".into()],
        url: "https://api.openai.com/v1/realtime".into(),
    });
    let f = Fixture::from_catalog_fixture(rows, &entries);
    f.keys(vec![key("openai")]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(
        declared
            .facts
            .engines
            .iter()
            .map(|engine| (engine.kind.clone(), engine.model.as_str()))
            .collect::<Vec<_>>(),
        [
            (Kind::Transcribe, "gpt-transcribe"),
            (Kind::StreamTranscribe, "gpt-live-transcribe")
        ]
    );
    assert!(
        matches!(f.catalog.record("openai", "gpt-live-transcribe").unwrap().unwrap().value,
        CatalogValue::Entry(entry) if entry.is_priced("rate.input_audio.per_second"))
    );
    assert!(f.sets.snapshot().unwrap().unavailable.is_empty());
    cortexkit_role_media::describe::check_describe(&declared.facts).unwrap();
    let expected = serde_json::to_value(&declared.facts).unwrap();
    let handler = f.handler(declared);
    assert_eq!(
        handler.manifest().unwrap().role_declarations["media-provider/v1"],
        *expected.as_object().unwrap()
    );
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap(),
        expected
    );
    let error = handler.dispatch("direct", "media.submit", json!({
        "client_job_id":"invented-live-job", "kind":"transcribe", "model":"gpt-live-transcribe",
        "decision_id":"invented-decision", "input":{"audio":{"mime":"audio/wav","bytes":4,
            "sha256":"a".repeat(64),"object_id":"invented-object"}}
    }), None).await.unwrap_err();
    let error = serde_json::to_value(error).unwrap();
    assert_eq!(error["code"], "unsupported");
    assert_eq!(error["detail"]["field"], "model");
    assert_eq!(
        f.store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let defaults = crate::describe::describe().unwrap();
    assert!(defaults.engines.iter().any(
        |engine| engine.model == "gpt-live-transcribe" && engine.kind == Kind::StreamTranscribe
    ));
    assert!(defaults
        .engines
        .iter()
        .all(|engine| engine.model != "gemini-3.5-transcribe-live"));
    assert!(defaults
        .engines
        .iter()
        .any(|engine| engine.kind == Kind::Realtime));
    cortexkit_role_media::describe::check_describe(&defaults).unwrap();
    assert_eq!(
        handler.shutdown().await.unwrap_err().code,
        "not_implemented"
    );
}

#[tokio::test]
async fn seed_startup_declares_both_legacy_keyed_engines_with_no_unpriced_rates() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts, f.facts());
    assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
    assert_eq!(f.vault.calls(), vec![VaultCall::List]);
    assert_eq!(f.source.calls().len(), 2);
    let handler = f.handler(declared.clone());
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap(),
        serde_json::to_value(declared.facts).unwrap()
    );
    assert_eq!(
        handler.manifest().unwrap().role_declarations["media-provider/v1"],
        serde_json::to_value(f.facts())
            .unwrap()
            .as_object()
            .unwrap()
            .clone()
    );
}

#[tokio::test]
async fn no_usable_key_never_reads_catalog_or_lists_an_engine() {
    let f = Fixture::new();
    let mut unusable = key("openai");
    unusable.usable = false;
    let mut unmapped = key("google");
    unmapped.provider_ids.clear();
    f.keys(vec![unusable, unmapped]);
    assert!(f.sets.initialize().await.unwrap().facts.engines.is_empty());
    assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
    assert!(f.source.calls().is_empty());
}

#[tokio::test]
async fn missing_and_unpriced_rate_keys_are_listed_bytewise_for_every_admitted_principal() {
    let f = Fixture::new();
    f.keys(vec![key("google"), key("openai")]);
    let openai = &f.rows[0];
    let google = &f.rows[1];
    let mut answer = priced(openai);
    let CatalogValue::Entry(entry) = &mut answer.value else {
        unreachable!()
    };
    entry.price_states.clear();
    f.source
        .set(&openai.engine.provider, &openai.engine.model, answer);
    let mut answer = priced(google);
    let CatalogValue::Entry(entry) = &mut answer.value else {
        unreachable!()
    };
    entry
        .price_states
        .insert(google.rate_keys[0].clone(), "unpriced".into());
    entry.price_states.remove(&google.rate_keys[1]);
    entry
        .price_states
        .insert(google.rate_keys[2].clone(), "stated_zero".into());
    f.source
        .set(&google.engine.provider, &google.engine.model, answer);
    let declared = f.sets.initialize().await.unwrap();
    assert!(declared.facts.engines.is_empty());
    let handler = f.handler(declared);
    let expected = json!({"engines":[
        {"provider":"google","model":"gemini-4-hydrogen","kind":"transcribe","billing_unit":"rate.input"},
        {"provider":"google","model":"gemini-4-hydrogen","kind":"transcribe","billing_unit":"rate.input_audio"},
        {"provider":"openai","model":"gpt-transcribe","kind":"transcribe","billing_unit":"rate.input_audio.per_second"}
    ]});
    for principal in ["direct", "reserved:invented-module", "unverified"] {
        assert_eq!(
            handler
                .dispatch(principal, "colliculus.unpriced_engines", json!({}), None)
                .await
                .unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn retirement_and_host_mismatch_exclude_engines_without_listing_priced_rates() {
    let f = Fixture::new();
    let mut google = key("google");
    google.hosts = Some(vec!["outside.example".into()]);
    f.keys(vec![key("openai"), google]);
    let row = &f.rows[0];
    f.source.set(
        &row.engine.provider,
        &row.engine.model,
        CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(20),
            value: CatalogValue::Tombstone,
        },
    );
    assert!(f.sets.initialize().await.unwrap().facts.engines.is_empty());
    assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
    assert_eq!(
        f.catalog
            .record(&row.engine.provider, &row.engine.model)
            .unwrap()
            .unwrap()
            .value,
        CatalogValue::Tombstone
    );
}

#[tokio::test]
async fn a_single_host_allowed_key_and_stated_zero_are_sufficient() {
    let f = Fixture::new();
    let mut denied = key("openai");
    denied.hosts = Some(vec![]);
    let mut allowed = key("openai");
    allowed.hosts = Some(vec!["API.OPENAI.COM".into()]);
    f.keys(vec![denied, allowed]);
    let row = &f.rows[0];
    let mut answer = priced(row);
    let CatalogValue::Entry(entry) = &mut answer.value else {
        unreachable!()
    };
    entry
        .price_states
        .values_mut()
        .for_each(|state| *state = "stated_zero".into());
    f.source
        .set(&row.engine.provider, &row.engine.model, answer);
    assert_eq!(
        f.sets.initialize().await.unwrap().facts.engines,
        vec![row.engine.clone()]
    );
}

#[tokio::test]
async fn unreachable_catalog_uses_only_durable_records() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let row = &f.rows[0];
    colliculus_core::catalog::apply(
        &f.store.lock().unwrap(),
        &row.engine.provider,
        &row.engine.model,
        &priced(row),
    )
    .unwrap();
    f.source.push(Err(CatalogError::Unavailable));
    f.source.push(Err(CatalogError::Unavailable));
    assert_eq!(
        f.sets.initialize().await.unwrap().facts.engines,
        vec![row.engine.clone()]
    );
    assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
}

#[tokio::test(start_paused = true)]
async fn startup_list_timeout_keeps_empty_media_role_and_refuses_both_models() {
    let f = Fixture::new();
    f.vault.script_list(vec![VaultListReply::Pending]);
    let start = tokio::time::Instant::now();
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(f.sets.inventory.snapshot(), InventorySnapshot::Unknown);
    assert!(f.source.calls().is_empty());
    let mut expected = f.facts();
    expected.engines.clear();
    assert_eq!(declared.facts, expected);
    cortexkit_role_media::describe::check_describe(&declared.facts).unwrap();
    let handler = f.handler(declared);
    let manifest = serde_json::to_value(handler.manifest().unwrap()).unwrap();
    subc_protocol::manifest::validate_hello_role_declarations(&json!({"manifest":manifest}))
        .unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("media-provider/v1")));
    let expected = serde_json::to_value(expected).unwrap();
    assert_eq!(manifest["role_declarations"]["media-provider/v1"], expected);
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap(),
        expected
    );
    for model in ["gpt-transcribe", "gemini-4-hydrogen"] {
        let error = handler.dispatch("direct", "media.submit", json!({
            "client_job_id":"invented-client-job", "kind":"transcribe", "model":model,
            "decision_id":"invented-decision", "input":{"audio":{"mime":"audio/wav","bytes":4,
                "sha256":"a".repeat(64),"object_id":"invented-object"}}
        }), None).await.unwrap_err();
        let error = serde_json::to_value(error).unwrap();
        assert_eq!(error["code"], "unsupported");
        assert_eq!(error["detail"]["field"], "model");
    }
    assert_eq!(f.vault.calls(), vec![VaultCall::List]);
}

#[tokio::test(start_paused = true)]
async fn startup_catalog_reads_are_bounded_and_fall_back_to_stored_records() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let row = &f.rows[0];
    colliculus_core::catalog::apply(
        &f.store.lock().unwrap(),
        &row.engine.provider,
        &row.engine.model,
        &priced(row),
    )
    .unwrap();
    let _first = f.source.push_blocked(Err(CatalogError::Unavailable));
    let _second = f.source.push_blocked(Err(CatalogError::Unavailable));
    let start = tokio::time::Instant::now();
    assert_eq!(
        f.sets.initialize().await.unwrap().facts.engines,
        vec![row.engine.clone()]
    );
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(f.source.calls().len(), 2);
}

async fn settle() {
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
}

async fn published(publisher: &Publisher, engines: &[Engine]) {
    tokio::time::timeout(Duration::from_secs(1), publisher.wait_for(engines))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn inventory_watch_updates_declaration_describe_and_submit_together() {
    let f = Fixture::new();
    f.keys(vec![]);
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let (notice, watch) = RecordingVault::watch_channel();
    f.vault.script_watch(vec![watch]);
    f.keys(vec![]);
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    settle().await;
    let calls = f.source.calls().len();
    assert_eq!(calls, 2);
    f.keys(vec![key("openai")]);
    notice.send(()).unwrap();
    published(&f.publisher, &[f.rows[0].engine.clone()]).await;
    f.source.wait_for_calls(calls + 2).await;
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap()["engines"],
        serde_json::to_value(vec![f.rows[0].engine.clone()]).unwrap()
    );
    let accepted = handler
        .dispatch(
            "direct",
            "media.submit",
            submission("invented-live-job", &f.rows[0]),
            None,
        )
        .await
        .unwrap();
    f.keys(vec![]);
    notice.send(()).unwrap();
    published(&f.publisher, &[]).await;
    assert!(f.sets.snapshot().unwrap().runnable.is_empty());
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap()["engines"],
        json!([])
    );
    let error = handler
        .dispatch(
            "direct",
            "media.submit",
            submission("invented-removed-job", &f.rows[0]),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "unsupported");
    assert_eq!(
        serde_json::to_value(error).unwrap()["detail"]["field"],
        "model"
    );
    assert_eq!(
        handler
            .dispatch(
                "direct",
                "media.submit",
                submission("invented-live-job", &f.rows[0]),
                None
            )
            .await
            .unwrap(),
        accepted
    );
    assert_eq!(
        serde_json::to_value(handler.manifest().unwrap()).unwrap()["role_declarations"]
            ["media-provider/v1"]["engines"],
        json!([])
    );
    drop(notice);
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    assert_eq!(
        handler.shutdown().await.unwrap_err().code,
        "not_implemented"
    );
}

fn submission(id: &str, row: &EngineRow) -> serde_json::Value {
    use cortexkit_role_media_conformance::fixtures::{sha256, AudioFixture};
    let wav = AudioFixture::Silence.wav();
    json!({"client_job_id":id, "kind":"transcribe", "model":row.engine.model,
        "decision_id":"invented-decision", "input":{"audio":{"mime":"audio/wav",
        "bytes":wav.len(), "sha256":sha256(&wav), "data":STANDARD.encode(wav)}}})
}

#[tokio::test(start_paused = true)]
async fn media_submit_preserves_the_refusal_and_names_the_missing_credential() {
    use cortexkit_causes::{Causes, Value};
    use subc_client_rs::HandlerOutcome;

    let f = Fixture::new();
    let row = f
        .rows
        .iter()
        .find(|row| row.engine.provider == "openai")
        .unwrap();
    let params = submission("invented-refused-job", row);
    let body = serde_json::to_vec(&json!({"method":"media.submit","params":params})).unwrap();
    let handler = f.handler(f.sets.declared_catalog().unwrap());
    handler.recover().await.unwrap();

    let HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = handler.request_as("direct", &body).await
    else {
        panic!("the undeclared model must be refused");
    };
    assert_eq!(code, "unsupported");
    assert_eq!(detail["field"], "model");
    assert_eq!(detail["class"], "permanent");
    assert_eq!(detail["reason"], "keys_unread");
    assert_eq!(
        Causes::from_detail(&detail).unwrap().first().code,
        "keys_unreadable"
    );

    let mut unusable = key("openai");
    unusable.usable = false;
    f.keys(vec![unusable]);
    assert!(f.sets.inventory.refresh(f.sets.vault.as_ref()).await);
    let HandlerOutcome::ErrorWithDetail {
        code: blocked_code,
        message: blocked_message,
        detail,
    } = handler.request_as("direct", &body).await
    else {
        panic!("the model with no usable credential must be refused");
    };
    assert_eq!(blocked_code, code);
    assert_eq!(blocked_message, message);
    assert_eq!(detail["field"], "model");
    assert_eq!(detail["class"], "permanent");
    assert_eq!(detail["reason"], "credential_unavailable");
    let causes = Causes::from_detail(&detail).unwrap();
    assert_eq!(causes.first().code, "key_refused");
    assert_eq!(causes.first().values["provider"], Value::thing("openai"));

    let mut scoped_elsewhere = key("openai");
    scoped_elsewhere.hosts = Some(vec!["elsewhere.example".into()]);
    f.keys(vec![scoped_elsewhere]);
    assert!(f.sets.inventory.refresh(f.sets.vault.as_ref()).await);
    f.catalog.refresh(row).await.unwrap();
    let HandlerOutcome::ErrorWithDetail {
        code: blocked_code,
        message: blocked_message,
        detail,
    } = handler.request_as("direct", &body).await
    else {
        panic!("the model with the wrong credential scope must be refused")
    };
    assert_eq!((blocked_code, blocked_message), (code, message));
    assert_eq!(detail["reason"], "credential_scope_mismatch");
    assert_eq!(
        Causes::from_detail(&detail).unwrap().first().code,
        "key_not_for_this"
    );
}

#[tokio::test(start_paused = true)]
async fn live_requests_name_the_credential_problem_without_suggesting_the_wrong_fix() {
    use crate::{
        causes,
        realtime::{Lane, TokenInput},
    };
    use cortexkit_role_media::{
        realtime::{CallProtocol, RealtimePurpose, TokenRequest},
        streams::StreamRequest,
    };

    for (model, protocol) in [
        ("gpt-live-1.2", Some(CallProtocol::OpenAiLive)),
        ("gemini-live-1", Some(CallProtocol::GeminiLive)),
        ("gemini-live-duplex-1", Some(CallProtocol::GeminiLive)),
        ("gpt-live-transcribe", None),
    ] {
        let row = compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.model == model)
            .unwrap();
        let provider = row.engine.provider.clone();
        let base = if provider == "google" {
            "https://generativelanguage.googleapis.com"
        } else {
            "https://api.openai.com"
        };
        let catalog = CatalogEngine {
            provider: provider.clone(),
            model: model.into(),
            wire_api: base.into(),
            rate_keys: row.rate_keys.clone(),
            url: base.into(),
        };
        let f = Fixture::from_catalog_fixture(vec![row.clone()], &[catalog]);
        f.catalog.refresh(&row).await.unwrap();
        let services = f.services(
            &EngineCatalog::default(),
            RecordingRoutingPeer::new(),
            Config::default(),
            Arc::new(ScriptedEngine::new()),
        );
        let lane = Lane::new(std::num::NonZeroUsize::new(1).unwrap());
        for (usable, hosts, reason, cause) in [
            (None, None, "keys_unread", "keys_unreadable"),
            (
                Some(true),
                Some(vec!["elsewhere.example".into()]),
                "credential_scope_mismatch",
                "key_not_for_this",
            ),
            (Some(false), None, "credential_unavailable", "key_refused"),
        ] {
            if let Some(usable) = usable {
                f.keys(vec![ListedKey {
                    usable,
                    hosts,
                    ..key(&provider)
                }]);
                assert!(f.sets.inventory.refresh(f.sets.vault.as_ref()).await);
            }
            let failure = if let Some(protocol) = &protocol {
                let mut request = TokenRequest::new(
                    "invented-call".into(),
                    "invented-agent".into(),
                    RealtimePurpose::VoiceFront,
                    model.into(),
                    "invented-decision".into(),
                )
                .with_protocols(vec![protocol.clone()]);
                if *protocol == CallProtocol::OpenAiLive {
                    request = request
                        .with_offer_sdp("v=0\r\no=- 1 2 IN IP4 192.0.2.10\r\ns=-\r\n".into());
                }
                services
                    .calls
                    .as_ref()
                    .unwrap()
                    .token_from_route(
                        "direct",
                        TokenInput {
                            request,
                            agent: colliculus_core::context::RegisteredAgent {
                                agent_id: "invented-agent".into(),
                                display_name: "Fixture".into(),
                                workspace_id: None,
                            },
                            lane: lane.clone(),
                            device: None,
                            attribution: Default::default(),
                            ttl_ms: Some(120_000),
                            caller: None,
                        },
                    )
                    .await
                    .unwrap_err()
            } else {
                services
                    .streams
                    .as_ref()
                    .unwrap()
                    .open(
                        "direct",
                        StreamRequest::new(
                            "invented-stream".into(),
                            model.into(),
                            "audio/L16;rate=24000;channels=1".into(),
                        )
                        .with_decision_id("invented-decision".into()),
                        &lane,
                        Default::default(),
                    )
                    .err()
                    .expect("dictation must be refused before contacting the provider")
            };
            assert_eq!(failure.code, "engine_unavailable", "{model}: {failure:?}");
            assert_eq!(failure.detail.members["reason"], reason, "{model}");
            assert_eq!(
                causes::for_refusal(&failure, causes::Context::default())
                    .unwrap()
                    .first()
                    .code,
                cause,
                "{model}"
            );
        }
    }
}

#[tokio::test]
async fn not_supported_freezes_hello_facts_and_stops_publication_until_restart() {
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared.clone());
    *f.publisher.result.lock().unwrap() = PublishResult::NotSupported;
    f.keys(vec![]);
    f.sets.inventory.refresh(f.sets.vault.as_ref()).await;
    f.sets.recompute().await.unwrap();
    f.sets.recompute().await.unwrap();
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 1);
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap(),
        serde_json::to_value(declared.facts).unwrap()
    );
}

#[tokio::test]
async fn rejected_or_failed_update_keeps_facts_and_retries_next_recompute() {
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared.clone());
    assert!(f.publisher.calls.lock().unwrap().is_empty());
    f.sets.recompute().await.unwrap();
    assert!(f.publisher.calls.lock().unwrap().is_empty());
    *f.publisher.result.lock().unwrap() = PublishResult::Retry;
    f.keys(vec![]);
    f.sets.inventory.refresh(f.sets.vault.as_ref()).await;
    f.sets.recompute().await.unwrap();
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap(),
        serde_json::to_value(declared.facts).unwrap()
    );
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 1);
    *f.publisher.result.lock().unwrap() = PublishResult::Accepted;
    f.sets.recompute().await.unwrap();
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap()["engines"],
        json!([])
    );
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 2);
    f.sets.recompute().await.unwrap();
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 2);
}

/// Registration names no engine, so the first set must reach the daemon afterwards,
/// also when it doesn't confirm it at once.
#[tokio::test(start_paused = true)]
async fn engines_found_at_startup_are_declared_and_an_unconfirmed_set_is_tried_again() {
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    let found = f.sets.initialize().await.unwrap().facts.engines;
    assert!(!found.is_empty());
    let declared = f.sets.declare().await.unwrap().facts.engines;
    assert_eq!(declared, found);
    f.publisher.wait_for(&found).await;

    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    f.sets.initialize().await.unwrap();
    *f.publisher.result.lock().unwrap() = PublishResult::Retry;
    assert!(f.sets.declare().await.unwrap().facts.engines.is_empty());
    let sets = f.sets.clone();
    let run = tokio::spawn(async move { sets.run().await });
    settle().await;
    *f.publisher.result.lock().unwrap() = PublishResult::Accepted;
    assert!(f.sets.declared().read().unwrap().is_empty());
    tokio::time::advance(UNREAD_RETRY).await;
    settle().await;
    assert_eq!(f.sets.declared().read().unwrap().len(), found.len());
    run.abort();
}

#[tokio::test(start_paused = true)]
async fn a_catalog_still_warming_up_is_retried_before_the_hourly_refresh() {
    // A fresh install starts before the catalog has applied its first release,
    // so every read fails and no record is stored yet.
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    let row = f.rows[0].clone();
    f.source.remove(&row.engine.provider, &row.engine.model);
    assert!(f.sets.initialize().await.unwrap().facts.engines.is_empty());
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    settle().await;
    let calls = f.source.calls().len();
    f.source
        .set(&row.engine.provider, &row.engine.model, priced(&row));
    tokio::time::advance(Duration::from_secs(29)).await;
    settle().await;
    assert_eq!(f.source.calls().len(), calls);
    tokio::time::advance(Duration::from_secs(1)).await;
    published(&f.publisher, std::slice::from_ref(&row.engine)).await;
    // Once a read has succeeded the short timer stops reading that model.
    let read = f.source.calls().len();
    tokio::time::advance(Duration::from_secs(300)).await;
    settle().await;
    assert_eq!(f.source.calls().len(), read);
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn hourly_refresh_publishes_authoritative_price_changes() {
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    f.sets.initialize().await.unwrap();
    let (_notice, watch) = RecordingVault::watch_channel();
    f.vault.script_watch(vec![watch]);
    f.keys(vec![key("openai")]);
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    settle().await;
    let calls = f.source.calls().len();
    assert_eq!(calls, 3);
    let row = &f.rows[0];
    let mut answer = priced(row);
    answer.resolved_at_ms = Some(30);
    let CatalogValue::Entry(entry) = &mut answer.value else {
        unreachable!()
    };
    entry.price_states.clear();
    f.source
        .set(&row.engine.provider, &row.engine.model, answer);
    tokio::time::advance(Duration::from_secs(3_599)).await;
    settle().await;
    assert_eq!(f.source.calls().len(), calls);
    tokio::time::advance(Duration::from_secs(1)).await;
    f.source.wait_for_calls(calls + 2).await;
    published(&f.publisher, &[]).await;
    assert_eq!(f.sets.snapshot().unwrap().unpriced.len(), 1);
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn inventory_retry_without_another_notice_reaches_catalog_and_publisher() {
    let f = Fixture::new();
    f.keys(vec![]);
    f.sets.initialize().await.unwrap();
    let (notice, watch) = RecordingVault::watch_channel();
    f.vault.script_watch(vec![watch]);
    f.keys(vec![]);
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    settle().await;
    f.vault.script_list(vec![
        VaultListReply::Pending,
        VaultListReply::Entries(vec![key("openai")]),
    ]);
    notice.send(()).unwrap();
    settle().await;
    tokio::time::advance(Duration::from_secs(10)).await;
    settle().await;
    assert!(f.sets.snapshot().unwrap().runnable.is_empty());
    tokio::time::advance(Duration::from_secs(5)).await;
    published(&f.publisher, &[f.rows[0].engine.clone()]).await;
    f.source.wait_for_calls(4).await;
    assert_eq!(f.source.calls().len(), 4);
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn unsupported_publisher_reports_no_wire_support() {
    assert_eq!(
        UnsupportedPublisher
            .publish(&EngineCatalog::default(), None)
            .await,
        PublishResult::NotSupported
    );
}

#[tokio::test]
async fn decommissioned_engine_is_undeclared_refused_and_restored() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts, f.facts());
    let routing = RecordingRoutingPeer::new();
    let handler = f.handler_with_routing(declared, routing.clone());
    let google = &f.rows[1];
    let mut answer = priced(google);
    let CatalogValue::Entry(entry) = &mut answer.value else {
        unreachable!()
    };
    entry.decommissioned = true;
    answer.resolved_at_ms = Some(20);
    f.source
        .set(&google.engine.provider, &google.engine.model, answer);
    f.catalog.refresh(google).await.unwrap();
    f.sets.recompute().await.unwrap();
    let expected = vec![f.rows[0].engine.clone()];
    assert_eq!(
        *f.sets.declared().read().unwrap(),
        vec![expected[0].clone().into()]
    );
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap()["engines"],
        serde_json::to_value(&expected).unwrap()
    );
    let detail = handler.health().await.detail.unwrap();
    assert!(
        detail.contains("google/gemini-4-hydrogen unavailable: decommissioned"),
        "{detail}"
    );
    let vault_before = f.vault.calls();
    let routing_before = routing.calls();
    let error = handler
        .dispatch(
            "direct",
            "media.submit",
            submission("invented-decommissioned-job", google),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "unsupported");
    assert_eq!(error.detail.members["field"], "model");
    assert_eq!(routing.calls(), routing_before);
    assert_eq!(f.vault.calls(), vault_before);

    let mut restored = priced(google);
    restored.resolved_at_ms = Some(30);
    f.source
        .set(&google.engine.provider, &google.engine.model, restored);
    f.catalog.refresh(google).await.unwrap();
    f.sets.recompute().await.unwrap();
    assert_eq!(
        f.sets
            .declared()
            .read()
            .unwrap()
            .iter()
            .map(EngineBinding::declaration)
            .collect::<Vec<_>>(),
        f.facts().engines
    );
    assert_eq!(
        handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap()["engines"],
        serde_json::to_value(&f.facts().engines).unwrap()
    );
    assert!(!handler
        .health()
        .await
        .detail
        .unwrap()
        .contains("decommissioned"));
}

/// An engine is declared only when Fusiform's catalog serves its base URL
/// (`wire.api`) and every rate it bills by. Health must name the first reason
/// each engine fails, including a priced row with no base URL, so a
/// post-install check sees why an engine is missing without reading the store.
#[tokio::test]
async fn health_names_each_undeclared_engine_and_why() {
    for address in [None, Some("http://api.openai.com/v1")] {
        health_names_an_engine_without_a_usable_address(address).await;
    }
}

async fn health_names_an_engine_without_a_usable_address(address: Option<&str>) {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let (openai, google) = (&f.rows[0], &f.rows[1]);
    let mut no_base = priced(openai);
    let CatalogValue::Entry(entry) = &mut no_base.value else {
        unreachable!()
    };
    entry.wire_api = address.map(str::to_owned);
    f.source
        .set(&openai.engine.provider, &openai.engine.model, no_base);
    f.source.set(
        &google.engine.provider,
        &google.engine.model,
        CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(20),
            value: CatalogValue::Tombstone,
        },
    );
    let declared = f.sets.initialize().await.unwrap();
    assert!(declared.facts.engines.is_empty());
    let id = |row: &EngineRow| format!("{}/{}", row.engine.provider, row.engine.model);
    assert_eq!(
        f.sets.snapshot().unwrap().unavailable,
        vec![
            (id(openai), "catalog serves no https wire.api"),
            (id(google), "catalog has no such model"),
        ]
    );
    let detail = f.handler(declared).health().await.detail.unwrap();
    assert!(detail.contains("0 engines declared"), "{detail}");
    assert!(
        detail.contains(&format!(
            "{} unavailable: catalog serves no https wire.api",
            id(openai)
        )),
        "{detail}"
    );
}

#[tokio::test]
async fn an_unannounced_call_model_is_declared_again_though_the_engines_are_the_same() {
    let f = Fixture::new();
    f.keys(vec![key("openai")]);
    f.sets.initialize().await.unwrap();
    f.sets.recompute().await.unwrap();
    assert!(f.publisher.calls.lock().unwrap().is_empty());
    f.publisher.unannounced.store(true, Ordering::Release);
    f.sets.recompute().await.unwrap();
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_engine_never_tried_is_named_and_one_switched_off_is_not_offered() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let declared = f.sets.initialize().await.unwrap();
    let handler = f.handler(declared);
    let (openai, google) = (&f.rows[0], &f.rows[1]);
    let id = |row: &EngineRow| format!("{}/{}", row.engine.provider, row.engine.model);
    let health = async || handler.health().await.detail.unwrap();
    let new = format!("; not tried yet: {}, {}", id(openai), id(google));
    let detail = health().await;
    assert!(detail.contains(&new), "{detail}");
    assert!(!detail.contains("unavailable"), "{detail}");

    let sql = |sql: &str| {
        let store = f.store.lock().unwrap();
        store.connection().execute_batch(sql).unwrap();
    };
    for (row, proven, unreadable_in) in [
        (openai, 1, "NULL".to_owned()),
        // Every crate here has the same version.
        (google, 0, format!("'{}'", env!("CARGO_PKG_VERSION"))),
    ] {
        sql(&format!(
            "INSERT INTO engine_trials(provider,model,proven,unreadable_in,off_until)
             VALUES ('{}','{}',{proven},{unreadable_in},unixepoch()+60)",
            row.engine.provider, row.engine.model
        ));
    }
    // Refused at once, also before the declaration has changed.
    let refused = handler
        .dispatch(
            "direct",
            "media.submit",
            submission("invented-job", google),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "engine_unavailable");
    assert_eq!(refused.detail.members["reason"], "unreadable_reply");
    f.sets.recompute().await.unwrap();
    assert_eq!(
        *f.publisher.calls.lock().unwrap(),
        [vec![openai.engine.clone()]]
    );
    let detail = health().await;
    assert!(
        detail.contains(&format!(
            "{} unavailable: {}",
            id(google),
            UnavailableReason::SwitchedOff.text()
        )),
        "{detail}"
    );
    assert!(!detail.contains("not tried yet"), "{detail}");

    sql("UPDATE engine_trials SET unreadable_in='another-version' WHERE proven=0");
    f.sets.recompute().await.unwrap();
    let snapshot = f.sets.snapshot().unwrap();
    assert_eq!(snapshot.runnable.len(), 2);
    assert!(snapshot.untried.is_empty());
}

/// The health count follows the live engine set. An engine the catalog
/// restores after startup must be counted, or health reports fewer engines
/// than the module actually declares.
#[tokio::test]
async fn health_counts_engines_restored_after_startup() {
    let f = Fixture::new();
    f.keys(vec![key("openai"), key("google")]);
    let google = &f.rows[1];
    let mut priced_google = priced(google);
    // Newer than the tombstone, so the catalog cache takes the restored row.
    priced_google.resolved_at_ms = Some(30);
    f.source.set(
        &google.engine.provider,
        &google.engine.model,
        CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(20),
            value: CatalogValue::Tombstone,
        },
    );
    let declared = f.sets.initialize().await.unwrap();
    let at_start = declared.facts.engines.len();
    let handler = f.handler(declared);
    f.source
        .set(&google.engine.provider, &google.engine.model, priced_google);
    f.catalog.refresh(google).await.unwrap();
    f.sets.recompute().await.unwrap();
    let live = f.sets.snapshot().unwrap().runnable.len();
    assert_eq!(live, at_start + 1);
    let detail = handler.health().await.detail.unwrap();
    assert!(
        detail.contains(&format!("; {live} engines declared")),
        "{detail}"
    );
    assert!(!detail.contains("unavailable"), "{detail}");
}

#[tokio::test]
async fn an_unread_key_list_is_named_differently_from_no_key() {
    let f = Fixture::new();
    let reasons = |f: &Fixture| {
        f.sets
            .snapshot()
            .unwrap()
            .unavailable
            .into_iter()
            .map(|(_, reason)| reason)
            .collect::<Vec<_>>()
    };
    assert_eq!(reasons(&f), ["vault key list not read yet"; 2]);
    f.keys(vec![]);
    f.sets.initialize().await.unwrap();
    assert_eq!(reasons(&f), ["no active key mapped to this provider"; 2]);
}

#[tokio::test]
async fn batch1_rows_without_keys_are_undeclared_and_named_in_health() {
    for (row, entry) in present_batch1_rows() {
        let f = Fixture::from_catalog_fixture(vec![row], std::slice::from_ref(&entry));
        f.keys(vec![]);
        let declared = f.sets.initialize().await.unwrap();
        assert!(f.source.calls().is_empty());
        assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
        f.assert_unavailable(declared, "no active key mapped to this provider")
            .await;
    }
}

#[tokio::test]
async fn batch1_rows_with_keys_and_fixture_prices_are_declared() {
    for (row, entry) in present_batch1_rows() {
        let f = Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&entry));
        f.keys(vec![entry.host_allowed_key()]);
        let declared = f.sets.initialize().await.unwrap();
        assert_eq!(
            declared.facts,
            f.facts(),
            "{}/{}",
            entry.provider,
            entry.model
        );
        let snapshot = f.sets.snapshot().unwrap();
        assert_eq!(snapshot.runnable, vec![row.engine.into()]);
        assert!(snapshot.unpriced.is_empty());
        assert!(snapshot.unavailable.is_empty());
        assert_eq!(
            f.handler(declared)
                .dispatch("direct", "colliculus.unpriced_engines", json!({}), None)
                .await
                .unwrap(),
            json!({"engines":[]})
        );
    }
}

#[tokio::test]
async fn dedicated_google_transcription_needs_only_audio_and_output_prices() {
    let (row, entry) = present_batch1_rows()
        .into_iter()
        .find(|(_, entry)| entry.model == "gemini-3.5-transcribe")
        .expect("dedicated transcription fixture must have a compiled row");
    assert_eq!(entry.rate_keys, ["rate.input_audio", "rate.output"]);
    assert_eq!(row.rate_keys, entry.rate_keys);
    assert_eq!(request_url(&entry.wire_api, &row), entry.url);
    let f = Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&entry));
    f.keys(vec![entry.host_allowed_key()]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines, [row.engine]);
    assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
    let handler = f.handler(declared);
    let manifest = handler.manifest().unwrap();
    let media = serde_json::to_value(&manifest.role_declarations["media-provider/v1"]).unwrap();
    assert_eq!(media["engines"][0]["model"], "gemini-3.5-transcribe");
}

#[tokio::test]
async fn batch1_each_unpriced_fixture_rate_excludes_and_lists_its_row() {
    for (row, entry) in present_batch1_rows() {
        for rate_key in &entry.rate_keys {
            let f = Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&entry));
            f.keys(vec![entry.host_allowed_key()]);
            let mut answer = entry.priced();
            let CatalogValue::Entry(catalog_entry) = &mut answer.value else {
                unreachable!()
            };
            catalog_entry
                .price_states
                .insert(rate_key.clone(), "unpriced".into());
            f.source.set(&entry.provider, &entry.model, answer);
            let declared = f.sets.initialize().await.unwrap();
            assert_eq!(
                f.handler(declared.clone())
                    .dispatch("direct", "colliculus.unpriced_engines", json!({}), None)
                    .await
                    .unwrap(),
                json!({"engines":[{
                    "provider":entry.provider, "model":entry.model,
                    "kind":row.engine.kind, "billing_unit":rate_key
                }]}),
                "{}/{}: {rate_key}",
                entry.provider,
                entry.model
            );
            f.assert_unavailable(declared, "a rate key is unpriced")
                .await;
        }
    }
}

#[tokio::test]
async fn batch1_host_checks_use_the_fixture_request_url() {
    for (row, entry) in present_batch1_rows() {
        assert_eq!(request_url(&entry.wire_api, &row), entry.url);
        let url = reqwest::Url::parse(&entry.url).unwrap();
        let host = url.host_str().unwrap();
        // OpenAI and Google have legacy host descriptors; ElevenLabs needs
        // explicit host metadata from the vault.
        for (hosts, runnable) in [
            (None, entry.provider != "elevenlabs"),
            (Some(vec![]), false),
            (Some(vec!["outside.example".into()]), false),
            (Some(vec![host.to_ascii_uppercase()]), true),
        ] {
            let f = Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&entry));
            let mut listed = key(&entry.provider);
            listed.hosts = hosts;
            f.keys(vec![listed]);
            let declared = f.sets.initialize().await.unwrap();
            assert!(f.sets.snapshot().unwrap().unpriced.is_empty());
            if runnable {
                assert_eq!(declared.facts, f.facts());
                assert_eq!(
                    f.sets.snapshot().unwrap().runnable,
                    vec![row.engine.clone().into()]
                );
                assert!(f.sets.snapshot().unwrap().unavailable.is_empty());
            } else {
                f.assert_unavailable(declared, "no key allows the wire.api host")
                    .await;
            }
        }
    }
}

#[tokio::test]
async fn gpt_live_is_declared_only_with_an_openai_key_both_prices_and_an_allowed_host() {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.provider == "openai" && row.engine.model == "gpt-live-1.2")
        .expect("GPT-Live is compiled");
    let entry = CatalogEngine {
        provider: "openai".into(),
        model: "gpt-live-1.2".into(),
        wire_api: "https://api.openai.com/v1".into(),
        rate_keys: vec![
            "rate.input_audio.per_second".into(),
            "rate.input_video.per_second".into(),
        ],
        url: "https://api.openai.com/v1/live/sessions".into(),
    };
    assert_eq!(row.rate_keys, entry.rate_keys);
    assert_eq!(request_url(&entry.wire_api, &row), entry.url);
    let fixture = || Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&entry));

    let f = fixture();
    f.keys(vec![entry.host_allowed_key()]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines, std::slice::from_ref(&row.engine));
    let snapshot = f.sets.snapshot().unwrap();
    assert_eq!(snapshot.runnable[0].account_provider, "openai");
    assert!(snapshot.unpriced.is_empty());
    assert!(snapshot.unavailable.is_empty());

    let mut unusable = key("openai");
    unusable.usable = false;
    for (keys, reason) in [
        (vec![], "no active key mapped to this provider"),
        (
            vec![unusable],
            "its key needs a new sign-in, or was refused",
        ),
        (vec![key("google")], "no active key mapped to this provider"),
    ] {
        let f = fixture();
        f.keys(keys);
        let declared = f.sets.initialize().await.unwrap();
        assert!(f.source.calls().is_empty());
        f.assert_unavailable(declared, reason).await;
    }

    // The camera rate is required as much as the audio rate, whether the
    // catalog marks it unpriced or does not list it at all.
    for (rate_key, listed) in [
        ("rate.input_audio.per_second", true),
        ("rate.input_video.per_second", true),
        ("rate.input_video.per_second", false),
    ] {
        let f = fixture();
        f.keys(vec![entry.host_allowed_key()]);
        let mut answer = entry.priced();
        let CatalogValue::Entry(catalog_entry) = &mut answer.value else {
            unreachable!()
        };
        if listed {
            catalog_entry
                .price_states
                .insert(rate_key.into(), "unpriced".into());
        } else {
            catalog_entry.price_states.remove(rate_key);
        }
        f.source.set(&entry.provider, &entry.model, answer);
        let declared = f.sets.initialize().await.unwrap();
        assert_eq!(
            f.sets.snapshot().unwrap().unpriced,
            [UnpricedEngine {
                provider: "openai".into(),
                model: "gpt-live-1.2".into(),
                kind: Kind::Realtime,
                billing_unit: rate_key.into(),
            }],
            "{rate_key}"
        );
        f.assert_unavailable(declared, "a rate key is unpriced")
            .await;
    }

    for hosts in [vec![], vec!["outside.example".to_owned()]] {
        let f = fixture();
        let mut listed = key("openai");
        listed.hosts = Some(hosts);
        f.keys(vec![listed]);
        let declared = f.sets.initialize().await.unwrap();
        f.assert_unavailable(declared, "no key allows the wire.api host")
            .await;
    }
}

fn golden_catalog_entries() -> Vec<CatalogEngine> {
    let mut entries = catalog_fixture(SEED);
    entries.extend(present_batch1_rows().into_iter().map(|(_, entry)| entry));
    entries.push(CatalogEngine {
        provider: "openai".into(),
        model: "gpt-live-transcribe".into(),
        wire_api: "https://api.openai.com/v1".into(),
        rate_keys: vec!["rate.input_audio.per_second".into()],
        url: "https://api.openai.com/v1/realtime".into(),
    });
    entries
}

pub(in crate::service) async fn fully_declared_handler() -> (Handler, EngineCatalog) {
    use super::kling_catalog;
    use colliculus_engines::rows::request_url;

    let rows = compiled_rows().unwrap();
    let mut entries = golden_catalog_entries();
    let kling_answer = kling_catalog::answer().await;
    let CatalogValue::Entry(kling) = &kling_answer.value else {
        panic!("expected a priced entry")
    };
    for row in &rows {
        if let Some(entry) = entries
            .iter_mut()
            .find(|entry| entry.row(std::slice::from_ref(row)).is_some())
        {
            // Catalog lookups are per provider/model; multiple kinds can share a model.
            for rate in &row.rate_keys {
                if !entry.rate_keys.contains(rate) {
                    entry.rate_keys.push(rate.clone());
                }
            }
        } else {
            // An unpinned row only needs a scoped destination and its prices;
            // neither the startup fixture nor the wire test calls the vendor.
            let wire_api = if row.engine.model == kling_catalog::MODEL {
                kling.wire_api.clone().unwrap()
            } else {
                "https://engines.example".to_owned()
            };
            entries.push(CatalogEngine {
                provider: row.engine.provider.clone(),
                model: row.engine.model.clone(),
                rate_keys: row.rate_keys.clone(),
                url: request_url(&wire_api, row),
                wire_api,
            });
        }
    }
    let mut f = Fixture::from_catalog_fixture(rows, &entries);
    f.source.set("fal", kling_catalog::MODEL, kling_answer);
    f.keys(
        entries
            .iter()
            .map(CatalogEngine::host_allowed_key)
            .collect(),
    );
    let fake = Arc::new(LocalAiFake::default());
    let speech = fake.client();
    let parakeet = LocalSpeechModel::Parakeet.id();
    let qwen = LocalSpeechModel::Qwen3Asr.id();
    fake.set_languages(
        parakeet,
        "bg hr cs da nl en et fi fr de el hu it lv lt mt pl pt ro sk sl es sv ru uk",
    );
    fake.set_languages(qwen, "zh en yue ar de fr es pt id it ko ru th vi ja tr hi ms nl sv da fi pl cs fil fa el ro hu mk");
    fake.install(parakeet, Some(4.0));
    fake.install(qwen, Some(5.0));
    speech.configure(VoiceMessageModel::Local(LocalSpeechModel::Parakeet));
    speech.refresh().await;
    Arc::get_mut(&mut f.sets).unwrap().local_speech = Some(speech);

    let declared = f.sets.initialize().await.unwrap();
    let cloud: Vec<_> = declared
        .facts
        .engines
        .iter()
        .filter(|engine| !engine.local)
        .cloned()
        .collect();
    assert_eq!(cloud, f.facts().engines);
    (f.handler(declared.clone()), declared)
}

#[tokio::test]
async fn media_catalog_offers_kling_start_picture_after_both_prices_arrive() {
    use super::kling_catalog;

    let row = kling_catalog::row();
    let mut answer = kling_catalog::answer().await;
    let CatalogValue::Entry(entry) = &mut answer.value else {
        panic!("expected a priced entry")
    };
    let wire_api = entry.wire_api.clone().unwrap();
    let base = CatalogEngine {
        provider: "fal".into(),
        model: kling_catalog::MODEL.into(),
        url: colliculus_engines::rows::request_url(&wire_api, &row),
        wire_api,
        rate_keys: Vec::new(),
    };
    let f = Fixture::from_catalog_fixture(vec![row.clone()], std::slice::from_ref(&base));
    f.keys(vec![base.host_allowed_key()]);
    let declared = f.sets.initialize().await.unwrap();
    assert!(!declared
        .facts
        .engines
        .iter()
        .any(|e| e.model == kling_catalog::MODEL));

    // A provider key can still cover the same model once catalog pricing arrives.
    f.source.set("fal", kling_catalog::MODEL, answer);
    let declared = f.sets.initialize().await.unwrap();
    assert!(declared.facts.engines.contains(&row.engine));
}

/// Writes the media `role.describe` reply and the `routing/v1` declaration
/// to `COLLICULUS_DECLARATION_DIR`, for readers that check them against their own
/// parsers. The fixture supplies catalog facts and keys for the golden entries.
#[tokio::test]
#[ignore = "maintainer generator: writes declaration goldens to a directory"]
async fn write_declaration_goldens() {
    let directory = std::path::PathBuf::from(
        std::env::var("COLLICULUS_DECLARATION_DIR").expect("set COLLICULUS_DECLARATION_DIR"),
    );
    let handler = golden_handler().await;
    let describe = handler
        .dispatch("direct", "role.describe", json!({}), None)
        .await
        .unwrap();
    let manifest = handler.manifest().unwrap();
    std::fs::create_dir_all(&directory).unwrap();
    for (name, value) in [
        ("media-role-describe.json", describe),
        (
            "routing-v1-declaration.json",
            serde_json::to_value(&manifest.role_declarations["routing/v1"]).unwrap(),
        ),
    ] {
        std::fs::write(directory.join(name), pretty(&value)).unwrap();
    }
}

/// The `media-provider/v1` declaration an app reads from the daemon catalog,
/// committed under `samples/` so app readers can test their parsers. Set
/// `COLLICULUS_REGENERATE_DECLARATION_SAMPLE=1` to rewrite it after a change.
#[tokio::test]
async fn media_provider_declaration_sample_matches_the_manifest() {
    let manifest = golden_handler().await.manifest().unwrap();
    let bytes =
        pretty(&serde_json::to_value(&manifest.role_declarations["media-provider/v1"]).unwrap());
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../samples/desktop-media-provider-v1");
    let path = directory.join("media-provider-v1-declaration.json");
    if std::env::var_os("COLLICULUS_REGENERATE_DECLARATION_SAMPLE").is_some() {
        std::fs::write(&path, &bytes).unwrap();
        let sums = format!(
            "{}  media-provider-v1-declaration.json\n",
            cortexkit_role_media_conformance::fixtures::sha256(&bytes)
        );
        std::fs::write(directory.join("SHA256SUMS"), sums).unwrap();
    }
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "regenerate with COLLICULUS_REGENERATE_DECLARATION_SAMPLE=1"
    );
}

async fn golden_handler() -> Handler {
    let entries = golden_catalog_entries();
    let rows: Vec<_> = compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| {
            entries
                .iter()
                .any(|entry| entry.row(std::slice::from_ref(row)).is_some())
        })
        .collect();
    let f = Fixture::from_catalog_fixture(rows, &entries);
    f.keys(vec![
        key("openai"),
        key("google"),
        ListedKey {
            hosts: Some(vec!["api.elevenlabs.io".into()]),
            ..key("elevenlabs")
        },
    ]);
    let declared = f.sets.initialize().await.unwrap();
    f.handler(declared)
}

fn pretty(value: &serde_json::Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    bytes
}

const SECOND_TRUST: &str = "abcdefabcdefabcdefabcdefabcdefab";

/// One cloud engine and one that runs on this machine.
fn cloud_and_local() -> Fixture {
    let compiled = compiled_rows().unwrap();
    let entries = catalog_fixture(SEED);
    let cloud = entries
        .iter()
        .find_map(|entry| {
            entry
                .row(&compiled)
                .filter(|row| row.engine.provider == "openai")
        })
        .unwrap()
        .clone();
    let mut local = cloud.clone();
    local.engine.local = true;
    local.engine.model = "on-this-machine".into();
    let mut f = Fixture::from_catalog_fixture(vec![cloud.clone()], &entries);
    f.rows.push(local);
    f.sets = Arc::new(EngineSets::new(
        f.rows.clone(),
        Arc::new(ScopedVault::new(f.vault.clone())),
        f.catalog.clone(),
        f.publisher.clone(),
    ));
    f
}

fn under(id: &str, row: &EngineRow) -> CatalogAnswer {
    let mut answer = priced(row);
    answer.trust_id = Some(id.into());
    answer
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_leaves_only_local_engines_and_recovery_reads_every_row_again() {
    use crate::catalog::fake::trust;
    use fusiform_protocol::catalog_trust::CatalogTrustState;
    let f = cloud_and_local();
    let (cloud, local) = (&f.rows[0], &f.rows[1]);
    f.keys(vec![key("openai")]);
    let (_notice, watch) = RecordingVault::watch_channel();
    f.vault.script_watch(vec![watch]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines.len(), 2);
    f.keys(vec![key("openai")]);
    let handler = f.handler(declared);
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    settle().await;

    // No bus event arrives, so the regular look at the file finds it.
    f.trust.withdraw();
    tokio::time::advance(Duration::from_secs(60)).await;
    settle().await;
    published(&f.publisher, std::slice::from_ref(&local.engine)).await;
    let id = format!("{}/{}", cloud.engine.provider, cloud.engine.model);
    assert_eq!(
        f.sets.snapshot().unwrap().unavailable,
        [(id.clone(), "model catalog withdrawn")]
    );
    let detail = handler.health().await.detail.unwrap();
    assert!(
        detail.contains(&format!("{id} unavailable: model catalog withdrawn")),
        "{detail}"
    );

    // Recovery alone does not bring the old copy back; the fresh read does.
    let calls = f.source.calls().len();
    let release = f.source.push_blocked(Ok(under(SECOND_TRUST, cloud)));
    f.trust
        .set_file(Ok(trust(CatalogTrustState::Verified, SECOND_TRUST, 7)));
    handler.catalog_wake(&Wake::CatalogTrust).await;
    f.source.wait_for_calls(calls + 1).await;
    settle().await;
    assert_eq!(f.sets.snapshot().unwrap().runnable.len(), 1);
    // Later reads under the same id answer alike.
    f.source.set(
        &cloud.engine.provider,
        &cloud.engine.model,
        under(SECOND_TRUST, cloud),
    );
    release.add_permits(1);
    settle().await;
    let runnable = f.sets.snapshot().unwrap().runnable;
    assert_eq!(runnable.len(), 2);
    published(&f.publisher, &[cloud.engine.clone(), local.engine.clone()]).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn an_unchecked_catalog_is_named_differently_from_a_withdrawn_one() {
    let f = cloud_and_local();
    f.keys(vec![key("openai")]);
    f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines.len(), 1);
    assert_eq!(
        f.sets.snapshot().unwrap().unavailable[0].1,
        "model catalog trust can't be checked"
    );
}

const QWEN: &str = "qwen3-asr-1.7b";
const PARAKEET: &str = "parakeet-tdt-0.6b-v3";

fn preferred(models: &[&str]) -> serde_json::Value {
    models
        .iter()
        .map(|model| json!({"kind":"transcribe","provider":"local","model":model}))
        .collect()
}

/// Waits until the daemon has seen this preference order.
async fn preferred_published(publisher: &Publisher, expected: &serde_json::Value) {
    let mut changed = publisher.changed.subscribe();
    tokio::time::timeout(Duration::from_secs(3_600), async {
        while publisher.preferred.lock().unwrap().last() != Some(expected) {
            changed.changed().await.unwrap();
        }
    })
    .await
    .expect("the declaration never came");
}

#[tokio::test(start_paused = true)]
async fn local_models_are_declared_and_preferred_as_they_come_and_go_without_any_key() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    f.keys(vec![]);
    let declared = f.sets.initialize().await.unwrap();
    assert!(declared.facts.engines.is_empty());
    assert_eq!(declared.declaration().unwrap()["preferred"], preferred(&[]));
    let handler = f.handler(declared);
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    let models = || async {
        let answer = handler
            .dispatch("direct", "role.describe", json!({}), None)
            .await
            .unwrap();
        let engines: Vec<_> = answer["engines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|engine| engine["model"].as_str().unwrap().to_owned())
            .collect();
        (engines, answer["preferred"].clone())
    };

    fake.install(QWEN, Some(4.0));
    fake.modules_changed.notify_one();
    preferred_published(&f.publisher, &preferred(&[QWEN])).await;
    assert_eq!(models().await, (vec![QWEN.into()], preferred(&[QWEN])));
    let manifest = handler.manifest().unwrap();
    let declaration = &manifest.role_declarations["media-provider/v1"];
    assert_eq!(declaration["preferred"], preferred(&[QWEN]));

    // Choosing another model changes the declaration without a restart.
    fake.install(PARAKEET, Some(3.0));
    speech.refresh().await;
    speech.configure(VoiceMessageModel::Local(LocalSpeechModel::Parakeet));
    let both = [PARAKEET, QWEN];
    preferred_published(&f.publisher, &preferred(&both)).await;
    assert_eq!(
        models().await,
        (both.map(str::to_owned).to_vec(), preferred(&both))
    );
    speech.configure(VoiceMessageModel::LegacyOnlineFirst(
        LocalSpeechModel::Parakeet,
    ));
    preferred_published(&f.publisher, &preferred(&[])).await;
    assert_eq!(
        models().await,
        (both.map(str::to_owned).to_vec(), preferred(&[]))
    );
    running.abort();
}

#[tokio::test]
async fn a_change_of_preference_alone_is_declared_and_kept_back_until_it_is_accepted() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    fake.install(QWEN, None);
    speech.refresh().await;
    f.keys(vec![]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines.len(), 1);
    fake.install(QWEN, Some(4.0));
    speech.refresh().await;
    *f.publisher.result.lock().unwrap() = PublishResult::Retry;
    f.sets.recompute().await.unwrap();
    let kept = f.sets.declared_catalog().unwrap().declaration().unwrap();
    assert_eq!(kept["preferred"], preferred(&[]));
    *f.publisher.result.lock().unwrap() = PublishResult::Accepted;
    f.sets.recompute().await.unwrap();
    let now = f.sets.declared_catalog().unwrap().declaration().unwrap();
    assert_eq!(now["preferred"], preferred(&[QWEN]));
    assert_eq!(f.publisher.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn health_names_a_missing_local_model_without_calling_it_a_fault() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    let report = handler.health().await;
    assert_ne!(report.status, subc_client_rs::HealthStatus::Degraded);
    let missing = format!("local/{QWEN} unavailable: not installed on this computer");
    assert!(report.detail.unwrap().contains(&missing));
    fake.set_presence(crate::peers::local_speech::Presence::Absent);
    speech.refresh().await;
    assert!(!handler.health().await.detail.unwrap().contains("local/"));
}

fn choose_voice_message_model(route: &str) -> VoiceMessageModel {
    Config::from_document(&json!({"voice_message_model": route}))
        .unwrap()
        .voice_message_model()
}

#[tokio::test(start_paused = true)]
async fn voice_message_model_change_redeclares_only_on_a_changed_ladder_or_preference() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    fake.install(QWEN, None);
    speech.refresh().await;
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    let mut updates = f.publisher.changed.subscribe();
    let running = tokio::spawn({
        let sets = f.sets.clone();
        async move { sets.run().await }
    });
    for (index, route) in [
        "google/gemini-4-hydrogen",
        "openai/gpt-transcribe",
        "automatic",
    ]
    .into_iter()
    .enumerate()
    {
        let model = choose_voice_message_model(route);
        speech.configure(model);
        tokio::time::timeout(std::time::Duration::from_secs(2), updates.changed())
            .await
            .expect("settings did not wake the declaration")
            .unwrap();
        assert_eq!(*updates.borrow_and_update(), index + 1);
        let online = match model {
            VoiceMessageModel::Online(model) => Some(model),
            _ => None,
        };
        assert_eq!(f.publisher.online_models.lock().unwrap()[index], online);
        assert_eq!(f.publisher.preferred.lock().unwrap()[index], preferred(&[]));
        let manifest = handler.manifest().unwrap();
        let routing = &manifest.role_declarations["routing/v1"];
        let consumer = &routing["consumers"][0];
        if let Some(model) = online {
            assert!(consumer["ladder"]
                .as_array()
                .unwrap()
                .contains(&json!(model.route())));
        } else {
            assert!(consumer.get("ladder").is_none());
        }
        speech.configure(model);
        f.sets.recompute().await.unwrap();
        assert_eq!(*updates.borrow(), index + 1);
    }
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn health_names_the_picked_voice_message_model_and_why_it_is_unavailable() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    handler.recover().await.unwrap();
    fake.set_presence(crate::peers::local_speech::Presence::Absent);
    speech.refresh().await;
    for (route, reason) in [
        (
            "google/gemini-4-hydrogen",
            "no active key mapped to this provider",
        ),
        (
            "local/parakeet-tdt-0.6b-v3",
            "not installed on this computer",
        ),
    ] {
        speech.configure(choose_voice_message_model(route));
        let report = handler.health().await;
        assert_eq!(report.status, subc_client_rs::HealthStatus::Ok);
        let detail = report.detail.unwrap();
        assert!(
            detail.contains(&format!(
                "The voice message model you picked isn't available: {route} ({reason})"
            )),
            "{detail}"
        );
    }
    speech.configure(VoiceMessageModel::Automatic);
    assert!(!handler
        .health()
        .await
        .detail
        .unwrap()
        .contains("The voice message model you picked"));

    let google = f
        .rows
        .iter()
        .find(|row| row.engine.model == "gemini-4-hydrogen")
        .unwrap();
    f.keys(vec![key("google")]);
    let mut unpriced = priced(google);
    let CatalogValue::Entry(entry) = &mut unpriced.value else {
        unreachable!()
    };
    entry.price_states.clear();
    f.source.set("google", "gemini-4-hydrogen", unpriced);
    speech.configure(choose_voice_message_model("google/gemini-4-hydrogen"));
    f.sets.initialize().await.unwrap();
    let report = handler.health().await;
    assert_eq!(report.status, subc_client_rs::HealthStatus::Ok);
    assert!(report.detail.unwrap().contains(
        "The voice message model you picked isn't available: google/gemini-4-hydrogen (a rate key is unpriced)"
    ));
}

#[path = "voice_message_samples.rs"]
mod voice_message_samples;

#[path = "engines_read_samples.rs"]
mod engines_read_samples;

async fn engines_read(handler: &Handler) -> serde_json::Value {
    handler
        .dispatch("reserved:callosum", "colliculus.engines", json!({}), None)
        .await
        .unwrap()
}

fn engine_state<'a>(answer: &'a serde_json::Value, provider: &str, model: &str) -> &'a str {
    answer["engines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["provider"] == provider && row["model"] == model)
        .unwrap_or_else(|| panic!("missing {provider}/{model}: {answer}"))["state"]
        .as_str()
        .unwrap()
}

#[tokio::test]
async fn engines_read_reports_catalog_states_under_compiled_provider_names() {
    let f = Fixture::new();
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    let openai = "gpt-transcribe";
    let google = "gemini-4-hydrogen";
    assert_eq!(
        engine_state(&engines_read(&handler).await, "openai", openai),
        "needs_key"
    );

    let row = f
        .rows
        .iter()
        .find(|row| row.engine.model == google)
        .unwrap();
    let mut unpriced = priced(row);
    let CatalogValue::Entry(entry) = &mut unpriced.value else {
        unreachable!()
    };
    entry.price_states.clear();
    f.source.set("google", google, unpriced);
    let mut unusable = platform_key();
    unusable.usable = false;
    f.keys(vec![unusable, key("google")]);
    f.sets.initialize().await.unwrap();
    let answer = engines_read(&handler).await;
    assert_eq!(engine_state(&answer, "openai", openai), "sign_in_again");
    assert_eq!(engine_state(&answer, "google", google), "no_price");

    f.keys(vec![platform_key(), key("google")]);
    let declared = f.sets.initialize().await.unwrap();
    assert_eq!(declared.facts.engines[0].provider, "openai-platform");
    let answer = engines_read(&handler).await;
    assert_eq!(engine_state(&answer, "openai", openai), "ready");
    assert!(!answer.to_string().contains("openai-platform"));

    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "INSERT INTO engine_trials(provider,model,proven,unreadable_in,off_until)
         VALUES ('openai',?1,0,?2,unixepoch()+60)",
            [openai, env!("CARGO_PKG_VERSION")],
        )
        .unwrap();
    f.sets.recompute().await.unwrap();
    assert_eq!(
        engine_state(&engines_read(&handler).await, "openai", openai),
        "switched_off"
    );
}

#[tokio::test(start_paused = true)]
async fn engines_read_reports_local_models_and_automatic_from_the_last_snapshot() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    let initial = engines_read(&handler).await;
    assert_eq!(engine_state(&initial, "local", QWEN), "not_installed");
    assert_eq!(engine_state(&initial, "local", PARAKEET), "not_installed");
    assert!(initial.get("automatic").is_none());

    fake.install(QWEN, Some(4.0));
    fake.install(PARAKEET, Some(3.0));
    speech.refresh().await;
    assert_eq!(engines_read(&handler).await, initial);
    f.sets.recompute().await.unwrap();
    let fast = engines_read(&handler).await;
    assert_eq!(engine_state(&fast, "local", QWEN), "ready");
    assert_eq!(engine_state(&fast, "local", PARAKEET), "ready");
    assert_eq!(fast["automatic"], "local/qwen3-asr-1.7b");

    speech.configure(choose_voice_message_model("google/gemini-4-hydrogen"));
    assert!(f.sets.recompute().await.unwrap().preferred.is_empty());
    assert_eq!(engines_read(&handler).await, fast);

    fake.install(QWEN, Some(17.0));
    speech.refresh().await;
    f.sets.recompute().await.unwrap();
    let slow = engines_read(&handler).await;
    assert_eq!(engine_state(&slow, "local", QWEN), "ready");
    assert!(slow.get("automatic").is_none());

    fake.set_answers(false);
    tokio::time::advance(Duration::from_secs(5 * 60)).await;
    speech.refresh().await;
    f.sets.recompute().await.unwrap();
    let silent = engines_read(&handler).await;
    assert_eq!(engine_state(&silent, "local", QWEN), "not_answering");
    assert_eq!(engine_state(&silent, "local", PARAKEET), "not_answering");
    assert!(silent.get("automatic").is_none());
}

#[tokio::test]
async fn engines_read_requires_an_empty_params_object() {
    let f = Fixture::new();
    f.keys(vec![]);
    let handler = f.handler(f.sets.initialize().await.unwrap());
    for params in [json!({"provider":"openai"}), json!([]), json!(null)] {
        let error = handler
            .dispatch("reserved:callosum", "colliculus.engines", params, None)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.members["field"], "params");
    }
}

#[tokio::test]
async fn an_app_that_starts_to_record_gets_its_answer_at_once() {
    let (f, fake, speech) = Fixture::with_local_ai().await;
    fake.install(LocalSpeechModel::Qwen3Asr.id(), Some(3.0));
    speech.refresh().await;
    let handler = f
        .handler(EngineCatalog::from_engines(vec![]))
        .with_local_speech(speech);
    // The kinds and models that aren't here get the same answer as the others: nobody
    // could act on a refusal.
    for params in [
        json!({"kind":"transcribe"}),
        json!({"kind":"synthesize"}),
        json!({"kind":"later","member":1}),
        json!({"kind":"transcribe","model":"unknown"}),
    ] {
        let answer = handler
            .dispatch("reserved:callosum", "media.prepare", params, None)
            .await
            .unwrap();
        assert_eq!(answer, json!({}));
    }
    let refusal = handler
        .dispatch("reserved:callosum", "media.prepare", json!({}), None)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    tokio::time::timeout(Duration::from_secs(5), async {
        while fake.calls("media.prepare").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        fake.calls("media.prepare"),
        [json!({"kind":"transcribe","model":LocalSpeechModel::Qwen3Asr.id()})]
    );
}
