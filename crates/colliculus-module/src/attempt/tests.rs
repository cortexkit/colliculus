use crate::{
    config::Config,
    peers::fake::{
        FailureObservationBehavior, RecordingContextInputs, RecordingVault, RoutingPeerFake,
        VaultCall, VaultReply,
    },
    service::{assemble, migrate, AssemblyInputs, Services},
    vault::{ScopedVault, VaultService},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::usage::{Usage, UsageService};
use colliculus_core::{clock::Clock, routing::REPORT_WAIT_MS, store::Store};
use colliculus_engines::engine::{
    fake::ScriptedEngine, ClassifiedOutcome, Engine, EngineFailure, EngineReport, EngineRequest,
};
use cortexkit_claustrum_client::{CredentialErrorClass, ResolvedCredential};
use cortexkit_role_media::{
    describe::{Engine as Fact, Kind, LatencyClass},
    errors::{Failure, Refusal, RefusalClass},
    jobs::*,
    usage::*,
};
use cortexkit_role_media_conformance::{
    peers::RecordingRoutingPeer,
    subject::{Script, ScriptStep},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

mod accepted;
mod deadline;
mod late_file;
mod later;
mod other_key_samples;
mod privacy;
mod retention;
mod served;
mod spend;
mod trials;
mod trust;
mod vendor_cancel;

#[derive(Clone)]
struct PeerClock(RecordingRoutingPeer);
impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

struct Fixture {
    services: Services,
    store: Arc<Mutex<Store>>,
    peer: RecordingRoutingPeer,
    vault: Arc<RecordingVault>,
    directory: tempfile::TempDir,
    routing_fake: RoutingPeerFake,
    inventory: crate::vault::VaultInventory,
    trust: Arc<crate::catalog::fake::ScriptedTrust>,
}

#[derive(Default)]
struct FixtureOptions {
    local: bool,
    image: bool,
    declared: bool,
    expire_at_vault: bool,
    bias_limit: Option<cortexkit_role_media::bias::BiasLimit>,
    /// Leave the runner without routing's describe, as a job admitted before
    /// the background startup describe lands would find it.
    skip_startup_describe: bool,
    budget: colliculus_core::budget::Budget,
}

impl Fixture {
    async fn new(engine: Arc<dyn Engine>, provider: &str, local: bool, config: Config) -> Self {
        Self::configured(engine, provider, local, config, true, false).await
    }

    async fn configured(
        engine: Arc<dyn Engine>,
        provider: &str,
        local: bool,
        config: Config,
        declared: bool,
        expire_at_vault: bool,
    ) -> Self {
        Self::with_options(
            engine,
            provider,
            config,
            FixtureOptions {
                local,
                declared,
                expire_at_vault,
                ..FixtureOptions::default()
            },
            |peer| peer.client(),
        )
        .await
    }

    async fn with_options(
        engine: Arc<dyn Engine>,
        provider: &str,
        config: Config,
        options: FixtureOptions,
        client: impl FnOnce(RoutingPeerFake) -> crate::peers::RoutingClient,
    ) -> Self {
        std::fs::create_dir_all("target/scratch").unwrap();
        let directory = tempfile::tempdir_in("target/scratch").unwrap();
        let mut store = Store::open(directory.path().join("media.sqlite")).unwrap();
        migrate(&mut store).unwrap();
        let store = Arc::new(Mutex::new(store));
        let peer = RecordingRoutingPeer::new();
        peer.set_admission_ttl_ms(1_000_000);
        let clock: Arc<dyn Clock> = Arc::new(PeerClock(peer.clone()));
        let vault = Arc::new(RecordingVault::new());
        let scoped = Arc::new(ScopedVault::new(vault.clone()));
        let vault_service: Arc<dyn VaultService> = if options.expire_at_vault {
            Arc::new(ExpiringVault {
                vault: scoped,
                peer: peer.clone(),
            })
        } else {
            scoped
        };
        let routing = RoutingPeerFake::new(peer.clone());
        routing.declare_observations(options.declared);
        let context = Arc::new(crate::context::with_inputs(
            Arc::new(RecordingContextInputs::new()),
            clock.clone(),
            &config,
        ));
        let mut fact = if options.image {
            Fact::new(
                Kind::Image,
                provider.into(),
                "fixture-model".into(),
                options.local,
                vec!["image/png".into()],
                LatencyClass::Batch,
            )
            .with_sizes(vec!["small".into()])
        } else {
            Fact::new(
                Kind::Transcribe,
                provider.into(),
                "fixture-model".into(),
                options.local,
                vec!["audio/wav".into()],
                LatencyClass::Batch,
            )
            .with_max_duration_ms(2_000)
        };
        fact.bias_limit = options.bias_limit;
        let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&[fact.clone()]);
        let trust = crate::catalog::fake::ScriptedTrust::verified();
        let catalog = crate::service::fake::synthetic_catalog_with_trust(
            store.clone(),
            &rows,
            bases.as_ref(),
            trust.clone(),
        );
        let inventory = crate::service::fake::synthetic_inventory(&vault, &rows).await;
        let services = crate::service::assemble_with_budget(
            AssemblyInputs {
                voice_front: None,
                stream_engines: None,
                store: store.clone(),
                clock,
                routing: Arc::new(client(routing.clone())),
                vault: vault_service,
                inventory: inventory.clone(),
                context,
                engines: [(
                    (fact.kind.clone(), provider.into(), "fixture-model".into()),
                    engine,
                )]
                .into(),
                rows,
                catalog,
                facts: vec![fact],
                config,
            },
            options.budget,
        )
        .unwrap();
        if !options.skip_startup_describe {
            services.routing.role_describe().await.unwrap();
        }
        services.jobs.startup().await.unwrap();
        services.usage.startup().await.unwrap();
        services.routing.startup().await.unwrap();
        services.objects.startup().await.unwrap();
        Self {
            services,
            store,
            peer,
            vault,
            directory,
            routing_fake: routing,
            inventory,
            trust,
        }
    }

    async fn submit(&self) -> String {
        self.services
            .jobs
            .submit("alice", request())
            .await
            .unwrap()
            .job_id
    }

    async fn settle(&self) {
        self.services.routing.settle().await.unwrap();
        self.services.jobs.settle().await.unwrap();
    }

    async fn settle_http(&self, id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                self.settle().await;
                if self.status(id).await.failure.is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn advance_jobs(&self, ms: u64) {
        self.peer.advance_clock(ms);
        self.services
            .jobs
            .fire_timer(self.peer.now_ms())
            .await
            .unwrap();
        // Routing reconciliation and peer observation calls share the routing service's mutex.
        // Settle only attempts so an unanswered peer cannot block clock advancement.
        self.services.jobs.settle().await.unwrap();
    }

    /// Nothing more happens to a finished job until it is deleted a day later.
    async fn assert_only_deletion_is_due(&self) {
        let ended: u64 = self
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT max(ended_at_ms) FROM jobs", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(
            self.services.jobs.next_timer_ms().await.unwrap(),
            Some(ended + 86_400_000)
        );
    }

    async fn status(&self, id: &str) -> StatusAnswer {
        self.services
            .jobs
            .status("alice", StatusRequest::new(id.into()))
            .await
            .unwrap()
    }

    async fn entries(&self) -> Value {
        serde_json::to_value(
            self.services
                .usage
                .read("reserved:astrocyte", UsageReadRequest::new(100))
                .await
                .unwrap(),
        )
        .unwrap()
    }

    fn observations(&self) -> Vec<Value> {
        self.peer
            .calls()
            .into_iter()
            .filter(|(method, _)| method == "route.account_observe")
            .map(|(_, request)| request)
            .collect()
    }

    fn key_calls(&self) -> Vec<VaultCall> {
        self.vault
            .calls()
            .into_iter()
            .filter(|call| !matches!(call, VaultCall::List | VaultCall::Watch))
            .collect()
    }
}

fn wav() -> Vec<u8> {
    let size = 16_000_u32;
    let mut bytes = b"RIFF".to_vec();
    bytes.extend((size + 36).to_le_bytes());
    bytes.extend(b"WAVEfmt ");
    bytes.extend(16_u32.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(8_000_u32.to_le_bytes());
    bytes.extend(16_000_u32.to_le_bytes());
    bytes.extend(2_u16.to_le_bytes());
    bytes.extend(16_u16.to_le_bytes());
    bytes.extend(b"data");
    bytes.extend(size.to_le_bytes());
    bytes.resize(size as usize + 44, 0);
    bytes
}

fn request() -> SubmitRequest {
    let media = wav();
    serde_json::from_value(json!({"client_job_id":"fixture-job", "model":"fixture-model", "kind":"transcribe", "decision_id":"fixture-decision",
        "input":{"audio":{"mime":"audio/wav", "bytes":media.len(), "sha256":format!("{:x}", Sha256::digest(&media)), "data":STANDARD.encode(media)}}})).unwrap()
}

fn transcript(text: &str) -> Value {
    json!({"text":text, "words":[], "no_speech":false})
}

fn measurement() -> Value {
    json!({"role":"input_audio", "unit":"token", "quantity":"17", "measure":"billed", "source":"vendor_reply"})
}

#[tokio::test]
async fn descriptor_invalid_key_reports_only_statuses_the_vault_accepts() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    use colliculus_core::catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue};
    use colliculus_engines::engine::{
        AuthDescriptor, AuthScheme, InvalidKeyEvidence, KeyDescriptor,
    };
    use wiremock::{Mock, MockServer, ResponseTemplate};

    for status in [403, 400] {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(json!({"error":{"code":"invalid"}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let fixture = Fixture::new(
            Arc::new(colliculus_engines::gemini::Gemini::new()),
            "google",
            false,
            Config::default(),
        )
        .await;
        apply(
            &fixture.store.lock().unwrap(),
            "google",
            "fixture-model",
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(1),
                value: CatalogValue::Entry(CatalogEntry {
                    pricing: Default::default(),
                    decommissioned: false,
                    wire_api: Some(server.uri()),
                    price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
                }),
            },
        )
        .unwrap();
        fixture.vault.script(
            "fixture-credential",
            vec![VaultReply::Described(crate::vault::ScopedCredential {
                credential: ResolvedCredential::new(vec![], "7".into(), None),
                descriptor: KeyDescriptor {
                    hosts: Some(vec!["127.0.0.1".into()]),
                    auth: Some(AuthDescriptor {
                        header: "x-goog-api-key".into(),
                        scheme: AuthScheme::Raw,
                    }),
                    invalid_key: Some(InvalidKeyEvidence {
                        status,
                        error_code: Some("invalid".into()),
                        error_code_field: Some("/error/code".into()),
                    }),
                },
            })],
        );
        let id = fixture.submit().await;
        fixture.settle_http(&id).await;
        let failure = fixture.status(&id).await.failure.unwrap();
        assert_eq!(failure.code, "credential_invalid");
        assert_eq!(failure.class, RefusalClass::Permanent);
        // The vault accepts invalid-key reports for 401 and 403 only. Google's
        // observed rejection is a 400, so it reaches routing but not the vault.
        let mut expected = vec![VaultCall::GetScoped {
            credential_id: "fixture-credential".into(),
        }];
        if status == 403 {
            expected.push(VaultCall::ReportAuthFailure {
                credential_id: "fixture-credential".into(),
                record_version: 7,
                provider_status: status,
            });
        }
        assert_eq!(fixture.key_calls(), expected);
        assert_eq!(
            fixture
                .observations()
                .iter()
                .map(|event| event["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["admission_started", "credential_refused", "run_finished"]
        );
        let entries = fixture.entries().await;
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        assert_eq!(
            entries["entries"][0]["record"]["failure"],
            serde_json::to_value(failure).unwrap()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn never_invalid_key_rule_preserves_billing_but_does_not_report_openai_401() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    use colliculus_core::catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue};
    use colliculus_engines::engine::{AuthDescriptor, AuthScheme, KeyDescriptor};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    for (status, code, expected, observation) in [
        (401, "invalid_api_key", "vendor_refused", false),
        (429, "insufficient_quota", "vendor_billing", true),
    ] {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(json!({"error":{"code":code}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let fixture = Fixture::new(
            Arc::new(colliculus_engines::openai::OpenAi::new()),
            "openai",
            false,
            Config::default(),
        )
        .await;
        apply(
            &fixture.store.lock().unwrap(),
            "openai",
            "fixture-model",
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(1),
                value: CatalogValue::Entry(CatalogEntry {
                    pricing: Default::default(),
                    decommissioned: false,
                    wire_api: Some(server.uri()),
                    price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
                }),
            },
        )
        .unwrap();
        fixture.vault.script(
            "fixture-credential",
            vec![VaultReply::Described(crate::vault::ScopedCredential {
                credential: ResolvedCredential::new(vec![], "7".into(), None),
                descriptor: KeyDescriptor {
                    hosts: Some(vec!["127.0.0.1".into()]),
                    auth: Some(AuthDescriptor {
                        header: "Authorization".into(),
                        scheme: AuthScheme::Bearer,
                    }),
                    invalid_key: None,
                },
            })],
        );
        let id = fixture.submit().await;
        fixture.settle_http(&id).await;
        assert_eq!(fixture.status(&id).await.failure.unwrap().code, expected);
        assert_eq!(
            fixture.key_calls(),
            [VaultCall::GetScoped {
                credential_id: "fixture-credential".into()
            }]
        );
        let mut kinds = vec!["admission_started"];
        if observation {
            kinds.push("credential_refused");
        }
        kinds.push("run_finished");
        assert_eq!(
            fixture
                .observations()
                .iter()
                .map(|event| event["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            kinds
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn recovered_undeclared_engine_uses_the_same_pre_admission_refusals() {
    use colliculus_core::catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue};
    let cases = [
        (false, true, None, "credential_unavailable", None, true),
        (true, false, None, "credential_missing", None, false),
        (
            true,
            true,
            None,
            "engine_unavailable",
            Some("catalog_unavailable"),
            true,
        ),
        (
            true,
            true,
            Some(CatalogValue::Tombstone),
            "engine_unavailable",
            Some("no_catalog"),
            false,
        ),
        (
            true,
            true,
            Some(CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: true,
                wire_api: Some("http://127.0.0.1".into()),
                price_states: Default::default(),
            })),
            "engine_unavailable",
            Some("decommissioned"),
            false,
        ),
        (
            true,
            true,
            Some(CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: None,
                price_states: Default::default(),
            })),
            "engine_unavailable",
            Some("no_catalog"),
            false,
        ),
        (
            true,
            true,
            Some(CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some("http://127.0.0.1".into()),
                price_states: Default::default(),
            })),
            "engine_unavailable",
            Some("unpriced"),
            false,
        ),
    ];
    for (known, keyed, value, code, reason, transient) in cases {
        let engine = Arc::new(ScriptedEngine::new());
        let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
        fixture
            .services
            .jobs
            .set_model_available("fixture-model", false)
            .await
            .unwrap();
        let id = fixture.submit().await;
        assert_eq!(fixture.status(&id).await.status.as_str(), "queued");
        fixture.services.jobs.shutdown().await.unwrap();
        let config = Config::default();
        let clock: Arc<dyn Clock> = Arc::new(PeerClock(fixture.peer.clone()));
        let (rows, _) = colliculus_engines::rows::synthetic_inventory(&[Fact::new(
            Kind::Transcribe,
            "fixture".into(),
            "fixture-model".into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        )]);
        if let Some(value) = value {
            apply(
                &fixture.store.lock().unwrap(),
                "fixture",
                "fixture-model",
                &CatalogAnswer {
                    trust_id: None,
                    value,
                    resolved_at_ms: Some(10),
                },
            )
            .unwrap();
        } else {
            fixture
                .store
                .lock()
                .unwrap()
                .connection()
                .execute("DELETE FROM catalog_records", [])
                .unwrap();
        }
        // Reopen the durable store; retain the adapter but advertise an empty facts list.
        *fixture.store.lock().unwrap() =
            Store::open(fixture.directory.path().join("media.sqlite")).unwrap();
        let inventory = if known {
            if !keyed {
                fixture
                    .vault
                    .script_list(vec![crate::peers::fake::VaultListReply::Entries(vec![])]);
                assert!(
                    fixture
                        .inventory
                        .refresh(&ScopedVault::new(fixture.vault.clone()))
                        .await
                );
            }
            fixture.inventory.clone()
        } else {
            Default::default()
        };
        let restarted = assemble(AssemblyInputs {
            voice_front: None,
            stream_engines: None,
            store: fixture.store.clone(),
            clock: clock.clone(),
            routing: Arc::new(RoutingPeerFake::new(fixture.peer.clone()).client()),
            vault: Arc::new(ScopedVault::new(fixture.vault.clone())),
            inventory,
            context: Arc::new(crate::context::with_inputs(
                Arc::new(RecordingContextInputs::new()),
                clock,
                &config,
            )),
            engines: [(
                (Kind::Transcribe, "fixture".into(), "fixture-model".into()),
                engine.clone() as Arc<dyn Engine>,
            )]
            .into(),
            rows,
            catalog: Arc::new(crate::catalog::CatalogService::new(
                fixture.store.clone(),
                Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                crate::catalog::fake::ScriptedTrust::verified(),
            )),
            facts: vec![],
            config,
        })
        .unwrap();
        restarted.routing.role_describe().await.unwrap();
        restarted.jobs.startup().await.unwrap();
        restarted.usage.startup().await.unwrap();
        restarted.routing.startup().await.unwrap();
        restarted.jobs.settle().await.unwrap();
        let failure = restarted
            .jobs
            .status("alice", StatusRequest::new(id.clone()))
            .await
            .unwrap()
            .failure
            .unwrap();
        assert_eq!(failure.code, code);
        assert_eq!(
            failure.class,
            if transient {
                RefusalClass::Transient
            } else {
                RefusalClass::Permanent
            }
        );
        assert_eq!(failure.retry_after_ms, transient.then_some(5_000));
        assert_eq!(
            failure
                .detail
                .as_ref()
                .and_then(|detail| detail.get("reason"))
                .map(String::as_str),
            reason
        );
        assert!(fixture.key_calls().is_empty());
        assert!(engine.engine_inputs("fixture-model").is_empty());
        assert_eq!(
            fixture
                .store
                .lock()
                .unwrap()
                .connection()
                .query_row("SELECT count(*) FROM usage_attempts", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert!(restarted
            .usage
            .read("reserved:astrocyte", UsageReadRequest::new(100))
            .await
            .unwrap()
            .entries
            .is_empty());
        assert_eq!(
            fixture
                .observations()
                .iter()
                .map(|event| event["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["run_finished"]
        );
        restarted.jobs.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn engine_reports_follow_finalization_and_release_once_with_measured_wall_time() {
    for behavior in [
        FailureObservationBehavior::Answer,
        FailureObservationBehavior::Refuse,
        FailureObservationBehavior::NeverAnswer,
    ] {
        for cancelled in [false, true] {
            let engine = Arc::new(ScriptedEngine::new());
            engine.script_engine(
                "fixture-model",
                Script::new(vec![
                    ScriptStep::Pause,
                    ScriptStep::Output(transcript("answer")),
                ]),
            );
            let fixture = Fixture::with_options(
                engine.clone(),
                "fixture",
                Config::default(),
                FixtureOptions {
                    declared: true,
                    ..FixtureOptions::default()
                },
                |peer| {
                    peer.declare_engine_measurements(true);
                    peer.engine_measurements(behavior);
                    peer.client()
                },
            )
            .await;
            let id = fixture.submit().await;
            fixture.settle().await;
            fixture.peer.advance_clock(47);
            if cancelled {
                fixture
                    .services
                    .jobs
                    .cancel("alice", CancelRequest::new(id.clone()))
                    .await
                    .unwrap();
            } else {
                engine.release_engine("fixture-model");
            }
            tokio::time::timeout(std::time::Duration::from_millis(100), fixture.settle())
                .await
                .expect("finishing must not wait for an engine report");
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                fixture.routing_fake.measurement_started(),
            )
            .await
            .unwrap();
            let entries = fixture.entries().await;
            assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
            let record = &entries["entries"][0]["record"];
            assert_eq!(
                record["status"],
                if cancelled { "cancelled" } else { "done" }
            );
            let calls = fixture.peer.calls();
            let reports: Vec<_> = calls
                .iter()
                .filter(|(method, _)| method == "route.engine_report")
                .collect();
            assert_eq!(reports.len(), 1);
            assert_eq!(
                reports[0].1,
                json!({
                    "decision_id":"fixture-decision", "kind":"transcribe",
                    "engine":{"provider":"fixture", "model":"fixture-model"},
                    "outcome":if cancelled { "cancelled" } else { "done" },
                    "input":{"duration_ms":1000, "bytes":wav().len()}, "wall_ms":47
                })
            );
            let finished = calls
                .iter()
                .position(|(method, body)| {
                    method == "route.account_observe" && body["kind"] == "run_finished"
                })
                .unwrap();
            let reported = calls
                .iter()
                .position(|(method, _)| method == "route.engine_report")
                .unwrap();
            assert!(finished < reported);
            assert_eq!(
                fixture
                    .observations()
                    .iter()
                    .map(|body| body["kind"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["admission_started", "run_finished"]
            );
            fixture
                .services
                .jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap();
            engine.release_engine("fixture-model");
            fixture.settle().await;
            assert_eq!(fixture.entries().await, entries);
            assert_eq!(
                fixture
                    .peer
                    .calls()
                    .iter()
                    .filter(|(method, _)| method == "route.engine_report")
                    .count(),
                1
            );
            assert_eq!(
                fixture.status(&id).await.status.as_str(),
                record["status"].as_str().unwrap()
            );
            fixture.services.jobs.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn engine_reports_require_the_group_routing_offered_and_a_started_remote_job() {
    for (local, declared, refused) in [
        (true, true, false),
        (false, false, false),
        (false, true, true),
    ] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine(
            "fixture-model",
            Script::new(vec![ScriptStep::Output(transcript("answer"))]),
        );
        let fixture = Fixture::with_options(
            engine.clone(),
            "fixture",
            Config::default(),
            FixtureOptions {
                local,
                declared: true,
                expire_at_vault: refused,
                ..FixtureOptions::default()
            },
            |peer| {
                peer.declare_engine_measurements(declared);
                peer.client()
            },
        )
        .await;
        // A change at routing counts only once the describe is read again.
        fixture.routing_fake.declare_engine_measurements(true);
        let id = fixture.submit().await;
        fixture.settle().await;
        assert!(!fixture
            .peer
            .calls()
            .iter()
            .any(|(method, _)| method == "route.engine_report"));
        if refused {
            assert!(engine.engine_inputs("fixture-model").is_empty());
            assert_eq!(fixture.status(&id).await.status.as_str(), "failed");
            assert!(fixture.entries().await["entries"]
                .as_array()
                .unwrap()
                .is_empty());
        }
    }
}

#[tokio::test]
async fn engine_report_retains_failed_outcome_without_changing_usage() {
    let fixture = Fixture::with_options(
        Arc::new(ClassifiedEngine(ClassifiedOutcome::Unavailable, None, None)),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.declare_engine_measurements(true);
            peer.client()
        },
    )
    .await;
    let id = fixture.submit().await;
    fixture.settle().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        fixture.routing_fake.measurement_started(),
    )
    .await
    .unwrap();
    assert_eq!(fixture.status(&id).await.status.as_str(), "failed");
    let entries = fixture.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(entries["entries"][0]["record"]["status"], "failed");
    let calls = fixture.peer.calls();
    let reports: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.engine_report")
        .collect();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1["outcome"], "failed");
}

#[tokio::test]
async fn job_admitted_before_any_describe_fetches_one_and_sends_its_reports() {
    // Startup does not wait for routing's describe, so a job can reach its
    // reports before the background describe lands. Routing admitted the job,
    // so it is up: the runner must ask for the describe rather than read the
    // missing groups as routing lacking them.
    let fixture = Fixture::with_options(
        Arc::new(ClassifiedEngine(
            ClassifiedOutcome::RateLimited,
            Some("rate_limit".into()),
            Some(37_000),
        )),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            skip_startup_describe: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.declare_engine_measurements(true);
            peer.client()
        },
    )
    .await;
    let id = fixture.submit().await;
    fixture.settle().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        fixture.routing_fake.measurement_started(),
    )
    .await
    .expect("the engine report must be sent once the describe is fetched");
    let observations = fixture.observations();
    assert_eq!(
        observations
            .iter()
            .map(|body| body["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "transient_backoff", "run_finished"]
    );
    assert_eq!(observations[1]["event_id"], format!("{id}/1/backoff"));
    let calls = fixture.peer.calls();
    let reports: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.engine_report")
        .collect();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1["outcome"], "failed");
}

/// What routing offers changes while the module runs, or routing is down.
#[derive(Clone)]
struct ChangingOffer {
    inner: RoutingPeerFake,
    offered: Arc<Mutex<Option<Vec<String>>>>,
}

#[async_trait]
impl crate::peers::PeerTransport for ChangingOffer {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, crate::peers::PeerError> {
        if method != "role.describe" {
            return crate::peers::PeerTransport::call(&self.inner, method, params).await;
        }
        let Some(offered) = self.offered.lock().unwrap().clone() else {
            return Err(crate::peers::PeerError::Unavailable);
        };
        let mut describe = cortexkit_role_routing::describe::RoleDescribe::new(vec![], false);
        // Without their operations the groups make the whole answer invalid.
        if offered.iter().any(|group| group == "engine_reports") {
            let ops = ["route.select_engine", "route.engine_report"];
            describe.ops.extend(ops.map(String::from));
        }
        describe.capabilities = offered;
        cortexkit_role_routing::wire::reply_body(&describe)
            .map_err(|_| crate::peers::PeerError::InvalidReply)
    }
}

#[tokio::test(start_paused = true)]
async fn reports_follow_what_routing_offers_and_outlast_a_failed_refresh() {
    let engine = Arc::new(ScriptedEngine::new());
    let offered = Arc::new(Mutex::new(Some(vec![])));
    let mut client = None;
    let fixture = Fixture::with_options(
        engine.clone(),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |inner| {
            inner.success_observations(true, FailureObservationBehavior::Answer);
            inner.declare_engine_measurements(true);
            let peer = crate::peers::RoutingClient::new(Arc::new(ChangingOffer {
                inner,
                offered: offered.clone(),
            }));
            client = Some(peer.clone());
            peer
        },
    )
    .await;
    // The module refreshes this client every minute, not the services.
    let client = client.unwrap();
    let both = || {
        Some(vec![
            "account_observe_success".to_owned(),
            "select_engine".to_owned(),
            "engine_reports".to_owned(),
        ])
    };
    let mut reported = 0;
    for (index, (offer, reports)) in [
        (Some(vec![]), false),
        (both(), true),
        (None, true),
        (Some(vec![]), false),
    ]
    .into_iter()
    .enumerate()
    {
        *offered.lock().unwrap() = offer;
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        client.refresh_capabilities().await;
        engine.script_engine(
            "fixture-model",
            Script::new(vec![ScriptStep::Output(transcript("answer"))]),
        );
        let mut request = request();
        request.client_job_id = format!("fixture-job-{index}");
        let id = fixture
            .services
            .jobs
            .submit("alice", request)
            .await
            .unwrap()
            .job_id;
        fixture.settle().await;
        assert_eq!(fixture.status(&id).await.status.as_str(), "done");
        if reports {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                fixture.routing_fake.measurement_finished(),
            )
            .await
            .expect("no report about the engine");
        } else {
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
        }
        let calls = fixture.peer.calls();
        let served = calls
            .iter()
            .any(|(_, body)| body["event_id"] == format!("{id}/1/served"));
        assert_eq!(served, reports, "{index}");
        reported += usize::from(reports);
        assert_eq!(
            calls
                .iter()
                .filter(|(method, _)| method == "route.engine_report")
                .count(),
            reported,
            "{index}"
        );
    }
}

#[tokio::test]
async fn unanswered_engine_report_never_blocks_cancel_or_shutdown() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![
            ScriptStep::Pause,
            ScriptStep::Output(transcript("answer")),
        ]),
    );
    let fixture = Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.declare_engine_measurements(true);
            peer.engine_measurements(FailureObservationBehavior::NeverAnswer);
            peer.client()
        },
    )
    .await;
    let id = fixture.submit().await;
    fixture.settle().await;
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        fixture
            .services
            .jobs
            .cancel("alice", CancelRequest::new(id.clone())),
    )
    .await
    .expect("cancel must answer while the engine report is still pending")
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        fixture.routing_fake.measurement_started(),
    )
    .await
    .unwrap();
    assert_eq!(fixture.routing_fake.measurements_pending(), 1);
    assert_eq!(fixture.status(&id).await.status.as_str(), "cancelled");
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        fixture.services.jobs.shutdown(),
    )
    .await
    .expect("shutdown must abort rather than await a slow report")
    .unwrap();
    assert_eq!(fixture.routing_fake.measurements_pending(), 0);
}

#[tokio::test(start_paused = true)]
async fn unanswered_engine_report_times_out_without_touching_finished_job() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("answer"))]),
    );
    let fixture = Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.declare_engine_measurements(true);
            peer.engine_measurements(FailureObservationBehavior::NeverAnswer);
            peer.client()
        },
    )
    .await;
    let id = fixture.submit().await;
    fixture.settle().await;
    fixture.routing_fake.measurement_started().await;
    assert_eq!(fixture.status(&id).await.status.as_str(), "done");
    let entries = fixture.entries().await;
    assert_eq!(fixture.routing_fake.measurements_pending(), 1);
    tokio::time::advance(std::time::Duration::from_millis(REPORT_WAIT_MS)).await;
    fixture.routing_fake.measurement_finished().await;
    assert_eq!(fixture.routing_fake.measurements_pending(), 0);
    assert_eq!(fixture.entries().await, entries);
    assert_eq!(fixture.status(&id).await.status.as_str(), "done");
    fixture.services.jobs.shutdown().await.unwrap();
}

#[test]
fn every_job_output_kind_rejects_empty_content_as_a_transient_failure() {
    for value in [
        transcript(" "),
        json!({"audio":{"mime":"audio/wav", "bytes":0, "sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "data":""}}),
        json!({"images":[]}),
        json!({"images":[{"mime":"image/png", "bytes":0, "sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "data":""}]}),
        json!({"video":{"mime":"video/mp4", "bytes":0, "sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "data":""}}),
    ] {
        let output = serde_json::from_value(value).unwrap();
        let failure = super::outcome::failure(&super::outcome::check_output(&output).unwrap_err());
        assert_eq!(failure.code, "engine_empty_result");
        assert_eq!(failure.class, RefusalClass::Transient);
    }
}

#[tokio::test]
async fn fake_success_empty_usage_and_observed_fallback_are_atomic_and_immutable() {
    for (text, usage) in [
        ("answer", true),
        ("", true),
        ("  ", false),
        ("answer", false),
    ] {
        let engine = Arc::new(ScriptedEngine::new());
        let mut script = Script::new(vec![ScriptStep::Output(transcript(text))]);
        if usage {
            script = script.with_measurements(vec![measurement()]);
        }
        engine.script_engine(
            "fixture-model",
            script.with_vendor_request_id("fixture-request"),
        );
        let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
        let id = fixture.submit().await;
        fixture.settle().await;
        let status = fixture.status(&id).await;
        assert_eq!(
            status.status.as_str(),
            if text.trim().is_empty() {
                "failed"
            } else {
                "done"
            }
        );
        if text.trim().is_empty() {
            assert_eq!(status.failure.unwrap().code, "engine_empty_result");
        }
        let entries = fixture.entries().await;
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        let record = &entries["entries"][0]["record"];
        assert_eq!(
            record["measurements"][0]["quantity"],
            if usage { "17" } else { "1" }
        );
        assert_eq!(
            record["measurements"][0]["measure"],
            if usage { "billed" } else { "observed" }
        );
        assert_eq!(record["vendor_request_id"], "fixture-request");
        assert_eq!(
            fixture
                .observations()
                .iter()
                .map(|value| value["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["admission_started", "run_finished"]
        );
        assert_eq!(
            fixture.observations()[0]["event_id"],
            format!("{id}/1/started")
        );
        assert_eq!(
            fixture.observations()[1]["event_id"],
            format!("{id}/1/finished")
        );
        assert_eq!(
            fixture.key_calls(),
            [VaultCall::GetScoped {
                credential_id: "fixture-credential".into()
            }]
        );
        fixture
            .services
            .jobs
            .cancel("alice", CancelRequest::new(id))
            .await
            .unwrap();
        fixture.settle().await;
        assert_eq!(fixture.entries().await, entries);
        assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    }
}

#[tokio::test]
async fn object_write_refusal_preserves_billed_usage_and_vendor_request_id() {
    let engine = Arc::new(ScriptedEngine::new());
    let measurements = vec![
        measurement(),
        json!({"role":"output", "unit":"token", "quantity":"3", "measure":"billed", "source":"vendor_reply"}),
    ];
    // An oversized transcript takes the same object-write path as media output.
    let output = transcript(&"a".repeat(cortexkit_role_media::MESSAGE_MAX + 1));
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(output)])
            .with_measurements(measurements.clone())
            .with_vendor_request_id("fixture-billed-request"),
    );
    let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
    // Fail only the output commit, leaving job and usage transactions operational.
    fixture
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(
            "CREATE TRIGGER fail_output_write BEFORE INSERT ON object_values
             BEGIN SELECT RAISE(ABORT, 'injected object write failure'); END;",
        )
        .unwrap();

    let id = fixture.submit().await;
    fixture.settle().await;
    let status = fixture.status(&id).await;
    assert_eq!(status.status.as_str(), "failed");
    let failure = Failure::new(
        "object_store_unavailable".into(),
        RefusalClass::Transient,
        "object storage is unavailable".into(),
    );
    assert_eq!(status.failure, Some(failure.clone()));
    let entries = fixture.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(entries["entries"][0]["seq"], 1);
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "failed");
    assert_eq!(record["failure"], serde_json::to_value(failure).unwrap());
    assert_eq!(record["measurements"], json!(measurements));
    assert_eq!(record["vendor_request_id"], "fixture-billed-request");
    let stored = fixture
        .services
        .usage
        .bus_next()
        .await
        .unwrap()
        .unwrap()
        .record
        .unwrap();
    assert!(!stored.incomplete);
    assert_eq!(
        fixture
            .observations()
            .iter()
            .map(|value| value["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "run_finished"]
    );

    fixture
        .services
        .jobs
        .cancel("alice", CancelRequest::new(id))
        .await
        .unwrap();
    fixture.settle().await;
    assert_eq!(fixture.entries().await, entries);
    assert_eq!(fixture.observations().len(), 2);
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
}

#[tokio::test]
async fn local_attempt_never_calls_routing_or_vault_and_has_one_local_record() {
    let fixture = Fixture::new(
        Arc::new(ScriptedEngine::new()),
        "local",
        true,
        Config::default(),
    )
    .await;
    let id = fixture.submit().await;
    fixture.settle().await;
    assert_eq!(fixture.status(&id).await.status.as_str(), "done");
    let entries = fixture.entries().await;
    let record = &entries["entries"][0]["record"];
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(record["charge_basis"], "local");
    for key in ["credential_ref", "auth_method", "vendor_request_id"] {
        assert!(record.get(key).is_none());
    }
    assert!(fixture.peer.calls().is_empty());
    assert!(fixture.key_calls().is_empty());
}

#[tokio::test]
async fn passthrough_failure_keeps_open_class_and_one_identical_bounded_message() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine("fixture-model", Script::new(vec![ScriptStep::Failure(json!({"code":"engine_crashed", "class":"future-class", "message":"ü".repeat(1_100), "detail":{"vendor":"fixture"}}))]));
    let fixture = Fixture::new(engine, "fixture", false, Config::default()).await;
    let id = fixture.submit().await;
    fixture.settle().await;
    let failure = serde_json::to_value(fixture.status(&id).await.failure.unwrap()).unwrap();
    assert_eq!(failure["class"], "future-class");
    assert_eq!(failure["code"], "engine_crashed");
    assert_eq!(failure["message"], "ü".repeat(1_024));
    assert_eq!(
        fixture.entries().await["entries"][0]["record"]["failure"],
        failure
    );
}

#[tokio::test]
async fn decoded_duration_and_vault_refusals_never_start_an_attempt() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::default().with_decoded_duration_ms(2_001),
    );
    let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
    let id = fixture.submit().await;
    fixture.settle().await;
    let failure = fixture.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "input_too_large");
    assert_eq!(
        failure.detail.unwrap(),
        [
            ("field".into(), "input.audio".into()),
            ("limit".into(), "max_duration_ms".into())
        ]
        .into()
    );
    assert!(fixture.key_calls().is_empty());
    assert!(fixture.entries().await["entries"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(fixture.observations()[0]["kind"], "run_finished");
    assert_eq!(fixture.observations().len(), 1);
    assert!(engine.engine_inputs("fixture-model").is_empty());

    for (class, transient) in [
        (CredentialErrorClass::CredentialAbsent, false),
        (CredentialErrorClass::AuthRequired, false),
        (CredentialErrorClass::Unauthorized, false),
        (CredentialErrorClass::Permanent, false),
        (CredentialErrorClass::ContextOverflow, false),
        (CredentialErrorClass::InvalidResponse, false),
        (CredentialErrorClass::Unclassified, false),
        (CredentialErrorClass::Transient, true),
        (CredentialErrorClass::Transport, true),
        (CredentialErrorClass::Unavailable, true),
    ] {
        let fixture = Fixture::new(
            Arc::new(ScriptedEngine::new()),
            "fixture",
            false,
            Config::default(),
        )
        .await;
        fixture
            .vault
            .script("fixture-credential", vec![VaultReply::Error(class)]);
        let id = fixture.submit().await;
        fixture.settle().await;
        let failure = fixture.status(&id).await.failure.unwrap();
        assert_eq!(failure.code, "credential_unavailable");
        assert_eq!(
            failure.class,
            if transient {
                RefusalClass::Transient
            } else {
                RefusalClass::Permanent
            }
        );
        assert_eq!(failure.retry_after_ms, transient.then_some(5_000));
        assert!(failure.message.contains("fixture-credential"));
        assert_eq!(fixture.key_calls().len(), 1);
        assert!(fixture.entries().await["entries"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(fixture.observations().len(), 1);
        assert_eq!(fixture.observations()[0]["kind"], "run_finished");
    }
}

#[test]
fn observed_seconds_have_exact_millisecond_precision_without_trailing_zeros() {
    for (ms, seconds) in [
        (0, "0"),
        (1, "0.001"),
        (10, "0.01"),
        (999, "0.999"),
        (1_000, "1"),
        (1_500, "1.5"),
        (10_001, "10.001"),
    ] {
        assert_eq!(super::outcome::seconds(ms), seconds);
    }
}

struct ExpiringVault {
    vault: Arc<ScopedVault>,
    peer: RecordingRoutingPeer,
}
#[async_trait]
impl VaultService for ExpiringVault {
    async fn get_scoped(
        &self,
        credential: &str,
    ) -> Result<crate::vault::ScopedCredential, Refusal> {
        let result = self.vault.get_scoped(credential).await;
        self.peer.advance_clock(1_000_000);
        result
    }
}

struct ClassifiedEngine(ClassifiedOutcome, Option<String>, Option<u64>);
#[async_trait]
impl Engine for ClassifiedEngine {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        Ok(EngineReport::new(
            Err(EngineFailure::Classified {
                outcome: self.0.clone(),
                message: "fixture vendor response".into(),
                provider_code: self.1.clone(),
                retry_after_ms: self.2,
            }),
            None,
            None,
            request.decoded_duration_ms,
        ))
    }
}

#[tokio::test]
async fn classified_outcome_table_preserves_codes_classes_retries_vault_and_observation_order() {
    use ClassifiedOutcome::*;
    let rows = [
        (
            "openai",
            CredentialInvalid,
            Some("invalid_api_key"),
            None,
            "credential_invalid",
            false,
            None,
            Some("credential_refused"),
            true,
        ),
        (
            "google",
            CredentialInvalid,
            Some("API_KEY_INVALID"),
            None,
            "credential_invalid",
            false,
            None,
            Some("credential_refused"),
            false,
        ),
        (
            "openai",
            Billing,
            Some("insufficient_quota"),
            None,
            "vendor_billing",
            false,
            None,
            Some("credential_refused"),
            false,
        ),
        (
            "openai",
            RateLimited,
            Some("rate_limit"),
            Some(37_000),
            "vendor_rate_limited",
            true,
            Some(37_000),
            Some("transient_backoff"),
            false,
        ),
        (
            "google",
            RateLimited,
            None,
            None,
            "vendor_rate_limited",
            true,
            Some(20_000),
            Some("transient_backoff"),
            false,
        ),
        (
            "google",
            Refused,
            Some("PERMISSION_DENIED"),
            None,
            "vendor_refused",
            false,
            None,
            None,
            false,
        ),
        (
            "openai",
            Refused,
            Some("payment_required"),
            None,
            "vendor_refused",
            false,
            None,
            None,
            false,
        ),
        (
            "openai",
            Unavailable,
            None,
            None,
            "vendor_unavailable",
            true,
            Some(5_000),
            None,
            false,
        ),
        (
            "openai",
            MalformedReply,
            None,
            None,
            "vendor_malformed_reply",
            false,
            None,
            None,
            false,
        ),
        (
            "google",
            EmptyResult,
            None,
            None,
            "engine_empty_result",
            true,
            None,
            None,
            false,
        ),
    ];
    for declared in [true, false] {
        for (
            provider,
            outcome,
            provider_code,
            hint,
            code,
            transient,
            retry,
            observation,
            report_auth,
        ) in &rows
        {
            let engine = Arc::new(ClassifiedEngine(
                outcome.clone(),
                provider_code.map(str::to_owned),
                *hint,
            ));
            let fixture =
                Fixture::configured(engine, provider, false, Config::default(), declared, false)
                    .await;
            let id = fixture.submit().await;
            fixture.settle().await;
            let failure = fixture.status(&id).await.failure.unwrap();
            assert_eq!(failure.code, *code);
            assert_eq!(
                failure.class,
                if *transient {
                    RefusalClass::Transient
                } else {
                    RefusalClass::Permanent
                }
            );
            assert_eq!(failure.retry_after_ms, *retry);
            let entries = fixture.entries().await;
            assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
            assert_eq!(
                entries["entries"][0]["record"]["failure"],
                serde_json::to_value(&failure).unwrap()
            );
            assert_eq!(
                entries["entries"][0]["record"]["measurements"]
                    .as_array()
                    .unwrap()
                    .len(),
                usize::from(matches!(outcome, MalformedReply | EmptyResult))
            );
            let stored = fixture
                .services
                .usage
                .bus_next()
                .await
                .unwrap()
                .unwrap()
                .record
                .unwrap();
            assert_eq!(
                stored.incomplete,
                matches!(outcome, Unavailable | MalformedReply | EmptyResult)
            );
            let mut calls = vec![VaultCall::GetScoped {
                credential_id: "fixture-credential".into(),
            }];
            if *report_auth {
                calls.push(VaultCall::ReportAuthFailure {
                    credential_id: "fixture-credential".into(),
                    record_version: 1,
                    provider_status: 401,
                });
            }
            assert_eq!(fixture.key_calls(), calls);
            let observed = fixture.observations();
            let mut kinds = vec!["admission_started"];
            if declared {
                if let Some(kind) = observation {
                    kinds.push(kind);
                }
            }
            kinds.push("run_finished");
            assert_eq!(
                observed
                    .iter()
                    .map(|value| value["kind"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                kinds
            );
            if declared && observation.is_some() {
                assert_eq!(observed[1]["provider_code"].as_str(), *provider_code);
                assert_eq!(
                    observed[1]["event_id"],
                    format!(
                        "{id}/1/{}",
                        if observation == &Some("transient_backoff") {
                            "backoff"
                        } else {
                            "credential_refused"
                        }
                    )
                );
                if let Some(delay) = retry {
                    assert_eq!(observed[1]["retry_at_ms"], *delay);
                }
            }
            fixture.settle().await;
            assert_eq!(fixture.entries().await, entries);
        }
    }
}

#[tokio::test]
async fn live_admission_is_checked_before_vault_and_again_after_vault_before_start_or_send() {
    for during_vault in [false, true] {
        let engine = Arc::new(ScriptedEngine::new());
        let fixture = Fixture::configured(
            engine.clone(),
            "fixture",
            false,
            Config::default(),
            true,
            during_vault,
        )
        .await;
        let id = fixture.submit().await;
        if !during_vault {
            fixture.peer.advance_clock(1_000_000);
        }
        // Deliberately bypass routing's timer owner: the attempt's own gates must
        // refuse stale work even when the expiry timer has not run yet.
        fixture.services.jobs.settle().await.unwrap();
        assert_eq!(
            fixture.status(&id).await.failure.unwrap().code,
            "admission_lapsed"
        );
        assert_eq!(fixture.key_calls().len(), usize::from(during_vault));
        assert!(engine.engine_inputs("fixture-model").is_empty());
        assert!(fixture.entries().await["entries"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(fixture.observations().len(), 1);
        assert_eq!(fixture.observations()[0]["kind"], "run_finished");
    }
}

#[tokio::test]
async fn cancel_before_reply_and_racing_completion_keep_exactly_one_record_and_sequence() {
    for race in [false, true] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine(
            "fixture-model",
            Script::new(vec![
                ScriptStep::Pause,
                ScriptStep::Output(transcript("answer")),
            ])
            .with_measurements(vec![measurement()]),
        );
        let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
        let id = fixture.submit().await;
        fixture.settle().await;
        if race {
            let cancel = tokio::spawn({
                let jobs = fixture.services.jobs.clone();
                let id = id.clone();
                async move { jobs.cancel("alice", CancelRequest::new(id)).await.unwrap() }
            });
            engine.release_engine("fixture-model");
            cancel.await.unwrap();
        } else {
            fixture
                .services
                .jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap();
        }
        fixture.settle().await;
        let entries = fixture.entries().await;
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        assert_eq!(
            entries["entries"][0]["record"]["status"],
            fixture.status(&id).await.status.as_str()
        );
        assert!(matches!(
            entries["entries"][0]["record"]["status"].as_str(),
            Some("cancelled" | "done")
        ));
        if !race {
            assert_eq!(entries["entries"][0]["record"]["status"], "cancelled");
            assert!(
                fixture
                    .services
                    .usage
                    .bus_next()
                    .await
                    .unwrap()
                    .unwrap()
                    .record
                    .unwrap()
                    .incomplete
            );
        }
        assert!(entries["entries"][0]["record"].get("failure").is_none());
        engine.release_engine("fixture-model");
        fixture.settle().await;
        assert_eq!(fixture.entries().await, entries);
        assert_eq!(fixture.observations().len(), 2);
    }
}

#[tokio::test]
async fn cancelling_never_started_queued_work_has_no_record_and_only_one_finish() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.hold_engine("fixture-model");
    let fixture = Fixture::new(
        engine,
        "fixture",
        false,
        Config {
            transcribe_concurrency: 1,
            ..Config::default()
        },
    )
    .await;
    let mut queued = None;
    for index in 0..4 {
        let mut request = request();
        request.client_job_id = format!("fixture-job-{index}");
        let id = fixture
            .services
            .jobs
            .submit("alice", request)
            .await
            .unwrap()
            .job_id;
        fixture.settle().await;
        if fixture.status(&id).await.status.as_str() == "queued" {
            queued = Some(id);
            break;
        }
    }
    let queued = queued.expect("a held engine must fill the bounded lane");
    let reads = fixture.key_calls().len();
    fixture
        .services
        .jobs
        .cancel("alice", CancelRequest::new(queued.clone()))
        .await
        .unwrap();
    fixture.settle().await;
    fixture
        .services
        .jobs
        .cancel("alice", CancelRequest::new(queued.clone()))
        .await
        .unwrap();
    fixture.settle().await;
    assert!(fixture.entries().await["entries"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(fixture.key_calls().len(), reads);
    let observed: Vec<_> = fixture
        .observations()
        .into_iter()
        .filter(|value| value["admission_id"] == format!("{queued}/1"))
        .collect();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0]["kind"], "run_finished");
    fixture.services.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn opaque_vault_version_skips_auth_report_without_losing_credential_observation() {
    let fixture = Fixture::new(
        Arc::new(ClassifiedEngine(
            ClassifiedOutcome::CredentialInvalid,
            Some("invalid_api_key".into()),
            None,
        )),
        "openai",
        false,
        Config::default(),
    )
    .await;
    fixture.vault.script(
        "fixture-credential",
        vec![VaultReply::Payload(ResolvedCredential::new(
            vec![],
            "opaque-version".into(),
            None,
        ))],
    );
    let id = fixture.submit().await;
    fixture.settle().await;
    assert_eq!(
        fixture.status(&id).await.failure.unwrap().code,
        "credential_invalid"
    );
    assert_eq!(
        fixture.key_calls(),
        [VaultCall::GetScoped {
            credential_id: "fixture-credential".into()
        }]
    );
    assert_eq!(fixture.observations()[1]["kind"], "credential_refused");
    assert_eq!(
        fixture.observations()[1]["provider_code"],
        "invalid_api_key"
    );
}

#[tokio::test]
async fn incomplete_jobs_follow_the_current_reader_declaration_on_each_delivery() {
    let engine = Arc::new(ScriptedEngine::new());
    let failure = ScriptStep::Failure(json!({
        "code":"vendor_unavailable", "class":"transient", "message":"Vendor did not reply"
    }));
    engine.script_engine("fixture-model", Script::new(vec![failure]));
    let fixture = Fixture::new(engine, "fixture", false, Config::default()).await;
    fixture.submit().await;
    fixture.settle().await;

    let peers = RecordingContextInputs::new();
    let reader = |module_id, provides: &[&str]| json!({"module_id":module_id, "provides":provides});
    let capable = reader(
        "astrocyte",
        &[cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY],
    );
    peers.script("catalog_list", vec![
        Ok(json!({"modules":[reader("astrocyte", &[]), reader("another-module", &[cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY])]})),
        Ok(json!({"modules":[capable.clone()]})),
        Ok(json!({"modules":[]})),
        Err(crate::peers::PeerError::Unavailable),
        Ok(json!({"modules":[capable]})),
    ]);
    let usage = Usage::for_spending_tracker(fixture.store.clone()).with_reader_presence(Arc::new(
        crate::context::UsageReaderCatalog(Arc::new(peers.clone())),
    ));
    let read = || usage.read("reserved:astrocyte", UsageReadRequest::new(100));
    let old = read().await.unwrap();
    let new = read().await.unwrap();
    let mut expected = old.clone();
    let record = expected.entries[0].record.as_mut().unwrap();
    assert_eq!(record.status, UsageStatus::Failed);
    assert!(!record.incomplete);
    record.incomplete = true;
    assert_eq!(new, expected);
    assert_eq!(read().await.unwrap(), old);
    assert_eq!(read().await.unwrap(), old);
    assert_eq!(read().await.unwrap(), new);
    assert_eq!(peers.calls().len(), 5);

    let bus = Arc::new(crate::peers::fake::bus::RecordingBus::default());
    let session = crate::peers::bus::BusSession::default();
    session.install(bus.clone());
    assert_eq!(session.publish_usage_once(&usage).await, Ok(true));
    let output = bus.attempts.lock().unwrap();
    let [event] = output.as_slice() else {
        panic!("expected one usage wake-up")
    };
    assert_eq!(event.event, "usage_recorded");
    assert_eq!(
        serde_json::from_slice::<UsageRecord>(&event.body).unwrap(),
        *old.entries[0].record.as_ref().unwrap()
    );
}

#[tokio::test]
async fn deadline_and_client_timeout_write_missing_usage_and_release_once() {
    for deadline in [true, false] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine("fixture-model", Script::new(vec![ScriptStep::Pause]));
        let config = Config {
            vendor_timeout_s: 1,
            ..Config::default()
        };
        let fixture = Fixture::new(engine, "fixture", false, config).await;
        let mut request = request();
        if deadline {
            request.deadline_ms = Some(10);
        }
        let id = fixture
            .services
            .jobs
            .submit("alice", request)
            .await
            .unwrap()
            .job_id;
        fixture.settle().await;
        let due = fixture
            .services
            .jobs
            .next_timer_ms()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(due, if deadline { 10 } else { 1_000 });
        fixture.peer.advance_clock(due);
        fixture.services.jobs.fire_timer(due).await.unwrap();
        fixture.settle().await;
        let failure = fixture.status(&id).await.failure.unwrap();
        assert_eq!(
            failure.code,
            if deadline {
                "deadline_exceeded"
            } else {
                "vendor_unavailable"
            }
        );
        assert_eq!(failure.class, RefusalClass::Transient);
        assert_eq!(
            failure.retry_after_ms,
            if deadline { None } else { Some(5_000) }
        );
        let entries = fixture.entries().await;
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        assert_eq!(entries["entries"][0]["record"]["measurements"], json!([]));
        assert!(
            fixture
                .services
                .usage
                .bus_next()
                .await
                .unwrap()
                .unwrap()
                .record
                .unwrap()
                .incomplete
        );
        assert_eq!(fixture.observations().len(), 2);
    }
}

struct StoreCrashEngine(std::sync::OnceLock<Arc<Mutex<Store>>>);

#[tokio::test]
async fn lapse_stops_failure_observation_retries_before_run_finished() {
    let fixture = Fixture::new(
        Arc::new(ClassifiedEngine(
            ClassifiedOutcome::CredentialInvalid,
            Some("invalid_api_key".into()),
            None,
        )),
        "openai",
        false,
        Config::default(),
    )
    .await;
    fixture.peer.set_admission_ttl_ms(1_000);
    fixture.peer.refuse_renewals(true);
    fixture
        .routing_fake
        .failure_observations(FailureObservationBehavior::Refuse);
    let id = fixture.submit().await;
    fixture.settle().await;
    let entries = fixture.entries().await;
    assert_eq!(
        fixture.status(&id).await.failure.unwrap().code,
        "credential_invalid"
    );
    assert_eq!(fixture.observations().len(), 2);
    fixture.peer.advance_clock(500);
    fixture.services.routing.fire_timer(500).await.unwrap();
    fixture.peer.advance_clock(500);
    fixture.services.routing.fire_timer(1_000).await.unwrap();
    fixture.settle().await;
    let finished = fixture.observations();
    assert_eq!(
        finished
            .iter()
            .map(|value| value["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "credential_refused", "run_finished"]
    );
    fixture.peer.advance_clock(3_000);
    fixture.services.jobs.fire_timer(4_000).await.unwrap();
    fixture.settle().await;
    assert_eq!(
        fixture.observations(),
        finished,
        "a released admission must never send another observation"
    );
    assert_eq!(fixture.entries().await, entries);
    assert_eq!(
        fixture.services.routing.next_timer_ms().await.unwrap(),
        None
    );
    fixture.assert_only_deletion_is_due().await;
}

#[async_trait]
impl Engine for StoreCrashEngine {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let reply = EngineReport::new(
            Ok(serde_json::from_value(transcript("vendor answered")).unwrap()),
            None,
            None,
            request.decoded_duration_ms,
        );
        // Close the durable connection after the reply, leaving subsequent
        // finalization unable to access its tables until a replacement opens it.
        let old = std::mem::replace(
            &mut *self.0.get().unwrap().lock().unwrap(),
            Store::in_memory().unwrap(),
        );
        drop(old);
        Ok(reply)
    }
}

#[tokio::test]
async fn store_crash_after_vendor_reply_recovers_module_restarted_with_exactly_one_record() {
    let engine = Arc::new(StoreCrashEngine(std::sync::OnceLock::new()));
    let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
    assert!(engine.0.set(fixture.store.clone()).is_ok());
    let id = fixture.submit().await;
    fixture.services.jobs.settle().await.unwrap();
    fixture.services.jobs.shutdown().await.unwrap();
    *fixture.store.lock().unwrap() =
        Store::open(fixture.directory.path().join("media.sqlite")).unwrap();
    let config = Config::default();
    let clock: Arc<dyn Clock> = Arc::new(PeerClock(fixture.peer.clone()));
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&[Fact::new(
        Kind::Transcribe,
        "fixture".into(),
        "fixture-model".into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    )]);
    let catalog =
        crate::service::fake::synthetic_catalog(fixture.store.clone(), &rows, bases.as_ref());
    let restarted = assemble(AssemblyInputs {
        voice_front: None,
        stream_engines: None,
        store: fixture.store.clone(),
        clock: clock.clone(),
        routing: Arc::new(RoutingPeerFake::new(fixture.peer.clone()).client()),
        vault: Arc::new(ScopedVault::new(fixture.vault.clone())),
        inventory: fixture.inventory.clone(),
        context: Arc::new(crate::context::with_inputs(
            Arc::new(RecordingContextInputs::new()),
            clock,
            &config,
        )),
        engines: [(
            (Kind::Transcribe, "fixture".into(), "fixture-model".into()),
            Arc::new(ScriptedEngine::new()) as Arc<dyn Engine>,
        )]
        .into(),
        rows,
        catalog,
        facts: vec![Fact::new(
            Kind::Transcribe,
            "fixture".into(),
            "fixture-model".into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        )],
        config,
    })
    .unwrap();
    for _ in 0..2 {
        restarted.jobs.startup().await.unwrap();
        restarted.usage.startup().await.unwrap();
        restarted.routing.startup().await.unwrap();
        restarted.routing.settle().await.unwrap();
        let status = restarted
            .jobs
            .status("alice", StatusRequest::new(id.clone()))
            .await
            .unwrap();
        assert_eq!(status.failure.as_ref().unwrap().code, "module_restarted");
        let entries = serde_json::to_value(
            restarted
                .usage
                .read("reserved:astrocyte", UsageReadRequest::new(100))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        assert_eq!(entries["entries"][0]["seq"], 1);
        assert_eq!(
            entries["entries"][0]["record"]["failure"],
            serde_json::to_value(status.failure).unwrap()
        );
        assert_eq!(entries["entries"][0]["record"]["measurements"], json!([]));
        assert!(
            restarted
                .usage
                .bus_next()
                .await
                .unwrap()
                .unwrap()
                .record
                .unwrap()
                .incomplete
        );
    }
    assert_eq!(fixture.observations().len(), 2);
    assert_eq!(fixture.observations()[1]["kind"], "run_finished");
}

#[derive(Clone)]
struct ObservationPeer {
    inner: RoutingPeerFake,
    groups: Arc<Mutex<Vec<String>>>,
    lifecycle: FailureObservationBehavior,
}

#[async_trait]
impl crate::peers::PeerTransport for ObservationPeer {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, crate::peers::PeerError> {
        use cortexkit_role_routing::{describe::RoleDescribe, wire::reply_body};
        if method == "role.describe" {
            let mut describe = RoleDescribe::new(vec![], false);
            describe.capabilities = self.groups.lock().unwrap().clone();
            return reply_body(&describe).map_err(|_| crate::peers::PeerError::InvalidReply);
        }
        let answer = crate::peers::PeerTransport::call(&self.inner, method, params.clone()).await;
        if method == "route.account_observe"
            && matches!(
                params["kind"].as_str(),
                Some("admission_started" | "run_finished")
            )
        {
            match self.lifecycle {
                FailureObservationBehavior::Answer => {}
                FailureObservationBehavior::Refuse => {
                    return Err(crate::peers::PeerError::Refused(json!({
                        "code":"invalid_request", "message":"fixture lifecycle refusal"
                    })));
                }
                FailureObservationBehavior::NeverAnswer => return std::future::pending().await,
            }
        }
        answer
    }
}

fn observation_rows() -> Vec<(&'static str, ClassifiedOutcome, &'static str, Option<u64>)> {
    vec![
        (
            "openai",
            ClassifiedOutcome::CredentialInvalid,
            "invalid_api_key",
            None,
        ),
        (
            "google",
            ClassifiedOutcome::CredentialInvalid,
            "API_KEY_INVALID",
            None,
        ),
        (
            "openai",
            ClassifiedOutcome::Billing,
            "insufficient_quota",
            None,
        ),
        (
            "openai",
            ClassifiedOutcome::RateLimited,
            "rate_limit",
            Some(37_000),
        ),
        (
            "google",
            ClassifiedOutcome::RateLimited,
            "RESOURCE_EXHAUSTED",
            None,
        ),
        (
            "openai",
            ClassifiedOutcome::RateLimited,
            "requests_per_minute",
            None,
        ),
        (
            "google",
            ClassifiedOutcome::RateLimited,
            "RATE_LIMIT_EXCEEDED",
            Some(500),
        ),
    ]
}

#[tokio::test]
async fn failure_observations_use_the_groups_last_described_and_vendor_codes_at_nonzero_time() {
    for groups in [
        vec!["observe_backoff", "observe_credential_refused"],
        vec!["observe_backoff"],
        vec![],
    ] {
        for (provider, outcome, provider_code, hint) in observation_rows() {
            let rate_limited = outcome == ClassifiedOutcome::RateLimited;
            let declared = Arc::new(Mutex::new(groups.iter().map(|g| (*g).into()).collect()));
            let fixture = Fixture::with_options(
                Arc::new(ClassifiedEngine(outcome, Some(provider_code.into()), hint)),
                provider,
                Config::default(),
                FixtureOptions {
                    declared: true,
                    ..FixtureOptions::default()
                },
                |inner| {
                    crate::peers::RoutingClient::new(Arc::new(ObservationPeer {
                        inner,
                        groups: declared.clone(),
                        lifecycle: FailureObservationBehavior::Answer,
                    }))
                },
            )
            .await;
            // A change at routing counts only once the describe is read again.
            *declared.lock().unwrap() = if groups.len() == 2 {
                vec![]
            } else {
                vec![
                    "observe_backoff".into(),
                    "observe_credential_refused".into(),
                ]
            };
            fixture.peer.advance_clock(42_000);
            let id = fixture.submit().await;
            fixture.settle().await;
            let observations = fixture.observations();
            let sends_failure = !groups.is_empty() && (rate_limited || groups.len() == 2);
            assert_eq!(observations.len(), if sends_failure { 3 } else { 2 });
            assert_eq!(observations[0]["kind"], "admission_started");
            assert_eq!(observations.last().unwrap()["kind"], "run_finished");
            if sends_failure {
                let (kind, suffix) = if rate_limited {
                    ("transient_backoff", "backoff")
                } else {
                    ("credential_refused", "credential_refused")
                };
                let failure = &observations[1];
                assert_eq!(failure["kind"], kind);
                assert_eq!(failure["event_id"], format!("{id}/1/{suffix}"));
                assert_eq!(failure["admission_id"], format!("{id}/1"));
                assert_eq!(failure["observed_at_ms"], 42_000);
                assert_eq!(failure["provider_code"], provider_code);
                if rate_limited {
                    assert_eq!(failure["retry_at_ms"], 42_000 + hint.unwrap_or(20_000));
                } else {
                    assert!(failure.get("retry_at_ms").is_none());
                }
            }
            assert_eq!(
                fixture.entries().await["entries"].as_array().unwrap().len(),
                1
            );
        }
    }
}

#[tokio::test]
async fn refused_and_unanswered_failure_observations_retry_three_times_then_finish() {
    for behavior in [
        FailureObservationBehavior::Refuse,
        FailureObservationBehavior::NeverAnswer,
    ] {
        for (provider, outcome, provider_code, hint) in observation_rows() {
            let report_auth =
                provider == "openai" && outcome == ClassifiedOutcome::CredentialInvalid;
            let fixture = Fixture::new(
                Arc::new(ClassifiedEngine(outcome, Some(provider_code.into()), hint)),
                provider,
                false,
                Config::default(),
            )
            .await;
            fixture.routing_fake.failure_observations(behavior);
            let id = fixture.submit().await;
            fixture.advance_jobs(0).await;
            let entries = fixture.entries().await;
            let failure = fixture.status(&id).await.failure.unwrap();
            assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
            assert_eq!(
                entries["entries"][0]["record"]["failure"],
                serde_json::to_value(&failure).unwrap()
            );
            let first = fixture.observations()[1].clone();
            for attempt in 1..=4 {
                let finished = usize::from(
                    attempt == 4 && matches!(behavior, FailureObservationBehavior::Refuse),
                );
                assert_eq!(fixture.observations().len(), attempt + 1 + finished);
                if matches!(behavior, FailureObservationBehavior::NeverAnswer) {
                    fixture.advance_jobs(4_999).await;
                    assert_eq!(fixture.observations().len(), attempt + 1);
                    fixture.advance_jobs(1).await;
                }
                if attempt < 4 {
                    fixture.advance_jobs(999).await;
                    assert_eq!(fixture.observations().len(), attempt + 1);
                    fixture.advance_jobs(1).await;
                }
            }
            let observations = fixture.observations();
            assert_eq!(observations.len(), 6);
            assert_eq!(observations[0]["kind"], "admission_started");
            for retried in &observations[1..5] {
                assert_eq!(
                    retried, &first,
                    "every retry must reuse the complete observation"
                );
            }
            assert_eq!(observations[5]["kind"], "run_finished");
            assert_eq!(observations[5]["event_id"], format!("{id}/1/finished"));
            assert_eq!(fixture.status(&id).await.failure.unwrap(), failure);
            assert_eq!(fixture.entries().await, entries);
            let mut calls = vec![VaultCall::GetScoped {
                credential_id: "fixture-credential".into(),
            }];
            if report_auth {
                calls.push(VaultCall::ReportAuthFailure {
                    credential_id: "fixture-credential".into(),
                    record_version: 1,
                    provider_status: 401,
                });
            }
            assert_eq!(fixture.key_calls(), calls);
            fixture.assert_only_deletion_is_due().await;
            fixture.advance_jobs(60_000).await;
            fixture
                .services
                .routing
                .fire_timer(fixture.peer.now_ms())
                .await
                .unwrap();
            fixture.settle().await;
            assert_eq!(
                fixture.observations(),
                observations,
                "dropped observations must not return after release"
            );
            assert_eq!(fixture.entries().await, entries);
        }
    }
}

#[tokio::test]
async fn refused_and_unanswered_lifecycle_observations_are_bounded_and_start_is_not_retried() {
    for behavior in [
        FailureObservationBehavior::Refuse,
        FailureObservationBehavior::NeverAnswer,
    ] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine(
            "fixture-model",
            Script::new(vec![ScriptStep::Output(transcript("answer"))]),
        );
        let fixture = Fixture::with_options(
            engine.clone(),
            "openai",
            Config {
                // Reports don't follow the wait between renewals.
                renewal_retry_ms: 3_217,
                ..Config::default()
            },
            FixtureOptions {
                declared: true,
                ..FixtureOptions::default()
            },
            |inner| {
                crate::peers::RoutingClient::new(Arc::new(ObservationPeer {
                    inner,
                    groups: Arc::new(Mutex::new(vec![
                        "observe_backoff".into(),
                        "observe_credential_refused".into(),
                    ])),
                    lifecycle: behavior,
                }))
            },
        )
        .await;
        let id = fixture.submit().await;
        fixture.advance_jobs(0).await;
        if matches!(behavior, FailureObservationBehavior::NeverAnswer) {
            assert!(engine.engine_inputs("fixture-model").is_empty());
            assert_eq!(
                fixture.services.jobs.next_timer_ms().await.unwrap(),
                Some(REPORT_WAIT_MS)
            );
            fixture.advance_jobs(REPORT_WAIT_MS - 1).await;
            assert!(engine.engine_inputs("fixture-model").is_empty());
            assert_eq!(fixture.observations().len(), 1);
            fixture.advance_jobs(1).await;
            assert_eq!(
                fixture.services.jobs.next_timer_ms().await.unwrap(),
                Some(2 * REPORT_WAIT_MS)
            );
            fixture.advance_jobs(REPORT_WAIT_MS - 1).await;
            assert_eq!(
                fixture.services.jobs.next_timer_ms().await.unwrap(),
                Some(2 * REPORT_WAIT_MS)
            );
            fixture.advance_jobs(1).await;
        }
        assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
        assert_eq!(fixture.status(&id).await.status.as_str(), "done");
        assert_eq!(
            fixture.entries().await["entries"].as_array().unwrap().len(),
            1
        );
        fixture.assert_only_deletion_is_due().await;
        let observations = fixture.observations();
        assert_eq!(observations.len(), 2);
        assert_eq!(observations[0]["event_id"], format!("{id}/1/started"));
        assert_eq!(observations[1]["event_id"], format!("{id}/1/finished"));
        fixture.advance_jobs(10 * REPORT_WAIT_MS).await;
        assert_eq!(
            fixture
                .observations()
                .iter()
                .filter(|v| v["kind"] == "admission_started")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn auth_reporting_parses_u64_versions_even_without_observation_groups() {
    for (version, expected_report) in [
        ("18446744073709551615", Some(u64::MAX)),
        ("18446744073709551616", None),
        ("-1", None),
        ("1.5", None),
    ] {
        let fixture = Fixture::configured(
            Arc::new(ClassifiedEngine(
                ClassifiedOutcome::CredentialInvalid,
                Some("invalid_api_key".into()),
                None,
            )),
            "openai",
            false,
            Config::default(),
            false,
            false,
        )
        .await;
        fixture.vault.script(
            "fixture-credential",
            vec![VaultReply::Payload(ResolvedCredential::new(
                vec![],
                version.into(),
                None,
            ))],
        );
        let id = fixture.submit().await;
        fixture.settle().await;
        let mut expected = vec![VaultCall::GetScoped {
            credential_id: "fixture-credential".into(),
        }];
        if let Some(record_version) = expected_report {
            expected.push(VaultCall::ReportAuthFailure {
                credential_id: "fixture-credential".into(),
                record_version,
                provider_status: 401,
            });
        }
        assert_eq!(fixture.key_calls(), expected);
        assert_eq!(
            fixture.status(&id).await.failure.unwrap().code,
            "credential_invalid"
        );
        assert_eq!(
            fixture
                .observations()
                .iter()
                .map(|v| v["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["admission_started", "run_finished"]
        );
    }
}

#[derive(Default)]
struct BiasEngine(Mutex<Vec<Vec<cortexkit_role_media::bias::BiasTerm>>>, usize);

#[async_trait]
impl Engine for BiasEngine {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Transcribe(input) = request.request.input else {
            panic!("expected transcribe input")
        };
        assert!(
            input.bias.is_none(),
            "the original bias must not bypass the forwarding gate"
        );
        let received = request.terms.len();
        self.0.lock().unwrap().push(request.terms);
        let mut output: cortexkit_role_media::jobs::TranscribeOutput =
            serde_json::from_value(transcript("answer")).unwrap();
        if self.1 != 0 {
            output.bias_applied = Some(cortexkit_role_media::bias::BiasApplied::new(
                received - self.1,
                self.1,
                false,
            ));
        }
        let mut report = EngineReport::new(
            Ok(JobOutput::Transcribe(output)),
            None,
            None,
            request.decoded_duration_ms,
        );
        report
            .selectors
            .insert("fixture_option".into(), "on".into());
        Ok(report)
    }
}

#[tokio::test]
async fn bias_terms_follow_feature_privacy_for_remote_engines_and_report_drops() {
    use cortexkit_role_media::bias::{
        Bias, BiasLimit, BiasTerm, BiasUnit, MediaPrivacy, PrivacyRule,
    };
    for (provider, local) in [
        ("openai", false),
        ("google", false),
        ("fixture", false),
        ("local", true),
    ] {
        for (bias_remote, limit, expected_used) in [
            (true, 2, 2),
            (false, 2, if local { 2 } else { 0 }),
            (true, 0, 0),
        ] {
            let mut config = Config::default();
            config.privacy.insert(
                Kind::Transcribe,
                PrivacyRule::new(MediaPrivacy::RemoteAllowed, bias_remote),
            );
            let engine = Arc::new(BiasEngine::default());
            let fixture = Fixture::with_options(
                engine.clone(),
                provider,
                config,
                FixtureOptions {
                    local,
                    declared: true,
                    bias_limit: Some(BiasLimit::new(BiasUnit::Phrase, limit)),
                    ..FixtureOptions::default()
                },
                |peer| peer.client(),
            )
            .await;
            let terms = vec![
                BiasTerm::new("Juniper".into(), 1.0),
                BiasTerm::new("Maple".into(), 0.8),
                BiasTerm::new("Cedar".into(), 0.6),
            ];
            let mut request = request();
            let JobInput::Transcribe(input) = &mut request.input else {
                unreachable!()
            };
            input.bias = Some(
                Bias::new(terms.clone())
                    .with_prompt("pack prompt is not forwarded for phrase bias".into()),
            );
            let id = fixture
                .services
                .jobs
                .submit("alice", request)
                .await
                .unwrap()
                .job_id;
            fixture.settle().await;
            assert_eq!(
                *engine.0.lock().unwrap(),
                vec![terms[..expected_used].to_vec()],
                "{provider}: local={local}, bias_remote={bias_remote}, limit={limit}"
            );
            let result = fixture
                .services
                .jobs
                .result("alice", ResultRequest::new(id))
                .await
                .unwrap();
            let JobOutput::Transcribe(output) = result else {
                panic!("expected transcript")
            };
            let applied = output.bias_applied.unwrap();
            assert_eq!(applied.terms_used, expected_used);
            assert_eq!(applied.terms_dropped, terms.len() - expected_used);
            assert!(!applied.prompt_used);
        }
    }
}

#[tokio::test]
async fn adapter_bias_drops_are_added_to_runner_drops_and_pricing_selectors_are_saved() {
    use cortexkit_role_media::bias::{
        Bias, BiasApplied, BiasLimit, BiasTerm, BiasUnit, MediaPrivacy, PrivacyRule,
    };
    for (limit, expected_used, expected_dropped) in [(4, 2, 2), (3, 1, 3)] {
        let mut config = Config::default();
        config.privacy.insert(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
        );
        let fixture = Fixture::with_options(
            Arc::new(BiasEngine(Mutex::default(), 2)),
            "fixture",
            config,
            FixtureOptions {
                declared: true,
                bias_limit: Some(BiasLimit::new(BiasUnit::Phrase, limit)),
                ..FixtureOptions::default()
            },
            |peer| peer.client(),
        )
        .await;
        let mut request = request();
        let JobInput::Transcribe(input) = &mut request.input else {
            unreachable!()
        };
        input.bias = Some(Bias::new(
            ["Juniper", "Maple", "Cedar", "Birch"]
                .into_iter()
                .map(|name| BiasTerm::new(name.into(), 1.0))
                .collect(),
        ));
        let id = fixture
            .services
            .jobs
            .submit("alice", request)
            .await
            .unwrap()
            .job_id;
        fixture.settle().await;
        let result = fixture
            .services
            .jobs
            .result("alice", ResultRequest::new(id))
            .await
            .unwrap();
        let JobOutput::Transcribe(output) = result else {
            panic!("expected transcript")
        };
        assert_eq!(
            output.bias_applied,
            Some(BiasApplied::new(expected_used, expected_dropped, false))
        );
        assert_eq!(
            fixture.entries().await["entries"][0]["record"]["selectors"],
            json!({"fixture_option":"on"})
        );
    }
}

#[test]
fn a_vendor_refusal_keeps_only_its_bounded_code_in_the_failure_detail() {
    use colliculus_engines::engine::{ClassifiedOutcome, EngineFailure};
    let refused = |code: Option<&str>| EngineFailure::Classified {
        outcome: ClassifiedOutcome::Refused,
        message: "transcription provider did not return usable text".into(),
        provider_code: code.map(str::to_owned),
        retry_after_ms: None,
    };
    let failure = super::outcome::failure(&refused(Some("INVALID_ARGUMENT")));
    assert_eq!(failure.code, "vendor_refused");
    assert_eq!(
        failure.detail,
        Some([("provider_code".to_owned(), "INVALID_ARGUMENT".to_owned())].into())
    );
    assert_eq!(super::outcome::failure(&refused(None)).detail, None);
}

#[test]
fn whose_fault_a_failed_connection_was_reaches_only_the_log() {
    use crate::logging::{
        tests::{in_fresh_process, Capture},
        RequestLog,
    };
    use colliculus_engines::engine::Fault;
    use cortexkit_role_media::errors::RefusalDetail;
    use tracing_subscriber::prelude::*;
    if !in_fresh_process("attempt::tests::whose_fault_a_failed_connection_was_reaches_only_the_log")
    {
        return;
    }
    let error = EngineFailure::NoConnection(Fault::ProxyUnreachable);
    let failure = super::outcome::failure(&error);
    let unavailable = super::outcome::failure(&EngineFailure::Classified {
        outcome: ClassifiedOutcome::Unavailable,
        message: String::new(),
        provider_code: None,
        retry_after_ms: None,
    });
    assert_eq!(failure.code, "vendor_unavailable");
    assert_eq!(failure, unavailable);

    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let mut logged = Refusal::new(
        failure.code,
        failure.message,
        RefusalDetail::new(failure.class),
    );
    super::outcome::add_fault(&mut logged, &error);
    RequestLog::new("media.stream_transcribe", "alice", &Value::Null).refusal(&logged);
    let lines = capture.0.lock().unwrap();
    assert_eq!(lines[0]["code"], "vendor_unavailable");
    assert_eq!(lines[0]["reason"], "proxy_unreachable");
}
