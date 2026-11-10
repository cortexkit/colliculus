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
use colliculus_core::{clock::Clock, store::Store};
use colliculus_engines::engine::{
    fake::ScriptedEngine, ClassifiedOutcome, Engine, EngineFailure, EngineReport, EngineRequest,
};
use cortexkit_claustrum_client::{CredentialErrorClass, ResolvedCredential};
use cortexkit_role_media::{
    describe::{Engine as Fact, Kind, LatencyClass},
    errors::{Refusal, RefusalClass},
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
        let vault_service: Arc<dyn VaultService> = if expire_at_vault {
            Arc::new(ExpiringVault {
                vault: scoped,
                peer: peer.clone(),
            })
        } else {
            scoped
        };
        let routing = RoutingPeerFake::new(peer.clone());
        routing.declare_observations(declared);
        let context = Arc::new(crate::context::with_inputs(
            Arc::new(RecordingContextInputs::new()),
            clock.clone(),
            &config,
        ));
        let services = assemble(AssemblyInputs {
            store: store.clone(),
            clock,
            routing: Arc::new(routing.client()),
            vault: vault_service,
            context,
            engines: [("fixture-model".into(), engine)].into(),
            facts: vec![Fact::new(
                Kind::Transcribe,
                provider.into(),
                "fixture-model".into(),
                local,
                vec!["audio/wav".into()],
                LatencyClass::Batch,
            )
            .with_max_duration_ms(2_000)],
            config,
        })
        .unwrap();
        services.routing.role_describe().await.unwrap();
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
            fixture.vault.calls(),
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
    assert!(fixture.vault.calls().is_empty());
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
    assert!(fixture.vault.calls().is_empty());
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
        assert_eq!(fixture.vault.calls().len(), 1);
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
    async fn get_scoped(&self, credential: &str) -> Result<ResolvedCredential, Refusal> {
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
            assert_eq!(fixture.vault.calls(), calls);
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
        assert_eq!(fixture.vault.calls().len(), usize::from(during_vault));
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
    let reads = fixture.vault.calls().len();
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
    assert_eq!(fixture.vault.calls().len(), reads);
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
        fixture.vault.calls(),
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
    assert_eq!(fixture.services.jobs.next_timer_ms().await.unwrap(), None);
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
    let restarted = assemble(AssemblyInputs {
        store: fixture.store.clone(),
        clock: clock.clone(),
        routing: Arc::new(RoutingPeerFake::new(fixture.peer.clone()).client()),
        vault: Arc::new(ScopedVault::new(fixture.vault.clone())),
        context: Arc::new(crate::context::with_inputs(
            Arc::new(RecordingContextInputs::new()),
            clock,
            &config,
        )),
        engines: [(
            "fixture-model".into(),
            Arc::new(ScriptedEngine::new()) as Arc<dyn Engine>,
        )]
        .into(),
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
    }
    assert_eq!(fixture.observations().len(), 2);
    assert_eq!(fixture.observations()[1]["kind"], "run_finished");
}
