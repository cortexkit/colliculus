use super::*;
use crate::{
    config::Config,
    describe::EngineCatalog,
    peers::fake::{RecordingContextInputs, RecordingVault, RoutingPeerFake},
    service::{assemble, migrate, AssemblyInputs, Handler},
    vault::ScopedVault,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::store::Store;
use colliculus_engines::engine::fake::ScriptedEngine;
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit, MediaPrivacy, PrivacyRule},
    describe::{Describe, Group, LatencyClass},
};
use cortexkit_role_media_conformance::{
    peers::RecordingRoutingPeer,
    subject::{Script, ScriptStep},
};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;

struct PeerClock(RecordingRoutingPeer);
impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

struct Fixture {
    handler: Handler,
    engine: Arc<ScriptedEngine>,
    peer: RecordingRoutingPeer,
    routing: RoutingPeerFake,
    store: Arc<Mutex<Store>>,
    directory: tempfile::TempDir,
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

impl Fixture {
    async fn new(hold: bool) -> Self {
        Self::with_additional_engines(hold, vec![]).await
    }

    async fn with_additional_engines(hold: bool, additional: Vec<Engine>) -> Self {
        let rule = PrivacyRule::new(MediaPrivacy::RemoteAllowed, true);
        Self::with_privacy(hold, additional, rule).await
    }

    async fn with_privacy(hold: bool, additional: Vec<Engine>, rule: PrivacyRule) -> Self {
        std::fs::create_dir_all("target/scratch").unwrap();
        let directory = tempfile::tempdir_in("target/scratch").unwrap();
        std::fs::create_dir(directory.path().join("audio")).unwrap();
        std::fs::write(
            directory.path().join("phrases.tsv"),
            "id\ttext\np01\tone two\n",
        )
        .unwrap();
        for voice in ["daniel", "ufuk1"] {
            std::fs::write(
                directory.path().join(format!("audio/p01-{voice}.wav")),
                wav(),
            )
            .unwrap();
        }
        let mut database = Store::open(directory.path().join("media.sqlite")).unwrap();
        migrate(&mut database).unwrap();
        let store = Arc::new(Mutex::new(database));
        let peer = RecordingRoutingPeer::new();
        peer.set_admission_ttl_ms(1_000_000);
        let clock: Arc<dyn Clock> = Arc::new(PeerClock(peer.clone()));
        let routing = RoutingPeerFake::new(peer.clone());
        routing.declare_engine_measurements(true);
        let mut config = Config::default();
        config.privacy.insert(Kind::Transcribe, rule);
        let engine = Arc::new(ScriptedEngine::new());
        let mut facts: Vec<_> = ["model-a", "model-b"]
            .into_iter()
            .map(|model| {
                let text = if model == "model-a" {
                    "one two"
                } else {
                    "one three"
                };
                engine.script_engine(
                    model,
                    Script::new(vec![
                        ScriptStep::Output(
                            json!({"text":text,"words":[],"no_speech":false})
                        );
                        2
                    ]),
                );
                if hold {
                    engine.hold_engine(model);
                }
                Engine::new(
                    Kind::Transcribe,
                    "fixture".into(),
                    model.into(),
                    false,
                    vec!["audio/wav".into()],
                    LatencyClass::Interactive,
                )
                .with_languages(vec!["en".into()])
                .with_bias_limit(BiasLimit::new(BiasUnit::Phrase, 2))
            })
            .collect();
        facts.extend(additional);
        let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&facts);
        let catalog = crate::service::fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
        let vault = Arc::new(RecordingVault::new());
        let inventory = crate::service::fake::synthetic_inventory(&vault, &rows).await;
        let services = assemble(AssemblyInputs {
            voice_front: None,
            stream_engines: None,
            store: store.clone(),
            clock: clock.clone(),
            routing: Arc::new(routing.client()),
            vault: Arc::new(ScopedVault::new(vault)),
            inventory,
            context: Arc::new(crate::context::with_inputs(
                Arc::new(RecordingContextInputs::new()),
                clock,
                &config,
            )),
            engines: facts
                .iter()
                .map(|fact| {
                    (
                        (fact.kind.clone(), fact.provider.clone(), fact.model.clone()),
                        engine.clone() as Arc<dyn colliculus_engines::engine::Engine>,
                    )
                })
                .collect(),
            facts: facts.clone(),
            rows,
            catalog,
            config,
        })
        .unwrap();
        let mut described = Describe::new(vec![Group::Jobs, Group::UsageFeed], facts);
        if described
            .engines
            .iter()
            .any(|engine| engine.kind == Kind::StreamTranscribe)
        {
            described.groups.push(Group::StreamTranscribe);
        }
        if described
            .engines
            .iter()
            .any(|engine| engine.kind == Kind::Realtime)
        {
            described.groups.push(Group::Realtime);
            described = described
                .with_token_max_ttl_ms(60_000)
                .with_call_silence_timeout_s(60);
        }
        described = described.with_jobs_survive_restart(true);
        cortexkit_role_media::describe::check_describe(&described).unwrap();
        let handler = Handler::with_catalog(services, EngineCatalog::new(described));
        handler.recover().await.unwrap();
        Self {
            handler,
            engine,
            peer,
            routing,
            store,
            directory,
        }
    }

    async fn call(&self, principal: &str, method: &str, params: Value) -> Result<Value, String> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        match self.handler.request_as(principal, &body).await {
            HandlerOutcome::Response(bytes) => {
                Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
            }
            HandlerOutcome::ErrorWithDetail { code, .. } => Err(code),
            _ => panic!("unexpected handler outcome"),
        }
    }

    fn start_params(&self) -> Value {
        json!({"set_dir":self.directory.path(), "output":self.directory.path().join("results.tsv")})
    }
    async fn start(&self) -> String {
        self.start_with(self.start_params()).await
    }
    async fn start_publishing(&self) -> String {
        let mut params = self.start_params();
        params["publish_as"] = json!("operator-reference-fixture");
        self.start_with(params).await
    }
    async fn start_with(&self, params: Value) -> String {
        self.call("direct", "colliculus.eval_start", params)
            .await
            .unwrap()["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn status(&self, id: &str) -> Value {
        self.call("direct", "colliculus.eval_status", json!({"run_id":id}))
            .await
            .unwrap()
    }
    async fn finished(&self, id: &str) -> Value {
        // A guard against a hung run, not a speed check: every clip commits
        // several store transactions, which take seconds on slow-disk hosts
        // such as GitHub's Windows x64 runners.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let status = self.status(id).await;
                if status["state"] != "running" {
                    return status;
                }
                self.handler.settle().await.unwrap();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn wait_for_job(&self) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                self.handler.settle().await.unwrap();
                let count: i64 = self
                    .store
                    .lock()
                    .unwrap()
                    .connection()
                    .query_row(
                        "SELECT count(*) FROM jobs WHERE status='running'",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                if count > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn operator_admission_refuses_agents_callosum_and_unverified_before_paths() {
    let fixture = Fixture::new(false).await;
    for principal in [
        "agent:alice",
        "reserved:callosum",
        "reserved:alfonso",
        "unverified",
    ] {
        for method in ["colliculus.eval_start", "colliculus.eval_status"] {
            assert_eq!(
                fixture
                    .call(principal, method, json!({}))
                    .await
                    .unwrap_err(),
                "not_allowed"
            );
        }
    }
    assert!(!fixture.directory.path().join("results.tsv").exists());
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn evaluations_start_only_while_routing_offers_them() {
    let fixture = Fixture::new(true).await;
    // Let the describe asked for at startup land while evaluations are offered.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    fixture.routing.declare_engine_measurements(false);
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        fixture
            .call("direct", "colliculus.eval_start", fixture.start_params())
            .await
            .unwrap_err(),
        "not_implemented"
    );
    fixture.routing.declare_engine_measurements(true);
    tokio::time::advance(Duration::from_secs(60)).await;
    fixture.start().await;
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_transcript_too_long_for_one_message_is_scored_like_any_other() {
    let fixture = Fixture::new(false).await;
    // Blanks don't count as words, so only the length is unusual.
    let text = format!("one{}two", " ".repeat(cortexkit_role_media::MESSAGE_MAX));
    let answer = ScriptStep::Output(json!({"text":text,"words":[],"no_speech":false}));
    fixture
        .engine
        .script_engine("model-a", Script::new(vec![answer; 2]));
    let id = fixture.start().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["engines"][0]["model"], "model-a");
    assert_eq!(status["engines"][0]["wer"], 0.0);
    let output = std::fs::read_to_string(fixture.directory.path().join("results.tsv")).unwrap();
    assert_eq!(output.matches(&text).count(), 2);
    let usage = fixture
        .call("reserved:astrocyte", "usage.read", json!({"limit":100}))
        .await
        .unwrap();
    assert_eq!(usage["entries"].as_array().unwrap().len(), 4);
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn evaluation_does_not_list_live_transcription_even_if_declared() {
    let live: Vec<_> = colliculus_engines::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| row.engine.model == "gpt-live-transcribe")
        .map(|row| row.engine)
        .collect();
    assert_eq!(live.len(), 1);
    // Inject the declaration so this tests the evaluation kind filter,
    // independently of the production gate that keeps unserved kinds undeclared.
    let fixture = Fixture::with_additional_engines(false, live).await;
    assert_eq!(fixture.call("direct", "media.submit", json!({
        "client_job_id":"invented-live-model-job", "kind":"transcribe", "model":"gpt-live-transcribe",
        "decision_id":"invented-decision", "input":{"audio":{"mime":"audio/wav","bytes":4,
            "sha256":"a".repeat(64),"object_id":"invented-object"}}
    })).await.unwrap_err(), "unsupported");
    let id = fixture.start().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_total"], 4);
    assert_eq!(
        status["engines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|engine| engine["model"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["model-a", "model-b"]
    );
    let output = std::fs::read_to_string(fixture.directory.path().join("results.tsv")).unwrap();
    assert!(!output.contains("gpt-live-transcribe"));
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn admitted_eval_jobs_finish_with_operator_usage_and_one_evaluation_per_engine() {
    let fixture = Fixture::new(false).await;
    let id = fixture.start_publishing().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_done"], 4);
    assert_eq!(status["clips_total"], 4);
    assert_eq!(
        status["engines"],
        json!([
            {"provider":"fixture", "model":"model-a", "wer":0.0, "clips_without_text":0, "engine_eval_accepted":true},
            {"provider":"fixture", "model":"model-b", "wer":0.5, "clips_without_text":0, "engine_eval_accepted":true}
        ])
    );
    let calls = fixture.peer.calls();
    let admissions: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.account_for")
        .collect();
    assert_eq!(admissions.len(), 4);
    assert!(admissions
        .iter()
        .all(|(_, body)| body.get("decision_id").is_none()));
    let evaluations: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.engine_eval")
        .collect();
    assert_eq!(evaluations.len(), 2);
    for (index, (_, body)) in evaluations.iter().enumerate() {
        assert_eq!(body["metric"], "wer");
        assert_eq!(body["score"], if index == 0 { 1.0 } else { 0.5 });
        assert_eq!(
            body["set"],
            json!({"id":"operator-reference-fixture", "items":2})
        );
    }
    assert!(!calls
        .iter()
        .any(|(method, _)| method == "route.engine_report"));
    assert_eq!(
        calls
            .iter()
            .filter(|(method, body)| method == "route.account_observe"
                && body["kind"] == "run_finished")
            .count(),
        4
    );
    let usage = fixture
        .call("reserved:astrocyte", "usage.read", json!({"limit":100}))
        .await
        .unwrap();
    assert_eq!(usage["entries"].as_array().unwrap().len(), 4);
    for entry in usage["entries"].as_array().unwrap() {
        assert_eq!(entry["record"]["principal"], "direct");
        assert_eq!(entry["record"]["status"], "done");
        assert!(entry["record"].get("caller").is_none());
        // Evaluation spend prices at the engine's ordinary rates.
        assert!(entry["record"]["selectors"]
            .as_object()
            .is_none_or(|selectors| selectors.is_empty()));
    }
    assert_eq!(
        std::fs::read_to_string(fixture.directory.path().join("results.tsv"))
            .unwrap()
            .lines()
            .count(),
        5
    );
    assert_eq!(
        fixture
            .call("direct", "colliculus.eval_start", fixture.start_params())
            .await
            .unwrap_err(),
        "eval_invalid_output"
    );
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_evaluation_is_refused_while_the_persons_audio_stays_on_their_devices() {
    let rule = PrivacyRule::new(MediaPrivacy::LocalOnly, false);
    let fixture = Fixture::with_privacy(false, vec![], rule).await;
    let started = fixture
        .call("direct", "colliculus.eval_start", fixture.start_params())
        .await;
    assert_eq!(started.unwrap_err(), "privacy_local_only");
    assert!(!fixture.directory.path().join("results.tsv").exists());

    // Nor does a request that says it belongs to an evaluation get through.
    let admitted = fixture.peer.calls().len();
    let media = wav();
    let submit = json!({
        "client_job_id":"invented-job", "kind":"transcribe", "model":"model-a",
        "decision_id":"invented-decision", "origin":"operator_eval",
        "input":{"audio":{"mime":"audio/wav", "bytes":media.len(),
            "sha256":format!("{:x}", Sha256::digest(&media)), "data":STANDARD.encode(&media)}}
    });
    let mut plain = submit.clone();
    plain.as_object_mut().unwrap().remove("origin");
    let refused = async |params| {
        fixture
            .call("direct", "media.submit", params)
            .await
            .unwrap_err()
    };
    assert_eq!(refused(plain).await, "privacy_local_only");
    assert_eq!(refused(submit).await, "invalid_params");
    assert_eq!(fixture.peer.calls().len(), admitted);
    for model in ["model-a", "model-b"] {
        assert!(fixture.engine.engine_inputs(model).is_empty());
    }
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn omitted_publication_runs_bias_off_without_engine_evals() {
    let fixture = Fixture::new(false).await;
    let id = fixture.start().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_done"], 4);
    assert!(status["engines"]
        .as_array()
        .unwrap()
        .iter()
        .all(|engine| engine["engine_eval_accepted"] == false));
    assert!(!fixture
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.engine_eval"));
    let output = std::fs::read_to_string(fixture.directory.path().join("results.tsv")).unwrap();
    assert_eq!(output.lines().count(), 5);
    assert!(output
        .lines()
        .skip(1)
        .all(|row| row.split('\t').nth(1) == Some("off")));
    for model in ["model-a", "model-b"] {
        let inputs = fixture.engine.engine_inputs(model);
        assert_eq!(inputs.len(), 2);
        assert!(inputs.iter().all(|input| input.get("bias").is_none()));
    }
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn biased_evaluation_cannot_publish_routing_accuracy() {
    let fixture = Fixture::new(false).await;
    let mut params = fixture.start_params();
    params["bias"] = json!(true);
    params["publish_as"] = json!("operator-reference-fixture");
    assert_eq!(
        fixture
            .call("direct", "colliculus.eval_start", params)
            .await
            .unwrap_err(),
        "eval_invalid_params"
    );
    assert!(!fixture.directory.path().join("results.tsv").exists());
    assert!(fixture.peer.calls().is_empty());
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn biased_evaluation_requires_a_nonempty_single_line_bias_file() {
    let fixture = Fixture::new(false).await;
    for contents in [
        None,
        Some(""),
        Some(" \n"),
        Some(", ,\n"),
        Some("Juniper\nMaple\n"),
    ] {
        if let Some(contents) = contents {
            std::fs::write(fixture.directory.path().join("bias.txt"), contents).unwrap();
        }
        let mut params = fixture.start_params();
        params["bias"] = json!(true);
        assert_eq!(
            fixture
                .call("direct", "colliculus.eval_start", params)
                .await
                .unwrap_err(),
            "eval_invalid_set",
            "bias.txt: {contents:?}"
        );
    }
    assert!(!fixture.directory.path().join("results.tsv").exists());
    assert!(fixture.peer.calls().is_empty());
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_comparison_with_names_is_refused_while_the_person_sends_no_spelling_hints() {
    let rule = PrivacyRule::new(MediaPrivacy::RemoteAllowed, false);
    let fixture = Fixture::with_privacy(false, vec![], rule).await;
    std::fs::write(fixture.directory.path().join("bias.txt"), "Juniper\n").unwrap();
    let mut params = fixture.start_params();
    params["bias"] = json!(true);
    let started = fixture
        .call("direct", "colliculus.eval_start", params)
        .await;
    assert_eq!(started.unwrap_err(), "eval_names_not_allowed");
    assert!(!fixture.directory.path().join("results.tsv").exists());
    assert!(fixture.peer.calls().is_empty());
    fixture.handler.shutdown().await.unwrap();
}

/// A program that anybody can install must not pay for a comparison at the word of any
/// local program.
#[test]
fn released_programs_are_built_without_the_comparison() {
    let manifest = include_str!("../../Cargo.toml");
    assert!(manifest.lines().any(|line| line.trim() == "default = []"));
    let release = include_str!("../../../../scripts/release-build.sh");
    assert!(release.contains("--bin ck-colliculus"));
    assert!(!release.contains("features"));
}

#[tokio::test]
async fn eval_bias_reaches_the_engine_and_respects_its_limit() {
    let fixture = Fixture::new(false).await;
    std::fs::write(
        fixture.directory.path().join("bias.txt"),
        " Juniper , , Maple , Cedar, \n",
    )
    .unwrap();
    let mut params = fixture.start_params();
    params["bias"] = json!(true);
    let id = fixture.start_with(params).await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_done"], 4);
    for model in ["model-a", "model-b"] {
        let inputs = fixture.engine.engine_inputs(model);
        assert_eq!(inputs.len(), 2);
        for input in inputs {
            assert_eq!(input["language"], "en");
            assert_eq!(
                input["bias"],
                json!({"terms":[{"text":"Juniper","weight":1.0},{"text":"Maple","weight":1.0}]})
            );
        }
    }
    let jobs: Vec<(String, String)> = fixture
        .store
        .lock()
        .unwrap()
        .connection()
        .prepare("SELECT id,request FROM jobs WHERE origin='operator_eval'")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(jobs.len(), 4);
    for (job_id, request) in jobs {
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(
            request["input"]["bias"],
            json!({"terms":[{"text":"Juniper","weight":1.0},{"text":"Maple","weight":1.0},{"text":"Cedar","weight":1.0}]})
        );
        let result = fixture
            .call("direct", "media.result", json!({"job_id":job_id}))
            .await
            .unwrap();
        assert_eq!(
            result["bias_applied"],
            json!({"terms_used":2,"terms_dropped":1,"prompt_used":false})
        );
    }
    let output = std::fs::read_to_string(fixture.directory.path().join("results.tsv")).unwrap();
    assert_eq!(output.lines().count(), 5);
    assert!(output
        .lines()
        .skip(1)
        .all(|row| row.split('\t').nth(1) == Some("on")));
    assert!(!fixture
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.engine_eval"));
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn wire_bias_stays_blocked_with_forwarding_off() {
    let rule = PrivacyRule::new(MediaPrivacy::RemoteAllowed, false);
    let fixture = Fixture::with_privacy(false, vec![], rule).await;
    let audio = wav();
    let answer = fixture
        .call(
            "reserved:callosum",
            "media.submit",
            json!({
                "client_job_id":"phone-bias-job", "model":"model-a", "kind":"transcribe",
                "decision_id":"invented-phone-decision",
                "input":{
                    "audio":{"mime":"audio/wav", "bytes":audio.len(), "sha256":format!("{:x}", Sha256::digest(&audio)), "data":STANDARD.encode(audio)},
                    "bias":{"terms":[{"text":"Juniper", "weight":1.0}]}
                }
            }),
        )
        .await
        .unwrap();
    let params = json!({"job_id":answer["job_id"]});
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            fixture.handler.settle().await.unwrap();
            let status = fixture
                .call("reserved:callosum", "media.status", params.clone())
                .await
                .unwrap();
            if status["status"] == "done" {
                break;
            }
            assert!(
                status["status"] == "queued" || status["status"] == "running",
                "{status}"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let inputs = fixture.engine.engine_inputs("model-a");
    assert_eq!(inputs.len(), 1);
    assert!(inputs[0].get("bias").is_none());
    let result = fixture
        .call("reserved:callosum", "media.result", params)
        .await
        .unwrap();
    assert_eq!(
        result["bias_applied"],
        json!({"terms_used":0,"terms_dropped":1,"prompt_used":false})
    );
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn active_run_refuses_second_start_preserves_phone_slot_and_shutdown_aborts() {
    let fixture = Fixture::new(true).await;
    let id = fixture.start_publishing().await;
    fixture.wait_for_job().await;
    let status = fixture.status(&id).await;
    assert_eq!(status["state"], "running");
    assert_eq!(status["clips_done"], 0);
    assert_eq!(
        fixture
            .call("direct", "colliculus.eval_start", fixture.start_params())
            .await
            .unwrap_err(),
        "eval_running"
    );
    let (origin, slot, request): (String, String, String) = fixture
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT origin,lane_slot,request FROM jobs", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap();
    assert_eq!(origin, "operator_eval");
    assert_eq!(slot, "long");
    assert!(serde_json::from_str::<Value>(&request)
        .unwrap()
        .get("decision_id")
        .is_none());
    let audio = wav();
    let mut request = json!({"client_job_id":"phone-job", "model":"model-b", "kind":"transcribe", "input":{"audio":{"mime":"audio/wav", "bytes":audio.len(), "sha256":format!("{:x}", Sha256::digest(&audio)), "data":STANDARD.encode(audio)}}});
    // The internal seam must not weaken wire admission, even for the operator.
    assert_eq!(
        fixture
            .call("direct", "media.submit", request.clone())
            .await
            .unwrap_err(),
        "invalid_params"
    );
    assert_eq!(
        fixture
            .call("reserved:callosum", "media.submit", request.clone())
            .await
            .unwrap_err(),
        "invalid_params"
    );
    request["decision_id"] = json!("invented-phone-decision");
    fixture
        .call("reserved:callosum", "media.submit", request)
        .await
        .unwrap();
    fixture.handler.settle().await.unwrap();
    let slot: String = fixture
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT lane_slot FROM jobs WHERE principal='reserved:callosum'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(slot, "interactive");
    let count: i64 = fixture
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT count(*) FROM jobs WHERE origin='operator_eval'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(
        fixture
            .peer
            .calls()
            .iter()
            .filter(|(method, _)| method == "route.account_for")
            .count(),
        2
    );
    tokio::time::timeout(Duration::from_secs(1), fixture.handler.shutdown())
        .await
        .unwrap()
        .unwrap();
    let before = fixture.peer.calls();
    fixture.engine.release_engine("model-a");
    fixture.engine.release_engine("model-b");
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(fixture.peer.calls(), before);
    assert!(!before
        .iter()
        .any(|(method, _)| method == "route.engine_eval"));
}

#[tokio::test]
async fn a_clip_the_engine_answers_without_text_scores_as_empty_and_the_run_continues() {
    let fixture = Fixture::new(false).await;
    // model-b refuses the first clip and transcribes the second; reference "one two" makes the refused clip
    // two deletions and "one three" one substitution: WER 3/4.
    fixture.engine.script_engine(
        "model-b",
        Script::new(vec![
            ScriptStep::Failure(
                json!({"code":"vendor_refused", "message":"refused", "class":"permanent"}),
            ),
            ScriptStep::Output(json!({"text":"one three","words":[],"no_speech":false})),
        ]),
    );
    let id = fixture.start_publishing().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_done"], 4);
    assert_eq!(status["engines"][1]["model"], "model-b");
    assert_eq!(status["engines"][1]["clips_without_text"], 1);
    assert_eq!(status["engines"][1]["wer"], 0.75);
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_rate_limited_clip_runs_again_and_the_run_finishes() {
    let fixture = Fixture::new(false).await;
    fixture.engine.script_engine(
        "model-b",
        Script::new(vec![
            ScriptStep::Failure(
                json!({"code":"vendor_rate_limited", "message":"slow down", "class":"transient", "retry_after_ms":20000}),
            ),
            ScriptStep::Output(json!({"text":"one two","words":[],"no_speech":false})),
        ]),
    );
    let id = fixture.start().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["clips_done"], 4);
    assert_eq!(status["engines"][1]["clips_without_text"], 0);
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_clip_reports_only_code_and_publishes_no_earlier_engine_score() {
    let fixture = Fixture::new(false).await;
    fixture.engine.script_engine("model-b", Script::new(vec![ScriptStep::Failure(json!({"code":"invented_failure", "message":"private vendor text", "class":"permanent"}))]));
    let id = fixture.start_publishing().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "failed");
    assert_eq!(status["reason"], "invented_failure");
    assert!(!status.to_string().contains("private vendor text"));
    assert!(status["engines"].as_array().unwrap().is_empty());
    assert!(!fixture
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.engine_eval"));
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn submit_routing_refusal_reports_routing_code_in_run_status() {
    let fixture = Fixture::new(false).await;
    fixture
        .routing
        .refuse_admissions(json!({"code":"account_not_authorized", "detail":{}}));
    let id = fixture.start().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "failed", "{status}");
    assert_eq!(status["reason"], "routing_refused:account_not_authorized");
    fixture.handler.shutdown().await.unwrap();
}

#[test]
fn clip_inventory_discovers_voices_and_rejects_missing_reference_audio() {
    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let audio = directory.path().join("audio");
    std::fs::create_dir(&audio).unwrap();
    std::fs::write(audio.join("p01-daniel.wav"), []).unwrap();
    std::fs::write(audio.join("p01-ufuk1.wav"), []).unwrap();
    std::fs::write(audio.join("notes.txt"), []).unwrap();
    let phrases = scoring::phrases("id\ttext\np01\tReference words\n").unwrap();
    let found = clips(directory.path(), &phrases).unwrap();
    assert_eq!(
        found
            .iter()
            .map(|clip| (clip.phrase.as_str(), clip.voice.as_str()))
            .collect::<Vec<_>>(),
        [("p01", "daniel"), ("p01", "ufuk1")]
    );
    let phrases = scoring::phrases("id\ttext\np01\tReference words\np02\tMissing clip\n").unwrap();
    assert!(clips(directory.path(), &phrases).is_err());
}

#[tokio::test]
async fn management_params_require_output_and_reject_credential_arguments() {
    let fixture = Fixture::new(false).await;
    assert_eq!(
        fixture
            .call(
                "direct",
                "colliculus.eval_start",
                json!({"set_dir":fixture.directory.path()})
            )
            .await
            .unwrap_err(),
        "invalid_params"
    );
    let mut params = fixture.start_params();
    params["credential"] = json!("invented-credential-id");
    assert_eq!(
        fixture
            .call("direct", "colliculus.eval_start", params)
            .await
            .unwrap_err(),
        "invalid_params"
    );
    fixture.handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn refused_evaluation_publications_remain_visible_in_done_status() {
    let fixture = Fixture::new(false).await;
    fixture
        .routing
        .engine_measurements(crate::peers::fake::FailureObservationBehavior::Refuse);
    let id = fixture.start_publishing().await;
    let status = fixture.finished(&id).await;
    assert_eq!(status["state"], "done");
    assert!(status["engines"]
        .as_array()
        .unwrap()
        .iter()
        .all(|engine| engine["engine_eval_accepted"] == false));
    assert_eq!(
        fixture
            .peer
            .calls()
            .iter()
            .filter(|(method, _)| method == "route.engine_eval")
            .count(),
        2
    );
    fixture.handler.shutdown().await.unwrap();
}
