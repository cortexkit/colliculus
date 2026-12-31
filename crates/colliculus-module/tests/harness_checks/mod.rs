use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use colliculus_core::{clock::Clock, context::ContextService, jobs::JobService};
use colliculus_module::peers::ContextInputs;
use cortexkit_role_media::{
    describe::{Engine, Group, Kind, LatencyClass},
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{StatusAnswer, StatusRequest},
};
use cortexkit_role_media_conformance::{
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{Agent, MediaSubject, Principals, Request, Script},
};
use serde_json::json;

use crate::harness::{empty_services, Harness};

mod lifecycle;
mod live;
mod timers;

#[tokio::test]
async fn real_assembly_runs_a_fake_job_through_attempt_accounting_and_routing() {
    let subject = Harness::new().await.unwrap();
    subject
        .configure_engines(vec![Engine::new(
            Kind::Synthesize,
            "fixture".into(),
            "fixture-model".into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        )
        .with_voices(vec!["fixture voice".into()])])
        .await
        .unwrap();
    let answer = subject.call_as("alice", Request::new("media.submit", json!({
        "client_job_id":"fixture-job", "model":"fixture-model", "kind":"synthesize", "decision_id":"fixture-decision",
        "input":{"text":"fixture text", "voice":"fixture voice", "format":"audio/wav"}
    }))).await.unwrap()["result"].clone();
    subject.handler().await.settle().await.unwrap();
    let status = subject
        .call_as(
            "alice",
            Request::new("media.status", json!({"job_id":answer["job_id"]})),
        )
        .await
        .unwrap();
    assert_eq!(status["result"]["status"], "done");
    let entries = subject
        .call_as(
            "reserved:astrocyte",
            Request::new("usage.read", json!({"limit":100})),
        )
        .await
        .unwrap();
    let entries = &entries["result"];
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(entries["entries"][0]["record"]["job_id"], answer["job_id"]);
    assert_eq!(
        subject.engine_inputs("fixture-model").await.unwrap().len(),
        1
    );
    assert_eq!(
        subject
            .fixtures
            .vault
            .calls()
            .iter()
            .filter(|call| matches!(
                call,
                colliculus_module::peers::fake::VaultCall::GetScoped { .. }
            ))
            .count(),
        1
    );
    let calls = subject.fixtures.routing.read().unwrap().peer().calls();
    assert_eq!(
        calls
            .iter()
            .map(|(method, request)| (method.as_str(), request["kind"].as_str()))
            .collect::<Vec<_>>(),
        [
            ("route.account_for", None),
            ("route.account_observe", Some("admission_started")),
            ("route.account_observe", Some("run_finished")),
        ]
    );
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(subject.fixtures.bus_fake.attempts.lock().unwrap().len(), 2);
    assert!(subject.fixtures.bus.health().contains("fake_bus_down"));
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn isolated_stores_shared_peer_clock_and_capabilities() {
    let first = Harness::new().await.unwrap();
    let second = Harness::new().await.unwrap();
    assert_ne!(
        first.fixtures.directory.path(),
        second.fixtures.directory.path()
    );
    first
        .fixtures
        .store
        .lock()
        .unwrap()
        .connection()
        .execute("CREATE TABLE isolated_marker (value INTEGER)", [])
        .unwrap();
    let count: i64 = second
        .fixtures
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'isolated_marker'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    let peer = RecordingRoutingPeer::new();
    first
        .configure_peers(peer.clone(), RecordingVendor::new())
        .await
        .unwrap();
    peer.advance_clock(13);
    assert_eq!(first.fixtures.clock.now_ms(), 13);
    first.advance_clock(29).await.unwrap();
    assert_eq!(peer.now_ms(), 42);
    assert_eq!(second.fixtures.clock.now_ms(), 0);
    let capabilities = first.capabilities();
    assert!(capabilities.jobs_survive_restart);
    assert!(!capabilities.retries_transient);
    assert!(!capabilities.has_speech_check);
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn catalog_replaces_exact_facts_on_both_discovery_surfaces() {
    let subject = Harness::new().await.unwrap();
    let engine = Engine::new(
        Kind::StreamTranscribe,
        "invented-provider".into(),
        "invented-model".into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    )
    .with_languages(vec!["tr".into()])
    .with_max_input_bytes(12345)
    .with_max_duration_ms(6789);
    subject
        .configure_engines(vec![engine.clone()])
        .await
        .unwrap();
    let describe = subject
        .call_as("alice", Request::new("role.describe", json!({})))
        .await
        .unwrap()["result"]
        .clone();
    assert_eq!(describe["engines"], json!([engine.clone()]));
    assert_eq!(
        describe["groups"],
        json!([
            "jobs",
            "usage_feed",
            "bias_packs",
            "stream_transcribe",
            "realtime",
            "voice-front/v1",
            "word_times",
            "realtime_languages",
        ])
    );
    let manifest = serde_json::to_value(subject.handler().await.manifest().unwrap()).unwrap();
    assert_eq!(manifest["role_declarations"]["media-provider/v1"], describe);
    assert_eq!(subject.engine_declaration().await.unwrap(), [engine]);
    subject.restart().await.unwrap();
    assert_eq!(
        subject
            .call_as("bob", Request::new("role.describe", json!({})))
            .await
            .unwrap()["result"],
        describe
    );
    subject.configure_engines(vec![]).await.unwrap();
    assert!(subject.engine_declaration().await.unwrap().is_empty());
    assert_eq!(
        colliculus_module::describe::describe().unwrap().groups,
        [
            Group::Jobs,
            Group::UsageFeed,
            Group::BiasPacks,
            Group::StreamTranscribe,
            Group::Realtime,
            Group::VoiceFront,
            Group::WordTimes,
            Group::RealtimeLanguages,
        ]
    );
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn principal_and_pack_hooks_replace_and_replay_configuration() {
    let subject = Harness::with_factory(Arc::new(empty_services))
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "usage-reader",
            vec![
                Agent::new("invented-agent", "alice").with_context_readers(vec!["bob".into()]),
                Agent::new("second-agent", "carol").with_context_readers(vec!["dave".into()]),
            ],
        ))
        .await
        .unwrap();
    assert_eq!(
        subject.fixtures.usage_reader.read().unwrap().as_deref(),
        Some("usage-reader")
    );
    assert_eq!(
        *subject.fixtures.access.read().unwrap(),
        (
            BTreeMap::from([
                ("invented-agent".into(), "alice".into()),
                ("second-agent".into(), "carol".into())
            ]),
            BTreeMap::from([
                ("invented-agent".into(), vec!["bob".into()]),
                ("second-agent".into(), vec!["dave".into()])
            ]),
        )
    );
    let pack = json!({"version":"invented-version", "terms":[], "privacy":{}});
    subject
        .configure_pack("invented-agent", "bias", pack.clone())
        .await
        .unwrap();
    subject
        .configure_pack("invented-agent", "front", json!({"version":"other"}))
        .await
        .unwrap();
    subject.restart().await.unwrap();
    assert_eq!(
        subject.fixtures.packs.read().unwrap()[&("invented-agent".into(), "bias".into())],
        pack
    );
    let fleet = subject
        .fixtures
        .inputs
        .fleet_identity(json!({}))
        .await
        .unwrap();
    assert_eq!(
        fleet,
        subject
            .fixtures
            .inputs
            .fleet_identity(json!({}))
            .await
            .unwrap()
    );
    assert!(serde_json::to_string(&fleet)
        .unwrap()
        .contains("invented-agent"));
    assert_eq!(subject.fixtures.inputs.recording.calls().len(), 2);
    subject
        .configure_principals(Principals::new("new-reader", vec![]))
        .await
        .unwrap();
    assert!(subject.fixtures.access.read().unwrap().0.is_empty());
    assert!(subject.fixtures.access.read().unwrap().1.is_empty());
    assert!(!serde_json::to_string(
        &subject
            .fixtures
            .inputs
            .fleet_identity(json!({}))
            .await
            .unwrap()
    )
    .unwrap()
    .contains("invented-agent"));
    subject.shutdown().await.unwrap();
}

struct PrincipalProbe;

#[async_trait]
impl JobService for PrincipalProbe {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn status(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<StatusAnswer, Refusal> {
        let mut detail = RefusalDetail::new(RefusalClass::Permanent);
        detail.members.insert("principal".into(), json!(principal));
        detail
            .members
            .insert("job_id".into(), json!(request.job_id));
        Err(Refusal::new(
            "invented-refusal".into(),
            "request reached job service".into(),
            detail,
        ))
    }
}

#[tokio::test]
async fn requests_reach_real_handler_with_principal_and_complete_refusal() {
    let subject = Harness::with_factory(Arc::new(|fixtures| {
        let mut services = empty_services(fixtures);
        services.jobs = Arc::new(PrincipalProbe);
        services
    }))
    .await
    .unwrap();
    for principal in ["alice", "bob"] {
        let error = subject
            .call_as(
                principal,
                Request::new("media.status", json!({"job_id":"invented-job"})),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.refusal.unwrap(),
            json!({"code":"invented-refusal", "message":"request reached job service",
            "detail":{"class":"permanent", "principal":principal, "job_id":"invented-job"}})
        );
    }
    assert_eq!(
        subject
            .call_as("alice", Request::new("media.status", json!({})))
            .await
            .unwrap_err()
            .refusal
            .unwrap()["code"],
        "invalid_params"
    );
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_assembly_never_fabricates_wire_success_or_hook_support() {
    let subject = Harness::with_factory(Arc::new(empty_services))
        .await
        .unwrap();
    let error = subject
        .call_as(
            "alice",
            Request::new("media.status", json!({"job_id":"invented-job"})),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.refusal.unwrap(),
        json!({"code":"not_implemented", "message":"media.status is not implemented",
            "detail":{"class":"permanent"}}),
        "the kit takes `causes` out before it compares"
    );
    let error = subject
        .seed_usage_entry(b"corrupt".to_vec())
        .await
        .unwrap_err();
    assert!(error.refusal.is_none());
    assert!(error.message.contains("usage.seed_usage_entry"));
    let core = colliculus_core::context::StubContext;
    assert!(core
        .configure_pack("agent", "transcribe", json!({}))
        .await
        .is_err());
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn engine_controls_vault_and_context_input_fakes_are_wired() {
    use colliculus_engines::engine::{Engine as _, EngineFailure, EngineRequest};
    use colliculus_module::peers::KeySource;
    use cortexkit_role_media_conformance::subject::ScriptStep;
    use std::time::Duration;

    let subject = Harness::new().await.unwrap();
    subject.script_engine("fixture-model", Script::new(vec![ScriptStep::Pause,
        ScriptStep::Failure(json!({"code":"fixture-failure", "class":"future-class", "message":"scripted failure"})),
    ]).with_decoded_duration_ms(321).with_vendor_request_id("fixture-request")).await.unwrap();
    subject.hold_engine("fixture-model").await.unwrap();
    let mut task = tokio::spawn({
        let engine = subject.fixtures.engine.clone();
        async move {
            engine.run(EngineRequest {
                url: String::new(),
                request: serde_json::from_value(json!({"client_job_id":"fixture-job", "kind":"synthesize", "model":"fixture-model",
                    "input":{"text":"fixture", "voice":"fixture", "format":"audio/wav"}})).unwrap(),
                media: vec![], terms: vec![], credential: None, decoded_duration_ms: 0, vendor_job: None,
            }).await.unwrap()
        }
    });
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut task)
        .await
        .is_err());
    assert!(subject
        .engine_inputs("fixture-model")
        .await
        .unwrap()
        .is_empty());
    subject.release_engine("fixture-model").await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut task)
        .await
        .is_err());
    assert_eq!(
        subject.engine_inputs("fixture-model").await.unwrap().len(),
        1
    );
    subject.release_engine("fixture-model").await.unwrap();
    let report = task.await.unwrap();
    let Err(EngineFailure::Passthrough(failure)) = report.outcome else {
        panic!("scripted failure was not passed through")
    };
    assert_eq!(failure.code, "fixture-failure");
    assert_eq!(report.decoded_duration_ms, 321);
    assert_eq!(report.vendor_request_id.as_deref(), Some("fixture-request"));
    assert!(subject
        .fixtures
        .vault
        .get_scoped("fixture-credential")
        .await
        .is_ok());
    assert_eq!(
        subject
            .fixtures
            .vault
            .calls()
            .iter()
            .filter(|call| matches!(
                call,
                colliculus_module::peers::fake::VaultCall::GetScoped { .. }
            ))
            .count(),
        1
    );
    subject
        .fixtures
        .inputs
        .recording
        .script("enumerate", vec![Ok(json!({"result":{"projects":[]}}))]);
    assert_eq!(
        subject.fixtures.inputs.enumerate(json!({})).await.unwrap(),
        json!({"result":{"projects":[]}})
    );
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn service_factory_receives_configuration_before_startup() {
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let subject = Harness::with_factory(Arc::new({
        let snapshots = snapshots.clone();
        move |fixtures| {
            snapshots.lock().unwrap().push((
                fixtures.usage_reader.read().unwrap().clone(),
                fixtures.access.read().unwrap().1.clone(),
                fixtures.catalog.read().unwrap().facts.clone(),
            ));
            empty_services(fixtures)
        }
    }))
    .await
    .unwrap();
    let engine = Engine::new(
        Kind::Transcribe,
        "fixture".into(),
        "configured-model".into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    );
    subject
        .configure_engines(vec![engine.clone()])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "configured-reader",
            vec![Agent::new("configured-agent", "alice").with_context_readers(vec!["bob".into()])],
        ))
        .await
        .unwrap();
    {
        let snapshots = snapshots.lock().unwrap();
        let (usage_reader, context_readers, facts) = snapshots.last().unwrap();
        assert_eq!(usage_reader.as_deref(), Some("configured-reader"));
        assert_eq!(context_readers["configured-agent"], ["bob"]);
        assert_eq!(facts.engines, [engine]);
        assert_eq!(snapshots.len(), 3);
    }
    subject.shutdown().await.unwrap();
}
