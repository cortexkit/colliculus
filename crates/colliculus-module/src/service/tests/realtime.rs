use super::*;
use crate::{
    describe::EngineCatalog,
    realtime::{Lane, TokenChecks},
};
use colliculus_core::{clock::SystemClock, context::RegisteredAgent};
use std::num::NonZeroUsize;
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    Principal,
};

#[async_trait]
impl TokenChecks for Recording {
    async fn authorize(&self, principal: &str, agent: &str) -> Result<RegisteredAgent, Refusal> {
        self.call("token.authorize")?;
        if agent == "directory-down" {
            return Err(internal_error("directory unavailable"));
        }
        if !matches!(principal, "owner" | "reader") || agent == "unknown" {
            return Err(crate::realtime::permanent("unknown_agent"));
        }
        Ok(RegisteredAgent {
            agent_id: agent.into(),
            display_name: "Invented".into(),
            workspace_id: None,
        })
    }
    async fn call_available(&self, _: &str, call_id: &str) -> Result<(), Refusal> {
        self.call("token.reuse")?;
        if call_id == "recorded" {
            return Err(crate::realtime::permanent("call_id_reuse"));
        }
        Ok(())
    }
}

fn fixture(limit: usize) -> (Handler, Lane, Arc<Recording>) {
    let recording = Arc::new(Recording::default());
    let lane = Lane::new(NonZeroUsize::new(limit).unwrap());
    let handler = Handler::with_realtime(
        Services {
            calls: None,
            streams: None,
            objects: recording.clone(),
            jobs: recording.clone(),
            usage: recording.clone(),
            context: recording.clone(),
            routing: recording.clone(),
            clock: Arc::new(SystemClock),
        },
        EngineCatalog::default(),
        lane.clone(),
        recording.clone(),
    );
    (handler, lane, recording)
}

fn token(purpose: &str) -> Value {
    json!({"call_id":"invented-call", "agent_id":"invented-agent", "purpose":purpose,
        "model":"gpt-live-transcribe", "decision_id":"invented-decision"})
}

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn token_engine_kind_mismatch_logs_reason_and_ids() {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;
    let recording = Arc::new(Recording::default());
    let clock = Arc::new(SystemClock);
    let mut store = colliculus_core::store::Store::in_memory().unwrap();
    crate::service::migrate(&mut store).unwrap();
    let store = Arc::new(Mutex::new(store));
    let row = colliculus_engines::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.kind == cortexkit_role_media::describe::Kind::Transcribe)
        .unwrap();
    let model = row.engine.model.clone();
    let calls = Arc::new(
        crate::realtime::Calls::new(crate::realtime::StreamInputs {
            catalog: Arc::new(crate::catalog::CatalogService::new(
                store.clone(),
                Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                crate::catalog::fake::ScriptedTrust::verified(),
            )),
            store,
            clock: clock.clone(),
            routing: recording.clone(),
            vault: Arc::new(crate::vault::StubVault),
            declared: Arc::new(std::sync::RwLock::new(vec![row.engine.clone().into()])),
            rows: vec![row.clone()],
            config: crate::config::Config::default(),
        })
        .unwrap(),
    );
    let handler = Handler::with_realtime(
        Services {
            calls: Some(calls),
            streams: None,
            objects: recording.clone(),
            jobs: recording.clone(),
            usage: recording.clone(),
            context: recording.clone(),
            routing: recording.clone(),
            clock: clock.clone(),
        },
        EngineCatalog::from_engines(vec![row.engine]),
        Lane::new(NonZeroUsize::new(1).unwrap()),
        recording.clone(),
    );
    handler.recover().await.unwrap();
    // Start-up asks routing to describe itself in the background; let that pass.
    while !recording
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call == "routing.describe")
    {
        tokio::task::yield_now().await;
    }
    recording.calls.lock().unwrap().clear();
    let mut params = token("voice_front");
    params["model"] = json!(model);
    let body = serde_json::to_vec(&json!({"method":"realtime.token", "params":params})).unwrap();
    let capture = crate::logging::tests::Capture::default();
    let result = handler
        .request_as("owner", &body)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(
        matches!(result, subc_client_rs::HandlerOutcome::ErrorWithDetail { ref code, .. } if code == "unsupported")
    );
    let events = capture.0.lock().unwrap();
    assert_eq!(events.len(), 1);
    let fields = &events[0];
    for (field, expected) in [
        ("operation", "realtime.token"),
        ("principal", "owner"),
        ("code", "unsupported"),
        ("reason", "engine_kind_mismatch"),
        ("requested_kind", "realtime"),
        ("engine_kind", "transcribe"),
        ("call_id", "invented-call"),
        ("agent_id", "invented-agent"),
        ("decision_id", "invented-decision"),
    ] {
        assert_eq!(
            fields.get(field).map(String::as_str),
            Some(expected),
            "{field}"
        );
    }
    assert_eq!(
        *recording.calls.lock().unwrap(),
        ["token.authorize", "token.reuse"]
    );
}

async fn not_local_first(op: &str) {
    let (handler, lane, recording) = fixture(1);
    let _full = lane.acquire().unwrap();
    let federated = ScopeStamp::new(Principal::Direct, "invented-scope", 1, ScopeKind::Federated);
    for (principal, scope) in [("reserved:callosum", None), ("owner", Some(&federated))] {
        for params in [
            Value::Null,
            json!({"stream_id":"unknown", "seq":0, "data":"AA=="}),
            json!({"stream_id":"invented-stream","model":"gpt-live-transcribe","format":"audio/L16;rate=24000;channels=1"}),
        ] {
            for payload in [None, Some(&b"not a stream payload"[..])] {
                let refusal = handler
                    .dispatch_scoped(principal, scope, false, op, params.clone(), payload)
                    .await
                    .unwrap_err();
                assert_eq!(refusal.code, "stream_not_local");
                assert_eq!(refusal.detail.class, RefusalClass::Permanent);
            }
        }
    }
    assert_eq!(lane.in_use(), 1);
    assert!(recording.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stream_transcribe_checks_locality_before_validation_payload_and_full_lane() {
    not_local_first("media.stream_transcribe").await;
}

#[tokio::test]
async fn stream_audio_checks_locality_before_unknown_stream_payload_and_full_lane() {
    not_local_first("media.stream_audio").await;
}

#[tokio::test]
async fn full_lane_refuses_stream_and_token_before_any_effect_and_health_names_capacity() {
    let (handler, lane, recording) = fixture(1);
    let held = lane.acquire().unwrap();
    let stream = json!({"stream_id":"invented-stream", "model":"gpt-live-transcribe", "format":"audio/L16;rate=24000;channels=1"});
    assert_eq!(
        handler
            .dispatch(
                "reserved:astrocyte",
                "media.stream_transcribe",
                Value::Null,
                None
            )
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    for (principal, op, params) in [
        (
            "reserved:astrocyte",
            "media.stream_transcribe",
            stream.clone(),
        ),
        ("owner", "realtime.token", token("voice_front")),
    ] {
        let refusal = handler
            .dispatch(principal, op, params, None)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "realtime_lane_full");
        assert_eq!(refusal.detail.class, RefusalClass::Transient);
        assert_eq!(lane.in_use(), 1);
    }
    assert_eq!(
        *recording.calls.lock().unwrap(),
        ["token.authorize", "token.reuse"]
    );
    let health = handler.health().await;
    assert!(health
        .detail
        .unwrap()
        .contains("realtime lane in-use 1 limit 1"));
    drop(held);
    assert!(handler
        .health()
        .await
        .detail
        .unwrap()
        .contains("realtime lane in-use 0 limit 1"));
    for (principal, op, params) in [
        ("reserved:astrocyte", "media.stream_transcribe", stream),
        ("owner", "realtime.token", token("voice_front")),
    ] {
        assert_eq!(
            handler
                .dispatch(principal, op, params, None)
                .await
                .unwrap_err()
                .code,
            "unsupported"
        );
        assert_eq!(
            lane.in_use(),
            0,
            "unserved runtime must not keep its reservation"
        );
    }
}

#[tokio::test]
async fn voice_front_refusal_preserves_identity_reuse_members_order_and_call_id() {
    let (handler, lane, recording) = fixture(1);
    let held = lane.acquire().unwrap();
    for (principal, agent, call, expected, checks) in [
        (
            "stranger",
            "invented-agent",
            "recorded",
            "unknown_agent",
            vec!["token.authorize"],
        ),
        (
            "owner",
            "unknown",
            "invented-call",
            "unknown_agent",
            vec!["token.authorize"],
        ),
        (
            "owner",
            "invented-agent",
            "recorded",
            "call_id_reuse",
            vec!["token.authorize", "token.reuse"],
        ),
        (
            "reader",
            "directory-down",
            "recorded",
            "service_unavailable",
            vec!["token.authorize"],
        ),
        (
            "owner",
            "invented-agent",
            "invented-call",
            "realtime_lane_full",
            vec!["token.authorize", "token.reuse"],
        ),
        (
            "reader",
            "invented-agent",
            "invented-call",
            "realtime_lane_full",
            vec!["token.authorize", "token.reuse"],
        ),
    ] {
        recording.calls.lock().unwrap().clear();
        let mut params = token("voice_front");
        params["agent_id"] = json!(agent);
        params["call_id"] = json!(call);
        let refusal = handler
            .dispatch(principal, "realtime.token", params, None)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, expected);
        assert_eq!(
            *recording.calls.lock().unwrap(),
            checks,
            "no routing, writes or context reads"
        );
        assert_eq!(lane.in_use(), 1);
    }
    drop(held);
    assert_eq!(
        handler
            .dispatch("owner", "realtime.token", token("voice_front"), None)
            .await
            .unwrap_err()
            .code,
        "unsupported"
    );
    assert_eq!(lane.in_use(), 0);
}

/// The purpose is one of the members, so it is refused after a used call id, and
/// a full lane is never reached.
#[tokio::test]
async fn unknown_purposes_are_refused_with_the_members() {
    let (handler, lane, recording) = fixture(1);
    let _full = lane.acquire().unwrap();
    for purpose in ["dictation", "future_purpose"] {
        for (principal, call, expected, checks) in [
            (
                "stranger",
                "recorded",
                "unknown_agent",
                vec!["token.authorize"],
            ),
            (
                "owner",
                "recorded",
                "call_id_reuse",
                vec!["token.authorize", "token.reuse"],
            ),
            (
                "owner",
                "invented-call",
                "unsupported",
                vec!["token.authorize", "token.reuse"],
            ),
        ] {
            recording.calls.lock().unwrap().clear();
            let mut params = token(purpose);
            params["call_id"] = json!(call);
            let refusal = handler
                .dispatch(principal, "realtime.token", params, None)
                .await
                .unwrap_err();
            assert_eq!(refusal.code, expected);
            assert_eq!(refusal.detail.class, RefusalClass::Permanent);
            if expected == "unsupported" {
                assert_eq!(refusal.detail.members["field"], "purpose");
            }
            assert_eq!(*recording.calls.lock().unwrap(), checks);
        }
    }
}

#[test]
fn served_manifest_pins_eight_operations_and_realtime_limits() {
    use subc_protocol::manifest::{Concurrency, ProviderRole};
    let future = manifest().unwrap();
    let ProviderRole::ManagementSurface {
        operations,
        concurrency,
        ..
    } = &future.provides[0]
    else {
        panic!("no management surface")
    };
    assert_eq!(concurrency, &Concurrency::ModuleManaged);
    let actual: Vec<_> = operations
        .iter()
        .filter(|op| op.name.starts_with("media.stream_") || op.name.starts_with("realtime."))
        .map(|op| {
            (
                op.name.as_str(),
                serde_json::to_value(&op.kind).unwrap(),
                future
                    .operation_delivery
                    .get(&op.name)
                    .map(|d| d.wire_name()),
                future
                    .operation_payload
                    .get(&op.name)
                    .map(|p| p.max_bytes()),
            )
        })
        .collect();
    assert_eq!(
        actual,
        vec![
            ("media.stream_transcribe", json!("mutate"), None, None),
            ("media.stream_audio", json!("mutate"), None, None),
            ("realtime.call_started", json!("mutate"), None, None),
            (
                "realtime.call_ended",
                json!("mutate"),
                None,
                Some(1_048_576)
            ),
            ("realtime.tool_call", json!("mutate"), None, None),
            ("realtime.call_report", json!("mutate"), None, Some(262_144)),
            ("realtime.token", json!("query"), None, None),
            ("realtime.watch", json!("query"), Some("watch"), None),
        ]
    );
    assert_eq!(cortexkit_role_media::MESSAGE_MAX, 3_145_728);
    assert_eq!(cortexkit_role_media::CHUNK_MAX, 2_097_152);
    assert_eq!(future.operation_delivery.len(), 1);
    assert_eq!(
        json!(future.role_declarations["routing/v1"]),
        super::expected_consumer_slot()
    );
    let declared = cortexkit_role_routing::parse_consumer_declarations_serving(
        &json!(future.role_declarations["routing/v1"]),
        &["consumer_declarations"],
    )
    .unwrap();
    assert_eq!(declared.consumers.len(), 6);
    let current = manifest().unwrap();
    assert_eq!(
        json!(current.role_declarations["routing/v1"]),
        expected_consumer_slot()
    );
    assert_eq!(current.operation_delivery.len(), 1);
    let facts = crate::describe::describe().unwrap();
    assert_eq!(
        json!(facts.groups),
        json!([
            "jobs",
            "usage_feed",
            "bias_packs",
            "stream_transcribe",
            "realtime",
            "voice-front/v1",
            "word_times",
            "realtime_languages"
        ])
    );
    assert!(facts
        .engines
        .iter()
        .any(|engine| matches!(engine.kind, cortexkit_role_media::describe::Kind::Realtime)));
    assert_eq!(facts.token_max_ttl_ms, Some(60000));
    assert_eq!(facts.call_silence_timeout_s, Some(60));
}
