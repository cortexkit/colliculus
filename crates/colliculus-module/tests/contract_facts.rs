use cortexkit_role_media::{
    describe::{Engine, Kind as MediaKind, LatencyClass},
    usage::{check_usage_record, UsageRecord},
};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use cortexkit_role_routing::{
    engine_declarations::parse_engine_declarations,
    placement::Kind,
    select_engine::{
        select_engine, EngineCandidate, EngineRequirements, Privacy, SelectEngineRequest,
    },
};
use serde_json::json;

#[test]
fn usage_checker_accepts_empty_non_job_restart_and_call_records() {
    for subject in ["stream_id", "call_id"] {
        let mut value = json!({
            "record_id": "invented-record",
            "principal": "invented-principal",
            "provider": "invented-provider",
            "model": "invented-model",
            "charge_basis": "vendor",
            "started_at_ms": 1,
            "finished_at_ms": 2,
            "status": "failed",
            "failure": {
                "code": "module_restarted",
                "class": "transient",
                "message": "Module restarted"
            },
            "selectors": {},
            "measurements": []
        });
        value[subject] = json!("invented-work");
        let record: UsageRecord = serde_json::from_value(value.clone()).unwrap();
        assert!(record.job_id.is_none());
        assert!(record.measurements.is_empty());
        check_usage_record(&record).unwrap();

        if subject == "call_id" {
            value["status"] = json!("ended");
            value.as_object_mut().unwrap().remove("failure");
            check_usage_record(&serde_json::from_value(value.clone()).unwrap()).unwrap();
        }

        value["job_id"] = json!("invented-job");
        let invalid: UsageRecord = serde_json::from_value(value).unwrap();
        let error = check_usage_record(&invalid).unwrap_err();
        assert_eq!(error.code, "invalid_usage_record");
        assert_eq!(error.field.as_deref(), Some("work_id"));
    }
}

#[test]
fn realtime_routing_requires_a_distinct_realtime_declaration() {
    assert_eq!(serde_json::to_value(Kind::Realtime).unwrap(), "realtime");
    assert_eq!(
        serde_json::to_value(Kind::StreamTranscribe).unwrap(),
        "stream_transcribe"
    );
    let stream = Engine::new(
        MediaKind::StreamTranscribe,
        "invented-provider".into(),
        "invented-model".into(),
        false,
        vec!["audio/L16;rate=24000;channels=1".into()],
        LatencyClass::Realtime,
    );
    let mut realtime = stream.clone();
    realtime.kind = MediaKind::Realtime;
    let declaration = parse_engine_declarations(&json!({
        "engines": [stream.clone(), realtime.clone()]
    }))
    .unwrap();
    assert_eq!(declaration.engines.len(), 2);

    let stream_candidate = EngineCandidate::<u8, u8>::new("invented-module", stream);
    let request = SelectEngineRequest::new(
        "invented-consumer",
        MediaKind::Realtime,
        EngineRequirements::new(),
        Privacy::RemoteAllowed,
    );
    assert!(select_engine(&request, std::slice::from_ref(&stream_candidate)).is_err());
    let candidates = [
        stream_candidate,
        EngineCandidate::<u8, u8>::new("invented-module", realtime),
    ];
    assert_eq!(
        select_engine(&request, &candidates).unwrap().engine.kind,
        MediaKind::Realtime
    );

    let mut stream_request = request;
    stream_request.kind = MediaKind::StreamTranscribe;
    assert_eq!(
        select_engine(&stream_request, &candidates)
            .unwrap()
            .engine
            .kind,
        MediaKind::StreamTranscribe
    );
}

#[test]
fn token_admission_validity_is_not_a_fixed_seventy_seconds() {
    let routing = RecordingRoutingPeer::new();
    let mut request = json!({
        "admission_id": "invented-admission",
        "conversation_key": "invented-call",
        "provider": "invented-provider",
        "model": "invented-model",
        "decision_id": "invented-decision"
    });
    let answer = routing.call("route.account_for", request.clone()).unwrap();
    assert_eq!(answer["pin"]["admission_valid_until_ms"], 1_000);
    routing.set_admission_ttl_ms(70_000);
    request["admission_id"] = json!("invented-next-admission");
    let answer = routing.call("route.account_for", request).unwrap();
    assert_eq!(answer["pin"]["admission_valid_until_ms"], 70_000);
}
