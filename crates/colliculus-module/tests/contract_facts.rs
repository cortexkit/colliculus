use cortexkit_role_media::{
    describe::{Engine, Kind as MediaKind, LatencyClass},
    errors::Refusal,
    realtime::{check_watch_event, WatchEvent},
    streams::{
        StreamAudioAnswer, StreamAudioRequest, StreamEndRequest, STREAM_AUDIO_OP,
        STREAM_AUDIO_WINDOW, STREAM_TRANSCRIBE_OP,
    },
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
fn stream_audio_and_end_are_ordinary_scoped_json_requests() {
    assert_eq!(STREAM_TRANSCRIBE_OP, "media.stream_transcribe");
    assert_eq!(STREAM_AUDIO_OP, "media.stream_audio");
    assert_eq!(STREAM_AUDIO_WINDOW, 8);
    assert_eq!(cortexkit_role_media::CHUNK_MAX, 2_097_152);
    assert_eq!(cortexkit_role_media::MESSAGE_MAX, 3_145_728);

    let audio = json!({"stream_id":"invented-stream","seq":0,"data":"AAE="});
    let request: StreamAudioRequest = serde_json::from_value(audio.clone()).unwrap();
    assert_eq!(serde_json::to_value(request).unwrap(), audio);
    let end = json!({"stream_id":"invented-stream","seq":1,"end":true});
    let request: StreamEndRequest = serde_json::from_value(end.clone()).unwrap();
    assert_eq!(serde_json::to_value(request).unwrap(), end);
    assert_eq!(
        serde_json::to_value(StreamAudioAnswer::new()).unwrap(),
        json!({})
    );
    assert!(serde_json::from_value::<StreamAudioRequest>(end.clone()).is_err());
    assert!(serde_json::from_value::<StreamEndRequest>(audio.clone()).is_err());
    for mut invalid in [audio, end] {
        invalid.as_object_mut().unwrap().remove("stream_id");
        assert!(serde_json::from_value::<StreamAudioRequest>(invalid.clone()).is_err());
        assert!(serde_json::from_value::<StreamEndRequest>(invalid).is_err());
    }
}

#[test]
fn front_unavailable_preserves_the_unserved_reason() {
    let value = json!({
        "code":"front_unavailable", "message":"Voice front is not served",
        "detail":{"class":"permanent","reason":"front_not_served"}
    });
    let refusal: Refusal = serde_json::from_value(value.clone()).unwrap();
    assert!(!refusal.detail.class.is_retryable());
    assert_eq!(refusal.detail.members["reason"], "front_not_served");
    assert_eq!(serde_json::to_value(refusal).unwrap(), value);
}

#[test]
fn watch_preserves_tools_only_on_tool_call_events() {
    for tool in ["ask", "hand_off", "invented-future-tool"] {
        let value = json!({
            "type":"tool_call", "call_id":"invented-call", "at_ms":1, "tool":tool
        });
        let event: WatchEvent = serde_json::from_value(value.clone()).unwrap();
        check_watch_event(&event).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), value);

        let mut invalid = value;
        invalid["type"] = json!("started");
        let error = check_watch_event(&serde_json::from_value(invalid).unwrap()).unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.field.as_deref(), Some("tool"));
    }
}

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
