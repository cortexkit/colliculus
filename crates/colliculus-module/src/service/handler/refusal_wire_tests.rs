use super::*;

#[test]
fn management_refusal_bodies_keep_their_existing_members() {
    use colliculus_core::budget::{self, CheckRefusal};
    use cortexkit_role_media::errors;

    let lane = crate::realtime::Lane::new(1.try_into().unwrap());
    let _occupied = lane.acquire().unwrap();
    let cases = [
        (
            invalid("params"),
            r#"{"code":"invalid_params","detail":{"class":"permanent","field":"params"},"message":"invalid request parameter"}"#,
        ),
        (
            errors::purpose_unsupported(),
            r#"{"code":"unsupported","detail":{"class":"permanent","field":"purpose"},"message":"The requested purpose is not supported"}"#,
        ),
        (
            errors::privacy_local_only(),
            r#"{"code":"privacy_local_only","detail":{"class":"permanent"},"message":"Your privacy settings keep this on your devices, so it was not sent to an online service"}"#,
        ),
        (
            errors::offer_sdp_invalid(),
            r#"{"code":"invalid_params","detail":{"class":"permanent","field":"offer_sdp"},"message":"The WebRTC offer is missing or malformed"}"#,
        ),
        (
            lane.acquire().err().unwrap(),
            r#"{"code":"realtime_lane_full","detail":{"class":"transient","retry_after_ms":5000},"message":"Realtime lane is full"}"#,
        ),
        (
            crate::realtime::permanent("unknown_call"),
            r#"{"code":"unknown_call","detail":{"class":"permanent"},"message":"unknown call"}"#,
        ),
        (
            crate::realtime::admission_lapsed(),
            r#"{"code":"admission_lapsed","detail":{"class":"transient"},"message":"admission lapsed"}"#,
        ),
        (
            budget::refusal(&CheckRefusal::CardUnanswered(None), 0),
            r#"{"code":"spend_check_unavailable","detail":{"class":"transient","retry_after_ms":5000},"message":"This waits for your approval, and Spending Tracker isn't answering right now. Try again in a moment."}"#,
        ),
        (
            super::super::sets::call_model_refusal("call_model_update_unsupported"),
            r#"{"code":"engine_unavailable","detail":{"class":"permanent","reason":"call_model_update_unsupported"},"message":"This version of CortexKit can't use the chosen call model. Update CortexKit, or choose the default call model."}"#,
        ),
        (
            colliculus_core::objects::not_implemented("upload"),
            r#"{"code":"not_implemented","detail":{"class":"permanent"},"message":"upload is not implemented"}"#,
        ),
        (
            internal_error("answer encoding"),
            r#"{"code":"service_unavailable","detail":{"class":"transient","retry_after_ms":5000},"message":"answer encoding"}"#,
        ),
    ];
    let log = crate::logging::RequestLog::new("unknown", "direct", &Value::Null);
    for (refusal, expected) in cases {
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            mut detail,
        } = outcome(&log, Err(refusal))
        else {
            panic!("a management refusal must produce an error frame");
        };
        assert!(detail.as_object_mut().unwrap().remove("causes").is_some());
        assert_eq!(
            json!({"code":code,"message":message,"detail":detail}).to_string(),
            expected
        );
    }
}

#[test]
fn causes_in_management_refusals_use_the_work_the_app_requested() {
    let app = crate::logging::RequestLog::new(
        "media.submit",
        "direct",
        &json!({"kind":"transcribe","model":"invented-model"}),
    );
    let HandlerOutcome::ErrorWithDetail { detail, .. } = outcome(
        &app,
        Err(cortexkit_role_media::errors::privacy_local_only()),
    ) else {
        panic!("a management refusal must produce an error frame");
    };
    assert_eq!(
        detail["causes"],
        json!([{
            "code":"stays_on_devices", "group":"settings", "started":"no",
            "values":{"kind":"voice_message"}
        }])
    );

    let app = crate::logging::RequestLog::new("realtime.token", "direct", &Value::Null);
    let refusal = cortexkit_role_media::errors::protocol_unsupported(
        &cortexkit_role_media::realtime::CallProtocol::new("gemini_live"),
        "invented-model",
    );
    let HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = outcome(&app, Err(refusal))
    else {
        panic!("a management refusal must produce an error frame");
    };
    assert_eq!(code, "protocol_unsupported");
    assert_eq!(
        message,
        "The requested model's call protocol was not offered"
    );
    assert_eq!(
        detail,
        json!({
            "class":"permanent", "protocol":"gemini_live", "model":"invented-model",
            "causes":[{"code":"call_model_needs_app_update", "group":"update", "started":"no"}]
        })
    );

    let app = crate::logging::RequestLog::new(
        "realtime.token",
        "direct",
        &json!({"agent_id":"invented-agent","model":"not-a-declared-model"}),
    );
    let HandlerOutcome::ErrorWithDetail { detail, .. } =
        outcome(&app, Err(crate::realtime::permanent("unknown_agent")))
    else {
        panic!("a management refusal must produce an error frame");
    };
    assert_eq!(
        detail["causes"][0]["values"],
        json!({"fonso":{"id":"invented-agent"}})
    );
}
