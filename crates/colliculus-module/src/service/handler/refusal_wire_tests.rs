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
            budget::refusal(&CheckRefusal::CardUnanswered, 0),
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
            detail,
        } = outcome(&log, Err(refusal))
        else {
            panic!("a management refusal must produce an error frame");
        };
        assert_eq!(
            json!({"code":code,"message":message,"detail":detail}).to_string(),
            expected
        );
    }
}
