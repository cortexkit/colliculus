use crate::{
    engine::{ClassifiedOutcome, EngineFailure},
    gemini,
    openai::common,
};
use reqwest::{header::HeaderMap, StatusCode};
use serde_json::json;

#[tokio::test]
async fn stub_refuses_until_the_protocol_is_implemented() {
    use crate::engine::Engine;
    let request = crate::openai::tests::request("http://127.0.0.1", "gemini-3.8-flash", &[]);
    assert_eq!(
        super::GeminiInteractions::new()
            .run(request)
            .await
            .unwrap_err()
            .code,
        "not_implemented"
    );
}

#[test]
fn interactions_can_reuse_google_error_classification_with_a_video_message() {
    let request = crate::openai::tests::request("http://127.0.0.1", "gemini-3.8-flash", &[]);
    let reply = common::Reply {
        status: StatusCode::TOO_MANY_REQUESTS,
        headers: HeaderMap::new(),
        body: json!({"error":{"status":"RESOURCE_EXHAUSTED", "message":"not forwarded", "details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":"BILLING_DISABLED"},
            {"@type":"type.googleapis.com/google.rpc.RetryInfo", "retryDelay":"1.5s"}
        ]}}),
        request_id: Some("request-2".into()),
    };
    let report = gemini::classify_error(
        &request,
        &reply,
        "video provider did not return usable video",
    );
    let EngineFailure::Classified {
        outcome,
        message,
        provider_code,
        retry_after_ms,
    } = report.outcome.unwrap_err()
    else {
        panic!("expected classified failure")
    };
    assert_eq!(outcome, ClassifiedOutcome::RateLimited);
    assert_eq!(message, "video provider did not return usable video");
    assert_eq!(provider_code.as_deref(), Some("BILLING_DISABLED"));
    assert_eq!(retry_after_ms, Some(1500));
    assert_eq!(report.vendor_request_id.as_deref(), Some("request-2"));
}
