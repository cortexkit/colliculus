use crate::engine::{common, http, EngineFailure, EngineReport, EngineRequest};
use serde_json::Value;

pub(crate) fn classify_error(
    request: &EngineRequest,
    reply: &http::Reply,
    message: &str,
) -> EngineReport {
    EngineReport::new(
        Err(error_failure(request, reply, message)),
        None,
        reply.request_id.clone(),
        request.decoded_duration_ms,
    )
}

pub(crate) fn error_failure(
    request: &EngineRequest,
    reply: &http::Reply,
    message: &str,
) -> EngineFailure {
    let reason = detail(&reply.body, "type.googleapis.com/google.rpc.ErrorInfo")
        .and_then(|detail| detail.get("reason"));
    let code = match reason {
        Some(reason) => common::provider_code(Some(reason)),
        None => common::provider_code(reply.body.pointer("/error/status")),
    };
    let status = reply.status.as_u16();
    let outcome = match status {
        _ if request.invalid_key_matches(
            status,
            &reply.body,
            status == 400 && code.as_deref() == Some("API_KEY_INVALID"),
        ) =>
        {
            common::Outcome::CredentialInvalid
        }
        // The prepaid credit is used up:
        // https://ai.google.dev/gemini-api/docs/api-errors
        402 => common::Outcome::Billing,
        429 => common::Outcome::RateLimited,
        400..=499 => common::Outcome::Refused,
        _ => common::Outcome::Unavailable,
    };
    common::failure(outcome, code, retry_delay_ms(&reply.body), message)
}

/// How long Google asks to wait before the next request, from the body of its error.
pub(crate) fn retry_delay_ms(body: &Value) -> Option<u64> {
    detail(body, "type.googleapis.com/google.rpc.RetryInfo")
        .and_then(|detail| detail["retryDelay"].as_str())
        .and_then(|delay| delay.strip_suffix('s'))
        .and_then(common::seconds_to_ms)
}

fn detail<'a>(body: &'a Value, kind: &str) -> Option<&'a Value> {
    body["error"]["details"]
        .as_array()?
        .iter()
        .find(|detail| detail["@type"] == kind)
}
