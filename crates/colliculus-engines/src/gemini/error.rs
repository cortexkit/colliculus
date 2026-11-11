use crate::{
    engine::{EngineReport, EngineRequest},
    openai::common,
};

pub(crate) fn classify_error(
    request: &EngineRequest,
    reply: &common::Reply,
    message: &str,
) -> EngineReport {
    let details = reply.body["error"]["details"].as_array();
    let reason = details
        .and_then(|details| {
            details
                .iter()
                .find(|detail| detail["@type"] == "type.googleapis.com/google.rpc.ErrorInfo")
        })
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
        429 => common::Outcome::RateLimited,
        400..=499 => common::Outcome::Refused,
        _ => common::Outcome::Unavailable,
    };
    let hint = details
        .and_then(|details| {
            details
                .iter()
                .find(|detail| detail["@type"] == "type.googleapis.com/google.rpc.RetryInfo")
        })
        .and_then(|detail| detail["retryDelay"].as_str())
        .and_then(|delay| delay.strip_suffix('s'))
        .and_then(common::seconds_to_ms);
    common::error_report(
        outcome,
        code,
        hint,
        reply.request_id.clone(),
        request.decoded_duration_ms,
        message,
    )
}
