use colliculus_engines::engine::{ClassifiedOutcome, EngineFailure};
use cortexkit_role_media::errors::{truncate_failure_message, Failure, Refusal, RefusalClass};

pub(crate) fn refusal(value: Refusal) -> Failure {
    let mut failure = Failure::new(value.code, value.detail.class, value.message);
    failure.retry_after_ms = value.detail.retry_after_ms;
    if !value.detail.members.is_empty() {
        failure.detail = Some(
            value
                .detail
                .members
                .into_iter()
                .map(|(key, value)| {
                    let value = value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string());
                    (key, value)
                })
                .collect(),
        );
    }
    failure.message = truncate_failure_message(&failure.message);
    failure
}

pub(crate) fn failure(error: &EngineFailure) -> Failure {
    match error {
        EngineFailure::Passthrough(failure) => failure.clone(),
        EngineFailure::Classified {
            outcome,
            message,
            provider_code,
            retry_after_ms,
        } => {
            use ClassifiedOutcome::*;
            let (code, class, retry) = match outcome {
                CredentialInvalid => ("credential_invalid", RefusalClass::Permanent, None),
                Billing => ("vendor_billing", RefusalClass::Permanent, None),
                RateLimited => (
                    "vendor_rate_limited",
                    RefusalClass::Transient,
                    Some(retry_after_ms.unwrap_or(20_000)),
                ),
                Refused => ("vendor_refused", RefusalClass::Permanent, None),
                Unavailable => ("vendor_unavailable", RefusalClass::Transient, Some(5_000)),
                MalformedReply => ("vendor_malformed_reply", RefusalClass::Permanent, None),
                EmptyResult => ("engine_empty_result", RefusalClass::Transient, None),
            };
            let mut failure = Failure::new(code.into(), class, truncate_failure_message(message));
            failure.retry_after_ms = retry;
            // The vendor's bounded error code (for example Gemini's ErrorInfo reason
            // or status) is the only trace of why a vendor refused; the message is
            // never kept because vendors can echo submitted data in it.
            if let Some(code) = provider_code {
                failure.detail = Some([("provider_code".to_owned(), code.clone())].into());
            }
            failure
        }
    }
}

pub(super) fn seconds(ms: u64) -> String {
    let mut value = format!("{}.{:03}", ms / 1_000, ms % 1_000);
    while value.ends_with('0') {
        value.pop();
    }
    if value.ends_with('.') {
        value.pop();
    }
    value
}

pub(super) fn check_output(
    output: &cortexkit_role_media::jobs::JobOutput,
) -> Result<(), EngineFailure> {
    use cortexkit_role_media::jobs::*;
    let checked = match output {
        JobOutput::Transcribe(value) => check_transcribe_output(value),
        JobOutput::Synthesize(value) => check_synthesize_output(value),
        JobOutput::Image(value) => check_image_output(value),
        JobOutput::Video(value) => check_video_output(value),
        _ => Ok(()),
    };
    checked.map_err(|error| EngineFailure::Classified {
        outcome: if error.code == "engine_empty_result" {
            ClassifiedOutcome::EmptyResult
        } else {
            ClassifiedOutcome::MalformedReply
        },
        message: "engine returned an invalid or empty output".into(),
        provider_code: None,
        retry_after_ms: None,
    })
}
