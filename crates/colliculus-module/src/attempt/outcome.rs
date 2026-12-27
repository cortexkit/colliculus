use colliculus_engines::engine::{ClassifiedOutcome, EngineFailure};
use cortexkit_role_media::errors::{truncate_failure_message, Failure, Refusal, RefusalClass};
use cortexkit_role_routing::observe::{AccountObserveRequest, ObserveKind};
use std::collections::BTreeMap;

pub(crate) fn account_failure(
    error: &EngineFailure,
    admission: &str,
    now_ms: u64,
) -> Option<AccountObserveRequest> {
    let EngineFailure::Classified {
        outcome,
        provider_code,
        retry_after_ms,
        ..
    } = error
    else {
        return None;
    };
    let (kind, suffix) = match outcome {
        ClassifiedOutcome::CredentialInvalid | ClassifiedOutcome::Billing => {
            (ObserveKind::CredentialRefused, "credential_refused")
        }
        ClassifiedOutcome::RateLimited => (ObserveKind::TransientBackoff, "backoff"),
        _ => return None,
    };
    let mut observation = AccountObserveRequest::new(format!("{admission}/{suffix}"), kind)
        .with_admission_id(admission)
        .with_observed_at_ms(now_ms);
    observation.provider_code = provider_code
        .as_ref()
        .filter(|code| !code.is_empty() && code.chars().count() <= 128)
        .cloned();
    if observation.kind == ObserveKind::TransientBackoff {
        observation.retry_at_ms = Some(now_ms.saturating_add(retry_after_ms.unwrap_or(20_000)));
    }
    Some(observation)
}

pub(crate) fn supports_account_failure(groups: &[String], kind: &ObserveKind) -> bool {
    groups.iter().any(|group| group == "observe_backoff")
        && (*kind != ObserveKind::CredentialRefused
            || groups
                .iter()
                .any(|group| group == "observe_credential_refused"))
}

/// The longest value that the media contract allows in a failure's detail. A reader
/// may refuse the whole answer or usage record that holds a longer one.
const DETAIL_VALUE_MAX_CHARS: usize = 256;

pub(crate) fn refusal(value: Refusal) -> Failure {
    let mut failure = Failure::new(value.code, value.detail.class, value.message);
    failure.retry_after_ms = value.detail.retry_after_ms;
    let detail: BTreeMap<_, _> = value
        .detail
        .members
        .into_iter()
        // The causes of a module that refused belong into a refusal. A failure has
        // its own, which are worked out when somebody asks for it.
        .filter(|(key, _)| key != "causes")
        .map(|(key, value)| {
            let value = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            (key, value)
        })
        .filter(|(_, value)| value.chars().count() <= DETAIL_VALUE_MAX_CHARS)
        .collect();
    failure.detail = (!detail.is_empty()).then_some(detail);
    failure.message = truncate_failure_message(&failure.message);
    failure
}

const TIMED_OUT: &str = "timed_out";

/// The provider had the job for longer than it may take. Who asks for the job later
/// can't tell that from a provider that can't be reached, so the reason says it.
pub(super) fn timed_out() -> EngineFailure {
    EngineFailure::Passthrough(
        Failure::new(
            "vendor_unavailable".into(),
            RefusalClass::Transient,
            "The provider took too long.".into(),
        )
        .with_retry_after_ms(5_000)
        .with_detail([("reason".into(), TIMED_OUT.into())].into()),
    )
}

/// Whether this is the failure of a job that `timed_out`.
pub(crate) fn is_timed_out(reason: Option<&str>) -> bool {
    reason == Some(TIMED_OUT)
}

/// What the job itself ends with. It names whose fault it was that the provider wasn't
/// reached, because a person has to do something about a proxy or a wrong clock.
pub(super) fn job_failure(error: &EngineFailure) -> Failure {
    let mut failure = failure(error);
    if let Some(fault) = error.fault() {
        failure
            .detail
            .get_or_insert_default()
            .insert("reason".into(), fault.into());
    }
    failure
}

pub(crate) fn failure(error: &EngineFailure) -> Failure {
    match error {
        EngineFailure::Passthrough(failure) => failure.clone(),
        // `add_fault` gives the reason to the log, `job_failure` to the job.
        EngineFailure::NoConnection(_) => failure(&EngineFailure::Classified {
            outcome: ClassifiedOutcome::Unavailable,
            message: String::new(),
            provider_code: None,
            retry_after_ms: None,
        }),
        EngineFailure::Classified {
            outcome,
            provider_code,
            retry_after_ms,
            ..
        } => {
            use ClassifiedOutcome::*;
            let (code, message, class, retry) = match outcome {
                CredentialInvalid => (
                    "credential_invalid",
                    "The provider rejected the credential.",
                    RefusalClass::Permanent,
                    None,
                ),
                Billing => (
                    "vendor_billing",
                    "The provider rejected the request for billing reasons.",
                    RefusalClass::Permanent,
                    None,
                ),
                RateLimited => (
                    "vendor_rate_limited",
                    "The provider rate limit was reached.",
                    RefusalClass::Transient,
                    Some(retry_after_ms.unwrap_or(20_000)),
                ),
                Refused => (
                    "vendor_refused",
                    "The provider refused the request.",
                    RefusalClass::Permanent,
                    None,
                ),
                Unavailable => (
                    "vendor_unavailable",
                    "The provider is unavailable.",
                    RefusalClass::Transient,
                    Some(5_000),
                ),
                MalformedReply => (
                    "vendor_malformed_reply",
                    "The provider returned an invalid result.",
                    RefusalClass::Permanent,
                    None,
                ),
                EmptyResult => (
                    "engine_empty_result",
                    "The engine returned an empty result.",
                    RefusalClass::Transient,
                    None,
                ),
            };
            let mut failure = Failure::new(code.into(), class, message.into());
            failure.retry_after_ms = retry;
            // The vendor's bounded error code (for example Gemini's ErrorInfo reason
            // or status) is the only trace of why a vendor refused; the message is
            // never kept because vendors can echo submitted data in it.
            if let Some(code) = provider_code
                .as_ref()
                .filter(|code| !code.is_empty() && code.chars().count() <= 128)
            {
                failure.detail = Some([("provider_code".to_owned(), code.clone())].into());
            }
            failure
        }
    }
}

/// Adds to a refusal that is only logged whose fault it was that the provider wasn't
/// reached, if it's known.
pub(crate) fn add_fault(logged: &mut Refusal, error: &EngineFailure) {
    if let Some(fault) = error.fault() {
        logged.detail.members.insert("reason".into(), fault.into());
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
