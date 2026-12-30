use cortexkit_causes::{Cause, CauseList, Causes, Started, Value, MAX_CAUSES, MAX_SAFE_INTEGER};
use cortexkit_role_budget::SpendLimit;
use cortexkit_role_media::{
    describe::Kind,
    errors::{Failure, Refusal},
};
use serde_json::Value as Json;
use std::sync::LazyLock;

pub const JSON: &[u8] = include_bytes!("../causes-colliculus.json");

/// The reason beside `vendor_unavailable` when the provider was never asked, because
/// something in CortexKit didn't answer.
pub(crate) const PART_UNAVAILABLE: &str = "part_unavailable";

static LIST: LazyLock<CauseList> =
    LazyLock::new(|| CauseList::parse(JSON).expect("the embedded causes list must be valid"));

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Work {
    Job,
    Call,
    Dictation,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Progress {
    #[default]
    Unspecified,
    NotSent,
    Attempted,
    Running,
}

#[derive(Default)]
pub(crate) struct Context<'a> {
    pub kind: Option<Kind>,
    pub provider: Option<&'a str>,
    pub model: Option<&'a str>,
    pub fonso: Option<&'a str>,
    pub work: Option<Work>,
    pub progress: Progress,
}

#[derive(Default)]
struct Facts<'a> {
    reason: Option<&'a str>,
    field: Option<&'a str>,
    spending_reason: Option<&'a str>,
    scope: Option<&'a str>,
    resets_at: Option<u64>,
    card_open: bool,
    unsent: bool,
}

pub(crate) fn for_refusal<'a>(refusal: &'a Refusal, mut context: Context<'a>) -> Option<Causes> {
    let members = &refusal.detail.members;
    let text = |name| members.get(name).and_then(Json::as_str);
    let limit: Option<SpendLimit> = if refusal.code == "spend_limit_reached" {
        members.get("limit").and_then(|limit| {
            // Some callers turn a failed setup into a refusal with string members.
            if let Some(text) = limit.as_str() {
                serde_json::from_str(text).ok()
            } else {
                serde_json::from_value(limit.clone()).ok()
            }
        })
    } else {
        None
    };
    let facts = Facts {
        reason: text("reason"),
        field: text("field"),
        spending_reason: limit
            .as_ref()
            .map(|limit| limit.effective_reason().as_str())
            .or_else(|| text("reason")),
        scope: limit
            .as_ref()
            .map(|limit| limit.scope.as_str())
            .or_else(|| text("scope")),
        resets_at: limit
            .as_ref()
            .map(|limit| limit.resets_at_ms)
            .or_else(|| text("resets_at_ms")?.parse().ok()),
        card_open: text("card_id").is_some_and(|id| !id.is_empty()),
        unsent: members.contains_key("unsent"),
    };
    if matches!(refusal.code.as_str(), "engine_unavailable" | "unsupported")
        && facts.reason == Some(crate::vault::CREDENTIAL_UNAVAILABLE_REASON)
    {
        context.provider = context.provider.or_else(|| text("provider"));
    }
    let own = map(&refusal.code, facts, context, true)?;
    let origin_module = match refusal.code.as_str() {
        "routing_refused" => Some("striatum"),
        colliculus_core::budget::CHECK_UNAVAILABLE => {
            Some(colliculus_core::usage::SPENDING_TRACKER)
        }
        _ => None,
    };
    if let Some(module) = origin_module {
        let origin = members
            .get("causes")
            .and_then(|value| Causes::from_detail(&serde_json::json!({"causes": value})));
        if let Some(origin) = origin {
            return Some(origin.passed_on(own, module));
        }
    }
    Some(own.into())
}

// Kept separate from the stored failure so that old and new records read alike.
pub(crate) fn for_failure(failure: &Failure, context: Context<'_>) -> Option<Causes> {
    let text = |name| failure.detail.as_ref()?.get(name).map(String::as_str);
    let facts = Facts {
        reason: text("reason"),
        field: text("field"),
        spending_reason: text("reason"),
        scope: text("scope"),
        resets_at: text("resets_at_ms").and_then(|value| value.parse().ok()),
        card_open: text("card_id").is_some_and(|id| !id.is_empty()),
        unsent: colliculus_core::jobs::is_unsent(failure),
    };
    map(&failure.code, facts, context, false).map(|cause| {
        Causes::from(if cause.module.is_none() {
            cause.with_module(&LIST.owner)
        } else {
            cause
        })
    })
}

pub(crate) fn damaged_store() -> Option<Causes> {
    Some(
        cortexkit_store::StoreError::Damaged(String::new())
            .cause(&LIST.owner)
            .into(),
    )
}

pub(crate) fn for_health<'a>(
    starting: bool,
    bus_unreachable: bool,
    unannounced_call_model: Option<&str>,
    keys_unreadable: bool,
    switched_off: impl IntoIterator<Item = &'a (String, String)>,
) -> Option<Causes> {
    let codes = [
        starting.then_some("starting"),
        bus_unreachable.then_some("bus_unreachable"),
        match unannounced_call_model {
            Some("call_model_update_unsupported") => Some("call_model_needs_update"),
            Some("call_model_update_unconfirmed") => Some("call_model_not_ready"),
            _ => None,
        },
        keys_unreadable.then_some("keys_unreadable"),
    ];
    let entries = codes
        .into_iter()
        .flatten()
        .map(|code| (code, Context::default()))
        .chain(switched_off.into_iter().map(|(provider, model)| {
            (
                "engine_switched_off",
                Context {
                    provider: Some(provider),
                    model: Some(model),
                    ..Context::default()
                },
            )
        }))
        .filter_map(|(code, context)| from_definition(code, &Facts::default(), &context))
        .take(MAX_CAUSES)
        .collect();
    Causes::new(entries).ok()
}

fn map(code: &str, facts: Facts<'_>, context: Context<'_>, refusal: bool) -> Option<Cause> {
    const SWITCHED_OFF: &str = colliculus_core::usage::trials::SWITCHED_OFF_REASON;
    use crate::catalog::{UNCHECKED_REASON, WITHDRAWN_REASON};

    if let Some(mut cause) = store_cause(code, facts.reason) {
        cause.started = started(code, "internal_fault", &facts, &context, refusal);
        return Some(cause);
    }

    let mapped = match (code, facts.reason) {
        ("credential_invalid" | "credential_missing", _)
        | (
            "engine_unavailable" | "unsupported",
            Some(crate::vault::CREDENTIAL_UNAVAILABLE_REASON),
        ) => "key_refused",
        ("engine_unavailable" | "unsupported", Some("credential_scope_mismatch"))
        | ("credential_scope_mismatch", _) => "key_not_for_this",
        ("engine_unavailable" | "unsupported", Some("keys_unread"))
        | ("credential_unavailable", _) => "keys_unreadable",
        ("vendor_billing", _) => "provider_credit_used_up",
        ("vendor_rate_limited", _) => "provider_limit_reached",
        ("vendor_refused", _) => "provider_refused",
        ("vendor_unavailable", Some("proxy_unreachable")) => "proxy_unreachable",
        ("vendor_unavailable", Some("proxy_refused")) => "proxy_refused",
        ("vendor_unavailable", Some("proxy_wants_sign_in")) => "proxy_sign_in",
        ("vendor_unavailable", Some("untrusted" | "expired" | "wrong_host")) => {
            "certificate_untrusted"
        }
        ("vendor_unavailable", Some("timed_out")) => "provider_too_slow",
        ("vendor_unavailable", Some(PART_UNAVAILABLE))
        | ("context_unavailable" | "agent_directory_unavailable", _) => "part_unavailable",
        ("vendor_unavailable", _)
            if context.work == Some(Work::Call) && context.progress == Progress::Running =>
        {
            "call_dropped"
        }
        ("vendor_unavailable", _) => "provider_unavailable",
        ("engine_empty_result", _)
            if context.kind == Some(Kind::Transcribe) || context.work == Some(Work::Dictation) =>
        {
            "no_words_found"
        }
        (
            "vendor_malformed_reply"
            | "vendor_aborted"
            | "vendor_cancelled"
            | "vendor_result_gone"
            | "invalid_output"
            | "engine_empty_result",
            _,
        ) => "provider_answer_unusable",
        ("spend_limit_reached", _) if facts.card_open => "spending_approval_open",
        ("spend_limit_reached", _) => match (facts.spending_reason, facts.scope) {
            (Some("limit_reached"), Some("sign_in")) => "key_spending_limit_reached",
            (Some("limit_reached"), _) => "spending_limit_reached",
            (Some("totals_unsynced"), _) => "spending_total_unknown",
            _ => "spending_refused",
        },
        ("spend_check_unavailable" | "budget_unexpected_media_verdict", _) => {
            "spending_not_checked"
        }
        ("spending_unsettled", _) => "spending_unsettled",
        ("realtime_lane_full", _) => "calls_full",
        ("queue_full", _) => "too_many_waiting",
        ("privacy_local_only", _) => "stays_on_devices",
        ("catalog_withdrawn", _) | ("engine_unavailable", Some(WITHDRAWN_REASON)) => {
            "model_list_withdrawn"
        }
        ("catalog_unchecked", _) | ("engine_unavailable", Some(UNCHECKED_REASON)) => {
            "model_list_unchecked"
        }
        ("routing_unavailable" | "route_unavailable", _) => "routing_unavailable",
        ("routing_refused", _) => "no_model_available",
        ("admission_lapsed", _) => "account_not_confirmed",
        ("deadline_exceeded", _) => "out_of_time",
        // A lane is only paused while the module stops.
        ("module_restarted" | "lane_paused", _) => "restarted",
        ("not_ready", _) => "starting",
        ("engine_unavailable", Some("call_model_update_unsupported")) => "call_model_needs_update",
        ("engine_unavailable", Some("call_model_update_unconfirmed")) => "call_model_not_ready",
        ("engine_unavailable", Some(SWITCHED_OFF)) => "engine_switched_off",
        ("engine_unavailable", Some("model_not_installed")) | ("model_not_installed", _) => {
            "speech_model_missing"
        }
        ("engine_unavailable", Some("local_engine_busy")) | ("local_engine_busy", _) => {
            "local_engine_busy"
        }
        ("engine_unavailable", Some("local_engine_unavailable"))
        | ("local_engine_unavailable", _) => "local_engine_unavailable",
        ("engine_unavailable", _) => "no_model_available",
        ("protocol_unsupported", _) => "call_model_needs_app_update",
        ("front_unavailable", Some("no_head")) | ("unknown_agent", _) => "fonso_has_no_chat",
        ("front_unavailable", Some("fork_unsupported")) => "fonso_cannot_take_calls",
        ("front_unavailable", _) => "fonso_not_ready_for_call",
        ("call_closed" | "unknown_call", _) => "call_over",
        ("unknown_job", _) => "result_gone",
        (
            "upload_gone"
            | "upload_chunk_too_large"
            | "upload_offset_mismatch"
            | "upload_not_committed"
            | "upload_size_mismatch"
            | "upload_sha256_mismatch"
            | "unknown_upload"
            | "unknown_object"
            | "object_mismatch",
            _,
        ) => "upload_incomplete",
        ("input_too_large" | "input_too_long", _) => "too_large_for_model",
        ("language_not_supported", _) => "language_unknown_to_model",
        ("unsupported", _) if facts.field == Some("input.format") => "file_kind_unusable",
        ("not_admitted" | "not_allowed" | "stream_not_local" | "feed_not_admitted", _) => {
            "not_allowed_here"
        }
        (
            "invalid_params"
            | "invalid_request"
            | "unsupported"
            | "not_implemented"
            | "unknown_operation"
            | "token_call_mismatch"
            | "vendor_call_mismatch",
            _,
        ) => "app_request_unusable",
        (
            "internal"
            | "internal_error"
            | "service_unavailable"
            | "job_result_unreadable"
            | "failure_unreadable"
            | "pack_too_large"
            | "storage_unavailable"
            | "job_store_unavailable"
            | "object_store_unavailable",
            _,
        ) => "internal_fault",
        _ => return None,
    };

    let mut cause = from_definition(mapped, &facts, &context)
        .expect("a mapped cause must be in the published list");
    cause.started = started(code, mapped, &facts, &context, refusal);
    Some(cause)
}

fn store_cause(code: &str, reason: Option<&str>) -> Option<Cause> {
    let reason = match (code, reason) {
        (
            "storage_unavailable"
            | "job_store_unavailable"
            | "object_store_unavailable"
            | "internal_error",
            Some(
                reason @ ("disk_full"
                | "database_damaged"
                | "database_in_use"
                | "database_unavailable"),
            ),
        ) => reason,
        _ => return None,
    };
    let list = &cortexkit_store::causes::LIST;
    let definition = list.causes.iter().find(|entry| entry.code == reason)?;
    Some(
        Cause::new(definition.code, definition.group)
            .with_module(list.owner)
            .with_value("module", Value::thing(&LIST.owner)),
    )
}

fn from_definition(code: &str, facts: &Facts<'_>, context: &Context<'_>) -> Option<Cause> {
    let definition = LIST.causes.iter().find(|entry| entry.code == code)?;
    let mut cause = Cause::new(code, definition.group.clone());
    for spec in &definition.values {
        let value = match spec.name.as_str() {
            "provider" => thing(context.provider),
            "model" => thing(context.model),
            "fonso" => thing(context.fonso),
            "resets_at" => facts
                .resets_at
                .filter(|ms| *ms <= MAX_SAFE_INTEGER)
                .map(Value::time),
            "kind" => privacy_kind(context).map(Value::choice),
            _ => None,
        };
        if let Some(value) = value {
            cause = cause.with_value(&spec.name, value);
        }
    }
    Some(cause)
}

fn thing(id: Option<&str>) -> Option<Value> {
    let id = id?;
    (!id.is_empty() && id.chars().count() <= 400 && !id.chars().any(char::is_control))
        .then(|| Value::thing(id))
}

fn privacy_kind(context: &Context<'_>) -> Option<&'static str> {
    match (context.kind.as_ref(), context.work) {
        (Some(Kind::StreamTranscribe), _) | (_, Some(Work::Dictation)) => Some("dictation"),
        (Some(Kind::Transcribe), Some(Work::Job)) => Some("voice_message"),
        (Some(Kind::Synthesize), _) => Some("speech"),
        (Some(Kind::Image), _) => Some("image"),
        (Some(Kind::Video), _) => Some("video"),
        _ => None,
    }
}

fn started(
    code: &str,
    mapped: &str,
    facts: &Facts<'_>,
    context: &Context<'_>,
    refusal: bool,
) -> Option<Started> {
    if matches!(
        mapped,
        "proxy_unreachable"
            | "proxy_refused"
            | "proxy_sign_in"
            | "certificate_untrusted"
            | "stays_on_devices"
            | "part_unavailable"
    ) || code == "lane_paused"
        || facts.reason == Some("not_started")
        || facts.unsent
        || context.progress == Progress::NotSent
    {
        return Some(Started::from(Started::NO));
    }
    if mapped == "provider_too_slow" {
        return Some(Started::from(Started::UNKNOWN));
    }
    if context.progress == Progress::Running
        && matches!(context.work, Some(Work::Call | Work::Dictation))
    {
        return Some(Started::from(Started::YES));
    }
    if refusal
        && matches!(
            code,
            "spend_limit_reached"
                | "spend_check_unavailable"
                | "spending_unsettled"
                | "budget_unexpected_media_verdict"
                | "realtime_lane_full"
                | "queue_full"
                | "protocol_unsupported"
                | "engine_unavailable"
                | "front_unavailable"
                | "unknown_agent"
        )
    {
        return Some(Started::from(Started::NO));
    }
    let progress = match (context.progress, code) {
        (
            Progress::Unspecified,
            "vendor_unavailable"
            | "vendor_refused"
            | "vendor_billing"
            | "vendor_rate_limited"
            | "vendor_malformed_reply"
            | "vendor_aborted"
            | "vendor_cancelled"
            | "vendor_result_gone"
            | "engine_empty_result"
            | "invalid_output",
        ) => Progress::Attempted,
        (progress, _) => progress,
    };
    if progress != Progress::Unspecified || mapped == "restarted" {
        return Some(Started::from(Started::UNKNOWN));
    }
    None
}

#[cfg(test)]
mod list_tests {
    use super::*;

    #[test]
    fn causes_list_is_canonical() {
        LIST.check().unwrap();
        assert_eq!(LIST.to_json().as_bytes(), JSON);
    }
}

#[cfg(test)]
mod tests;
