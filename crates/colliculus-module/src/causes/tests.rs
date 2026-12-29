use super::*;

#[test]
fn health_causes_keep_the_highest_priority_entries_when_the_list_is_full() {
    let engines: Vec<_> = (0..8)
        .map(|index| ("fixture-provider".into(), format!("model-{index}")))
        .collect();
    let causes = for_health(
        true,
        true,
        Some("call_model_update_unsupported"),
        true,
        &engines,
    )
    .unwrap();
    let codes: Vec<_> = causes
        .as_slice()
        .iter()
        .map(|cause| cause.code.as_str())
        .collect();
    assert_eq!(
        codes,
        [
            "starting",
            "bus_unreachable",
            "call_model_needs_update",
            "keys_unreadable",
            "engine_switched_off",
            "engine_switched_off",
            "engine_switched_off",
            "engine_switched_off",
        ]
    );
    for (cause, (_, model)) in causes.as_slice()[4..].iter().zip(&engines) {
        assert_eq!(cause.values["model"], Value::thing(model));
    }
    for cause in causes.as_slice() {
        LIST.allows(cause).unwrap();
    }
    assert!(for_health(false, false, Some("another_reason"), false, []).is_none());
}
use cortexkit_role_media::errors::{RefusalClass, RefusalDetail};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

mod source_codes;

fn refusal(code: &str, members: Json) -> Refusal {
    let detail = serde_json::from_value(members).unwrap();
    Refusal::new(code.into(), "legacy message".into(), detail)
}

fn failure(code: &str, members: &[(&str, &str)]) -> Failure {
    Failure::new(
        code.into(),
        RefusalClass::Permanent,
        "legacy message".into(),
    )
    .with_detail(
        members
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect(),
    )
}

fn assert_published(cause: &Cause) {
    let store = &cortexkit_store::causes::LIST;
    match cause.module.as_deref() {
        Some(owner) if owner == store.owner => store.to_list().allows(cause).unwrap(),
        None => LIST.allows(cause).unwrap(),
        Some(owner) if owner == LIST.owner => LIST.allows(cause).unwrap(),
        Some(owner) => panic!("no published list for {owner}"),
    }
}

#[test]
fn causes_for_sqlite_refusals_and_failures_match_the_store_library() {
    use rusqlite::{ffi, Error};

    for (sqlite_code, reason) in [
        (ffi::SQLITE_FULL, "disk_full"),
        (ffi::SQLITE_CORRUPT, "database_damaged"),
        (ffi::SQLITE_BUSY, "database_in_use"),
        (ffi::SQLITE_CANTOPEN, "database_unavailable"),
    ] {
        let error = Error::SqliteFailure(ffi::Error::new(sqlite_code), None);
        let expected = cortexkit_store::sqlite_error_cause(&error, "colliculus");
        for code in [
            "storage_unavailable",
            "job_store_unavailable",
            "object_store_unavailable",
            "internal_error",
        ] {
            let original = refusal(code, json!({"class":"permanent","extra":"kept"}));
            let refusal = colliculus_core::store::sqlite_refusal(original.clone(), &error);
            assert_eq!(refusal.code, original.code);
            assert_eq!(refusal.message, original.message);
            assert_eq!(refusal.detail.class, original.detail.class);
            assert_eq!(refusal.detail.members["extra"], "kept");
            assert_eq!(refusal.detail.members["reason"], reason);

            let causes = for_refusal(&refusal, Context::default()).unwrap();
            assert_eq!(causes.as_slice(), std::slice::from_ref(&expected));
            assert_published(causes.first());

            let failure = crate::attempt::outcome::refusal(refusal);
            let causes = for_failure(
                &failure,
                Context {
                    work: Some(Work::Call),
                    progress: Progress::Running,
                    ..Context::default()
                },
            )
            .unwrap();
            let mut expected = expected.clone();
            expected.started = Some(Started::from(Started::YES));
            assert_eq!(causes.as_slice(), &[expected]);
            assert_published(causes.first());
        }
    }
}

#[test]
fn causes_for_our_own_sqlite_errors_stay_internal_faults() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    let wrong_type = db
        .query_row("SELECT x'00'", [], |row| row.get::<_, String>(0))
        .unwrap_err();
    assert!(matches!(wrong_type, rusqlite::Error::InvalidColumnType(..)));
    db.execute_batch("CREATE TABLE one (id INTEGER PRIMARY KEY); INSERT INTO one VALUES (1);")
        .unwrap();
    let twice = db.execute("INSERT INTO one VALUES (1)", []).unwrap_err();
    assert_eq!(
        twice.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    for error in [wrong_type, twice, rusqlite::Error::QueryReturnedNoRows] {
        let refusal = colliculus_core::store::sqlite_refusal(
            refusal("job_store_unavailable", json!({"class":"transient"})),
            &error,
        );
        assert!(!refusal.detail.members.contains_key("reason"));
        let causes = for_refusal(&refusal, Context::default()).unwrap();
        assert_eq!(causes.len(), 1);
        assert_eq!(causes.first().code, "internal_fault");
        assert_published(causes.first());
    }
}

fn context(populated: bool) -> Context<'static> {
    Context {
        provider: populated.then_some("invented-provider"),
        model: populated.then_some("invented-model"),
        fonso: populated.then_some("invented-agent"),
        ..Context::default()
    }
}

#[test]
fn causes_mapping_produces_the_published_entries_with_and_without_values() {
    let plain = [
        ("credential_invalid", "key_refused"),
        ("credential_scope_mismatch", "key_not_for_this"),
        ("credential_unavailable", "keys_unreadable"),
        ("vendor_billing", "provider_credit_used_up"),
        ("vendor_rate_limited", "provider_limit_reached"),
        ("vendor_refused", "provider_refused"),
        ("vendor_aborted", "provider_answer_unusable"),
        ("vendor_cancelled", "provider_answer_unusable"),
        ("vendor_result_gone", "provider_answer_unusable"),
        ("vendor_malformed_reply", "provider_answer_unusable"),
        ("invalid_output", "provider_answer_unusable"),
        ("engine_empty_result", "provider_answer_unusable"),
        ("vendor_unavailable", "provider_unavailable"),
        ("spend_limit_reached", "spending_refused"),
        ("spend_check_unavailable", "spending_not_checked"),
        ("spending_unsettled", "spending_unsettled"),
        ("budget_unexpected_media_verdict", "spending_not_checked"),
        ("realtime_lane_full", "calls_full"),
        ("queue_full", "too_many_waiting"),
        ("privacy_local_only", "stays_on_devices"),
        ("catalog_withdrawn", "model_list_withdrawn"),
        ("catalog_unchecked", "model_list_unchecked"),
        ("routing_unavailable", "routing_unavailable"),
        ("routing_refused", "no_model_available"),
        ("admission_lapsed", "account_not_confirmed"),
        ("deadline_exceeded", "out_of_time"),
        ("module_restarted", "restarted"),
        ("lane_paused", "restarted"),
        ("context_unavailable", "part_unavailable"),
        ("agent_directory_unavailable", "part_unavailable"),
        ("not_ready", "starting"),
        ("engine_unavailable", "no_model_available"),
        ("protocol_unsupported", "call_model_needs_app_update"),
        ("unknown_agent", "fonso_has_no_chat"),
        ("call_closed", "call_over"),
        ("unknown_call", "call_over"),
        ("unknown_job", "result_gone"),
        ("upload_gone", "upload_incomplete"),
        ("unknown_upload", "upload_incomplete"),
        ("unknown_object", "upload_incomplete"),
        ("input_too_large", "too_large_for_model"),
        ("input_too_long", "too_large_for_model"),
        ("language_not_supported", "language_unknown_to_model"),
        ("model_not_installed", "speech_model_missing"),
        ("local_engine_busy", "local_engine_busy"),
        ("local_engine_unavailable", "local_engine_unavailable"),
        ("not_admitted", "not_allowed_here"),
        ("not_allowed", "not_allowed_here"),
        ("stream_not_local", "not_allowed_here"),
        ("invalid_params", "app_request_unusable"),
        ("invalid_request", "app_request_unusable"),
        ("unsupported", "app_request_unusable"),
        ("not_implemented", "app_request_unusable"),
        ("unknown_operation", "app_request_unusable"),
        ("storage_unavailable", "internal_fault"),
        ("job_store_unavailable", "internal_fault"),
        ("object_store_unavailable", "internal_fault"),
        ("internal_error", "internal_fault"),
        ("job_result_unreadable", "internal_fault"),
    ];
    let reasons = [
        (
            "vendor_unavailable",
            "proxy_unreachable",
            "proxy_unreachable",
        ),
        ("vendor_unavailable", "proxy_refused", "proxy_refused"),
        ("vendor_unavailable", "proxy_wants_sign_in", "proxy_sign_in"),
        ("vendor_unavailable", "untrusted", "certificate_untrusted"),
        ("vendor_unavailable", "expired", "certificate_untrusted"),
        ("vendor_unavailable", "wrong_host", "certificate_untrusted"),
        ("vendor_unavailable", "timed_out", "provider_too_slow"),
        ("vendor_unavailable", "part_unavailable", "part_unavailable"),
        (
            "engine_unavailable",
            "call_model_update_unsupported",
            "call_model_needs_update",
        ),
        (
            "engine_unavailable",
            "call_model_update_unconfirmed",
            "call_model_not_ready",
        ),
        (
            "engine_unavailable",
            "unreadable_reply",
            "engine_switched_off",
        ),
        (
            "engine_unavailable",
            "catalog_withdrawn",
            "model_list_withdrawn",
        ),
        (
            "engine_unavailable",
            "catalog_unchecked",
            "model_list_unchecked",
        ),
        (
            "engine_unavailable",
            "credential_unavailable",
            "key_refused",
        ),
        ("unsupported", "credential_unavailable", "key_refused"),
        ("unsupported", "invented-reason", "app_request_unusable"),
        ("engine_unavailable", "decommissioned", "no_model_available"),
        (
            "engine_unavailable",
            "model_not_installed",
            "speech_model_missing",
        ),
        (
            "engine_unavailable",
            "local_engine_busy",
            "local_engine_busy",
        ),
        (
            "engine_unavailable",
            "local_engine_unavailable",
            "local_engine_unavailable",
        ),
        ("front_unavailable", "no_head", "fonso_has_no_chat"),
        (
            "front_unavailable",
            "fork_unsupported",
            "fonso_cannot_take_calls",
        ),
        (
            "front_unavailable",
            "fork_refused",
            "fonso_not_ready_for_call",
        ),
    ];
    let mut seen = BTreeSet::new();
    let check_things = |values: &BTreeMap<String, Value>, expected, populated| {
        let definition = LIST
            .causes
            .iter()
            .find(|entry| entry.code == expected)
            .unwrap();
        for (name, id) in [
            ("provider", "invented-provider"),
            ("model", "invented-model"),
            ("fonso", "invented-agent"),
        ] {
            let allowed = definition.values.iter().any(|spec| spec.name == name);
            assert_eq!(
                values.get(name),
                (allowed && populated).then(|| Value::thing(id)).as_ref(),
                "{expected}.{name}"
            );
        }
    };
    let mut see = |causes: Option<Causes>, expected: &'static str| {
        let causes = causes.unwrap_or_else(|| panic!("expected {expected}"));
        assert_eq!(causes.len(), 1);
        assert_eq!(causes.first().code, expected);
        let cause = causes.first();
        assert_published(cause);
        if cause
            .module
            .as_deref()
            .is_none_or(|owner| owner == LIST.owner)
        {
            seen.insert(expected);
        }
        cause.values.clone()
    };
    for (code, expected) in plain {
        for populated in [false, true] {
            let refusal = refusal(code, json!({"class":"permanent"}));
            let values = see(for_refusal(&refusal, context(populated)), expected);
            assert_eq!(
                values,
                see(
                    for_failure(&failure(code, &[]), context(populated)),
                    expected
                )
            );
            assert!(populated || values.is_empty());
            check_things(&values, expected, populated);
        }
    }
    for (code, reason, expected) in reasons {
        for populated in [false, true] {
            let values = see(
                for_refusal(
                    &refusal(code, json!({"class":"permanent","reason":reason})),
                    context(populated),
                ),
                expected,
            );
            assert_eq!(
                values,
                see(
                    for_failure(&failure(code, &[("reason", reason)]), context(populated)),
                    expected
                )
            );
            assert!(populated || values.is_empty());
            check_things(&values, expected, populated);
        }
    }
    see(
        for_failure(
            &failure("engine_empty_result", &[]),
            Context {
                kind: Some(Kind::Transcribe),
                ..Context::default()
            },
        ),
        "no_words_found",
    );
    see(
        for_refusal(
            &refusal(
                "unsupported",
                json!({"class":"permanent","field":"input.format"}),
            ),
            Context::default(),
        ),
        "file_kind_unusable",
    );
    for populated in [false, true] {
        let call = Context {
            work: Some(Work::Call),
            progress: Progress::Running,
            ..context(populated)
        };
        let values = see(
            for_failure(&failure("vendor_unavailable", &[]), call),
            "call_dropped",
        );
        assert_eq!(
            values.get("provider"),
            populated
                .then(|| Value::thing("invented-provider"))
                .as_ref()
        );
    }
    test_spending(&mut see);
    // The bus cause belongs to health, which does not read refusal or failure codes.
    assert_eq!(
        seen,
        LIST.causes
            .iter()
            .filter(|entry| entry.code != "bus_unreachable")
            .map(|entry| entry.code.as_str())
            .collect()
    );
}

fn test_spending(see: &mut impl FnMut(Option<Causes>, &'static str) -> BTreeMap<String, Value>) {
    use colliculus_core::budget::{self, CheckRefusal};
    use cortexkit_role_budget::{Period, RefuseReason, Scope, SpendLimitReached};

    for (scope, reason, card_open, expected, has_reset) in [
        (Scope::Overall, None, false, "spending_limit_reached", true),
        (
            Scope::SignIn,
            Some(RefuseReason::LimitReached),
            false,
            "key_spending_limit_reached",
            true,
        ),
        (
            Scope::SignIn,
            Some(RefuseReason::LimitReached),
            true,
            "spending_approval_open",
            false,
        ),
        (
            Scope::Overall,
            Some(RefuseReason::TotalsUnsynced),
            false,
            "spending_total_unknown",
            false,
        ),
        (
            Scope::Overall,
            Some(RefuseReason::Other("new_reason".into())),
            false,
            "spending_refused",
            false,
        ),
    ] {
        let reset = 1_800_000_000_000;
        let mut limit = SpendLimit::new(scope, Period::Day, 500, 500, reset);
        limit.reason = reason;
        let mut reached = SpendLimitReached::new(limit);
        reached.card_id = card_open.then(|| "invented-card".into());
        let check = CheckRefusal::Limit(Box::new(reached));
        let refusal = budget::refusal(&check, reset - 1000);
        let mut failure = budget::failure(&check, reset - 1000);
        let values = see(for_refusal(&refusal, Context::default()), expected);
        assert_eq!(
            values,
            see(for_failure(&failure, Context::default()), expected)
        );
        assert_eq!(
            values.get("resets_at"),
            has_reset.then(|| Value::time(reset)).as_ref()
        );
        failure.detail.as_mut().unwrap().remove("resets_at_ms");
        assert!(see(for_failure(&failure, Context::default()), expected).is_empty());
    }
}

#[test]
fn causes_started_distinguishes_unsent_attempted_and_running_work() {
    for (code, reason, work, progress, expected_code, expected_started) in [
        (
            "vendor_unavailable",
            Some("proxy_unreachable"),
            Work::Job,
            Progress::Attempted,
            "proxy_unreachable",
            "no",
        ),
        (
            "vendor_unavailable",
            Some("timed_out"),
            Work::Job,
            Progress::Attempted,
            "provider_too_slow",
            "unknown",
        ),
        (
            "vendor_unavailable",
            None,
            Work::Job,
            Progress::Attempted,
            "provider_unavailable",
            "unknown",
        ),
        (
            "vendor_unavailable",
            None,
            Work::Call,
            Progress::Running,
            "call_dropped",
            "yes",
        ),
        (
            "vendor_unavailable",
            None,
            Work::Dictation,
            Progress::Running,
            "provider_unavailable",
            "yes",
        ),
        (
            "module_restarted",
            Some("not_started"),
            Work::Job,
            Progress::Attempted,
            "restarted",
            "no",
        ),
        (
            "module_restarted",
            None,
            Work::Job,
            Progress::Attempted,
            "restarted",
            "unknown",
        ),
        (
            "module_restarted",
            None,
            Work::Call,
            Progress::Running,
            "restarted",
            "yes",
        ),
        (
            "engine_unavailable",
            None,
            Work::Call,
            Progress::NotSent,
            "no_model_available",
            "no",
        ),
    ] {
        let facts: Vec<_> = reason
            .into_iter()
            .map(|reason| ("reason", reason))
            .collect();
        let context = Context {
            work: Some(work),
            progress,
            ..Context::default()
        };
        let causes = for_failure(&failure(code, &facts), context).unwrap();
        assert_eq!(causes.first().code, expected_code);
        assert_eq!(
            causes.first().started.as_ref().map(Started::as_str),
            Some(expected_started)
        );
    }
}

#[test]
fn causes_privacy_names_only_the_kind_the_person_knows() {
    for (kind, work, expected) in [
        (Kind::Transcribe, Work::Job, Some("voice_message")),
        (Kind::StreamTranscribe, Work::Dictation, Some("dictation")),
        (Kind::Synthesize, Work::Job, Some("speech")),
        (Kind::Image, Work::Job, Some("image")),
        (Kind::Video, Work::Job, Some("video")),
        (Kind::Realtime, Work::Call, None),
    ] {
        let context = Context {
            kind: Some(kind),
            work: Some(work),
            ..Context::default()
        };
        let causes =
            for_refusal(&cortexkit_role_media::errors::privacy_local_only(), context).unwrap();
        LIST.allows(causes.first()).unwrap();
        assert_eq!(
            causes.first().values.get("kind"),
            expected.map(Value::choice).as_ref()
        );
    }
}

#[test]
fn causes_keep_routing_origin_and_omit_unknown_codes_or_invalid_values() {
    let refusal = refusal(
        "routing_refused",
        json!({
            "class":"permanent", "routing_code":"sample_route_refusal", "causes":[
                {"code":"!", "group":"other"},
                {"code":"sample_route_refusal", "group":"input", "values":{"example":"kept"}},
                {"code":"sample_other_refusal", "group":"other", "module":"other-module"}
            ]
        }),
    );
    let causes = for_refusal(&refusal, Context::default()).unwrap();
    LIST.allows(causes.first()).unwrap();
    assert_eq!(causes.len(), 3);
    assert_eq!(causes.first().code, "no_model_available");
    assert_eq!(causes.first().module, None);
    assert_eq!(causes[1].module.as_deref(), Some("striatum"));
    assert_eq!(causes[1].values["example"], Value::name("kept"));
    assert_eq!(causes[2].module.as_deref(), Some("other-module"));

    let detail = RefusalDetail::new(RefusalClass::Permanent);
    let unknown = Refusal::new("upload_future_code".into(), "unknown".into(), detail);
    assert!(for_refusal(&unknown, Context::default()).is_none());
    assert!(for_failure(&failure("future_code", &[]), Context::default()).is_none());
    let context = Context {
        provider: Some("not\nan-id"),
        ..Context::default()
    };
    let causes = for_failure(&failure("vendor_refused", &[]), context).unwrap();
    assert!(causes.first().values.is_empty());
}
