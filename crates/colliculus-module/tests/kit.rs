#![cfg(feature = "test-fakes")]

mod harness;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

// The voice front is deferred; dictation still exercises its production refusal.
const EXPECTED_FAILURES: &[&str] = &[
    "realtime_watch", // The deferred voice front (step 5b) supplies tool notifications.
    "realtime_front_unavailable", // The deferred voice front (step 5b) checks runner readiness.
    "realtime_front_check_order", // The deferred voice front (step 5b) admits ready sessions.
    "call_usage_per_billed_model", // Production voice-front admission is not enabled yet.
    "call_usage_duplicate_model", // Production voice-front admission is not enabled yet.
];

fn expected_failure(name: &str) -> bool {
    EXPECTED_FAILURES.contains(&name)
}

#[test]
fn held_and_running_streams_renew_through_the_production_assembly() {
    let outcome = harness::run_case("stream_realtime_admission_lifecycle");
    assert!(matches!(outcome, Outcome::Passed), "{outcome:?}");
}

#[test]
fn stream_open_grace_and_invalid_frames_use_the_production_assembly() {
    for name in [
        "stream_audio_before_open",
        "stream_audio_open_grace",
        "stream_audio_ended_no_grace",
        "stream_audio_invalid_data",
    ] {
        assert!(STREAM_REALTIME_CASES.contains(&name));
        assert!(!expected_failure(name));
        let outcome = harness::run_case(name);
        assert!(matches!(outcome, Outcome::Passed), "{name}: {outcome:?}");
    }
}

#[test]
fn expected_failures_match_the_contract_facts() {
    let recorded: BTreeSet<_> = include_str!("../src/realtime/CONTRACT.md")
        .split("## 1. ")
        .nth(1)
        .unwrap()
        .split("## 2. ")
        .next()
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("- `")?.strip_suffix('`'))
        .collect();
    let expected: BTreeSet<_> = EXPECTED_FAILURES.iter().copied().collect();
    assert_eq!(
        EXPECTED_FAILURES,
        [
            "realtime_watch",
            "realtime_front_unavailable",
            "realtime_front_check_order",
            "call_usage_per_billed_model",
            "call_usage_duplicate_model"
        ]
    );
    assert_eq!(expected.len(), 5);
    assert_eq!(recorded, expected);
    for name in EXPECTED_FAILURES {
        assert!(CASES.contains(name) || STREAM_REALTIME_CASES.contains(name));
    }
    for unlisted in [
        "stream_future_case",
        "realtime_future_case",
        "call_future_case",
    ] {
        assert!(!expected_failure(unlisted));
    }
}

#[test]
fn every_kit_case_matches_implemented_support() {
    // The kit currently includes its stream/realtime list in CASES. Keep the
    // union explicit so neither exported list can silently lose coverage.
    let cases: BTreeSet<_> = CASES.iter().chain(STREAM_REALTIME_CASES).copied().collect();
    let mut unexpected = Vec::new();
    let mut passed = 0;
    let mut expected_failures = 0;
    for name in &cases {
        // Each invocation owns a new runtime and isolated store, and shuts down
        // its real service assembly after the engine attempts have settled.
        let outcome = harness::run_case(name);
        match (expected_failure(name), outcome) {
            (false, Outcome::Passed) => passed += 1,
            (true, Outcome::Failed(reason)) => {
                let expected_reason = match *name {
                    "realtime_watch" => "watch did not push tool_call".to_owned(),
                    "call_usage_per_billed_model" | "call_usage_duplicate_model" => format!(
                        "realtime.token: wire refusal; {:?}",
                        Some(
                            serde_json::json!({"code":"front_unavailable","message":"front unavailable","detail":{"class":"permanent","reason":"front_not_served"}})
                        )
                    ),
                    _ => "front refusal lost its reason".to_owned(),
                };
                if reason == format!("{name}: {expected_reason}") {
                    expected_failures += 1;
                    println!("expected failure: {reason}");
                } else {
                    unexpected.push(reason);
                }
            }
            (true, Outcome::Passed) => unexpected.push(format!(
                "{name}: passed unexpectedly; update the expected-failure list"
            )),
            (_, Outcome::NotApplicable(reason)) => {
                unexpected.push(format!("{name}: must run, not NotApplicable: {reason}"));
            }
            (false, Outcome::Failed(reason)) => unexpected.push(reason),
            (_, outcome) => unexpected.push(format!("{name}: unknown outcome: {outcome:?}")),
        }
    }
    println!(
        "{} kit cases: {passed} passed, {expected_failures} expected failures, {} unexpected outcomes",
        cases.len(),
        unexpected.len()
    );
    assert!(unexpected.is_empty(), "{}", unexpected.join("\n"));
}
