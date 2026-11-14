#![cfg(feature = "test-fakes")]

mod harness;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

// Keep unsupported cases explicit so a new kit case cannot be silently excused.
const EXPECTED_FAILURES: &[&str] = &[
    "stream_reply_envelope",
    "realtime_watch",
    "stream_input_limits",
    "stream_audio_reorders_window",
    "stream_audio_outside_window",
    "stream_audio_principal_scope",
    "stream_audio_crossing_frame",
    "stream_id_reuse_refused",
    "stream_first_frame_refused",
    "stream_restart",
    "stream_oversize_final_splits",
    "stream_partials_replace_finals_append",
    "stream_empty_result_needs_speech_check",
    "stream_remote_requires_decision",
    "stream_id_bounds",
    "realtime_token_uses_requested_model",
    "realtime_dictation_requires_realtime_engine",
    "realtime_token_requires_decision",
    "realtime_token_refuses_unadmitted_principal",
    "realtime_token_bound_to_call",
    "realtime_token_within_max_ttl",
    "realtime_token_refuses_recorded_call",
    "realtime_front_unavailable",
    "realtime_front_check_order",
    "realtime_front_dictation",
    "call_started_replay_after_expiry",
    "call_started_refuses_swapped_vendor_call",
    "call_started_refuses_other_principal",
    "calls_scoped_by_principal",
    "call_ended_unrecorded",
    "ended_call_never_reattaches",
    "call_end_writes_one_record",
    "call_id_bounds",
    "stream_realtime_admission_lifecycle",
    "stream_realtime_renewal_lapse",
];

fn expected_failure(name: &str) -> bool {
    EXPECTED_FAILURES.contains(&name)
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
    assert_eq!(EXPECTED_FAILURES.len(), 35);
    assert_eq!(expected.len(), 35);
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
                expected_failures += 1;
                println!("expected failure: {reason}");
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
