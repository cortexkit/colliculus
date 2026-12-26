#![cfg(feature = "test-fakes")]

mod harness;
mod harness_checks;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

/// `src/realtime/CONTRACT.md` says why each case listed here fails.
const EXPECTED_FAILURES: &[&str] = &[];

fn expected_failure(name: &str) -> bool {
    EXPECTED_FAILURES.contains(&name)
}

#[test]
fn usage_feed_identity_answer() {
    let outcome = harness::run_case("usage_feed_identity_answer");
    assert!(matches!(outcome, Outcome::Passed), "{outcome:?}");
}

#[test]
fn held_and_running_streams_renew_through_the_production_assembly() {
    let outcome = harness::run_case_on_gpt_live("stream_realtime_admission_lifecycle");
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
        .filter_map(|line| Some(line.strip_prefix("- `")?.split_once("`: ")?.0))
        .collect();
    let expected: BTreeSet<_> = EXPECTED_FAILURES.iter().copied().collect();
    assert_eq!(expected.len(), EXPECTED_FAILURES.len());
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
    check_support(&cases, harness::run_case);
}

/// The kit's stream and realtime list holds every case that makes a call.
#[test]
fn every_live_call_case_has_the_same_outcome_on_duplex() {
    let cases: BTreeSet<_> = STREAM_REALTIME_CASES.iter().copied().collect();
    assert!(cases.contains("gemini_live_tool_name_prefix"));
    assert!(cases.contains("live_call_token_repeat_other_call"));
    check_support(&cases, harness::run_case_on_duplex);
}

fn check_support(cases: &BTreeSet<&str>, run: fn(&str) -> Outcome) {
    let mut unexpected = Vec::new();
    let mut passed = 0;
    let mut expected_failed = 0;
    for name in cases {
        // Each invocation owns a new runtime and isolated store, and shuts down
        // its real service assembly after the engine attempts have settled.
        match run(name) {
            Outcome::Passed if expected_failure(name) => unexpected.push(format!(
                "{name}: passed unexpectedly; remove the expected failure"
            )),
            Outcome::Passed => passed += 1,
            Outcome::NotApplicable(reason) => {
                unexpected.push(format!("{name}: must run, not NotApplicable: {reason}"));
            }
            Outcome::Failed(reason) if expected_failure(name) => {
                println!("expected failure: {reason}");
                expected_failed += 1;
            }
            Outcome::Failed(reason) => unexpected.push(reason),
            outcome => unexpected.push(format!("{name}: unknown outcome: {outcome:?}")),
        }
    }
    println!(
        "{} kit cases: {passed} passed, {expected_failed} expected failures, {} unexpected outcomes",
        cases.len(),
        unexpected.len()
    );
    assert!(unexpected.is_empty(), "{}", unexpected.join("\n"));
}
