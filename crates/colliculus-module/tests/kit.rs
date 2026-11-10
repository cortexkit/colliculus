#![cfg(feature = "test-fakes")]

mod harness;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

fn expected_failure(name: &str) -> bool {
    // Jobs, objects, usage and context are implemented; live streams and calls are not.
    name.starts_with("stream_")
        || name.starts_with("realtime_")
        || name.starts_with("call_")
        || matches!(
            name,
            "calls_scoped_by_principal"
                | "ended_call_never_reattaches"
                | "stream_realtime_admission_lifecycle"
                | "stream_realtime_renewal_lapse"
        )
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
