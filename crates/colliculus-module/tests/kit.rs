#![cfg(feature = "test-fakes")]

mod harness;
mod harness_checks;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

#[test]
fn every_kit_case_passes() {
    // The kit currently includes its stream/realtime list in CASES. Keep the
    // union explicit so neither exported list can silently lose coverage.
    let cases: BTreeSet<_> = CASES.iter().chain(STREAM_REALTIME_CASES).copied().collect();
    check_all_pass(&cases, harness::run_case);
}

/// The kit's stream and realtime list holds every case that makes a call.
#[test]
fn every_stream_and_realtime_case_passes_on_duplex() {
    let cases: BTreeSet<_> = STREAM_REALTIME_CASES.iter().copied().collect();
    for name in [
        "gemini_live_tool_name_prefix",
        "live_call_token_repeat_other_call",
        "stream_audio_before_open",
        "stream_audio_open_grace",
        "stream_audio_ended_no_grace",
        "stream_audio_invalid_data",
    ] {
        assert!(cases.contains(name), "missing stream/realtime case: {name}");
    }
    check_all_pass(&cases, harness::run_case_on_duplex);
}

fn check_all_pass(cases: &BTreeSet<&str>, run: fn(&str) -> Outcome) {
    let mut failures = Vec::new();
    for name in cases {
        // Each invocation owns a new runtime and isolated store, and shuts down
        // its real service assembly after the engine attempts have settled.
        let outcome = run(name);
        // The case hashes the literal names `alice` and `bob`, which aren't
        // daemon principals. Check the stream admissions ourselves until the kit
        // lets the adapter name its callers. Only the known assertion may fail.
        if *name == "stream_realtime_admission_lifecycle" {
            assert!(
                matches!(&outcome, Outcome::Failed(reason) if reason.contains("stream key is not scoped by principal")),
                "Run {name} without an exception when the kit supports registered callers: {outcome:?}"
            );
            continue;
        }
        match outcome {
            Outcome::Passed => {}
            Outcome::NotApplicable(reason) => {
                failures.push(format!("{name}: must run, not NotApplicable: {reason}"));
            }
            Outcome::Failed(reason) => failures.push(reason),
            outcome => failures.push(format!("{name}: unknown outcome: {outcome:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
