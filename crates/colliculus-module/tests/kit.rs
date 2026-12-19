#![cfg(feature = "test-fakes")]

mod harness;

use std::collections::BTreeSet;

use cortexkit_role_media_conformance::checks::{Outcome, CASES, STREAM_REALTIME_CASES};

const EXPECTED_FAILURES: &[&str] = &[
    "openai_live_no_call_started",
    "openai_live_no_say",
    "openai_live_offer_before_admission",
    "openai_live_offer_change_ends_call",
    "openai_live_offer_repeat",
    "openai_live_relay_unknown_call",
    "openai_live_video_missing_incomplete",
    "openai_live_video_other_protocol",
    "openai_live_video_recorded",
];

fn expected_failure(name: &str) -> bool {
    EXPECTED_FAILURES.contains(&name)
}

#[test]
fn usage_feed_identity_answer() {
    let outcome = harness::run_case("usage_feed_identity_answer");
    assert!(matches!(outcome, Outcome::Passed), "{outcome:?}");
}

#[tokio::test]
async fn repeated_voice_front_token_uses_its_own_prepared_fork() {
    use cortexkit_role_media::describe::{Engine, Kind, LatencyClass};
    use cortexkit_role_media_conformance::subject::{Agent, MediaSubject, Principals, Request};
    use serde_json::json;
    let subject = harness::Harness::new().await.unwrap();
    subject
        .configure_engines(vec![Engine::new(
            Kind::Realtime,
            "fixture".into(),
            "realtime-a".into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "reader",
            vec![Agent::new("agent", "alice")],
        ))
        .await
        .unwrap();
    let request = || {
        Request::new(
            "realtime.token",
            json!({"call_id":"repeat-front","agent_id":"agent","purpose":"voice_front","model":"realtime-a","decision_id":"decision"}),
        )
    };
    let first = subject.call_as("alice", request()).await.unwrap()["result"].clone();
    let second = subject.call_as("alice", request()).await.unwrap()["result"].clone();
    assert_ne!(first["token"], second["token"]);
    assert_ne!(first["token_ref"], second["token_ref"]);
    assert_eq!(
        subject
            .fixtures
            .runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_prepare")
            .count(),
        2
    );
    subject.fixtures.vendor.read().unwrap().open_session(
        "repeat-vendor",
        first["token_ref"].as_str().unwrap(),
        json!([]),
    );
    subject.call_as("alice", Request::new("realtime.call_started", json!({"call_id":"repeat-front","token_ref":first["token_ref"],"vendor_session_id":"repeat-vendor"}))).await.unwrap();
    subject
        .call_as(
            "alice",
            Request::new("realtime.call_ended", json!({"call_id":"repeat-front"})),
        )
        .await
        .unwrap();
    subject.shutdown().await.unwrap();
    let ended: Vec<_> = subject
        .fixtures
        .runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.fork_end")
        .map(|call| call.params["fork_id"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        ended.contains(&"invented-fork-1".into()),
        "attach must retain the earlier reference's fork"
    );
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
    let mut unexpected = Vec::new();
    let mut passed = 0;
    let mut expected_failed = 0;
    for name in &cases {
        // Each invocation owns a new runtime and isolated store, and shuts down
        // its real service assembly after the engine attempts have settled.
        let outcome = harness::run_case(name);
        match outcome {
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
