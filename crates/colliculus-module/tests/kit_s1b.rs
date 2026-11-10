#![cfg(feature = "test-fakes")]

mod harness;

use cortexkit_role_media_conformance::checks::Outcome;

#[test]
fn describe_matches_engine_declaration() {
    assert_eq!(
        harness::run_case("describe_matches_engine_declaration"),
        Outcome::Passed
    );
}

#[test]
fn describe_checker_codes() {
    assert_eq!(harness::run_case("describe_checker_codes"), Outcome::Passed);
}
