use super::*;
use crate::usage::trials::{all, build_name, switched_off, Trial};
use std::collections::HashMap;

fn trial(f: &Fixture) -> Option<Trial> {
    let store = f.store.lock().unwrap();
    let engine = ("fixture".to_owned(), "model".to_owned());
    let known = all(store.connection()).unwrap();
    known.get(&engine).copied()
}

fn unreadable() -> Result<JobOutput, Failure> {
    Err(Failure::new(
        "vendor_malformed_reply".into(),
        RefusalClass::Permanent,
        "fixture".into(),
    ))
}

async fn run(f: &Fixture, id: &str, outcome: Result<JobOutput, Failure>) {
    f.seed(id, false, "running");
    f.usage.attempt_started("alice", id, 1, 12).await.unwrap();
    f.usage
        .finalize_attempt(f.record(id), outcome)
        .await
        .unwrap();
}

#[test]
fn an_engine_that_worked_before_is_proven_and_any_other_is_untried() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(&crate::usage::migrations()[..6]).unwrap();
    let entry = |model: &str, status: &str| {
        json!({"provider":"fixture","model":model,"status":status})
            .to_string()
            .into_bytes()
    };
    for bytes in [
        entry("worked", "done"),
        entry("called", "ended"),
        entry("failed", "failed"),
        vec![0xff],
    ] {
        store
            .connection()
            .execute(
                "INSERT INTO usage_entries(bytes,written_at_ms) VALUES (?1,0)",
                [bytes],
            )
            .unwrap();
    }
    store.migrate(crate::usage::migrations()).unwrap();
    let proven = |model: &str| (("fixture".to_owned(), model.to_owned()), Trial::Proven);
    assert_eq!(
        all(store.connection()).unwrap(),
        HashMap::from([proven("worked"), proven("called")])
    );
}

#[tokio::test]
async fn an_unreadable_first_reply_switches_the_engine_off_for_a_day_in_this_build_only() {
    let f = Fixture::new();
    assert_eq!(trial(&f), None);
    let told = f.store.lock().unwrap().engine_switched_off();
    f.seed("waiting", false, "running");
    run(&f, "first", unreadable()).await;
    assert_eq!(trial(&f), Some(Trial::SwitchedOff));
    tokio::time::timeout(std::time::Duration::from_secs(5), told.notified())
        .await
        .expect("nobody was told that the engine is off");
    {
        let store = f.store.lock().unwrap();
        for provider in [Some("fixture"), None] {
            assert!(switched_off(store.connection(), provider, "model").unwrap());
        }
        assert!(!switched_off(store.connection(), Some("another"), "model").unwrap());
        assert!(!switched_off(store.connection(), Some("fixture"), "another").unwrap());
    }

    // A job that waited in the queue meanwhile is not sent either.
    let refused = f
        .usage
        .attempt_started("alice", "waiting", 1, 12)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "engine_unavailable");
    assert_eq!(refused.detail.members["reason"], "unreadable_reply");

    let sql = |sql: &str| {
        let store = f.store.lock().unwrap();
        store.connection().execute(sql, []).unwrap();
    };
    sql("UPDATE engine_trials SET unreadable_in='another'");
    assert_eq!(trial(&f), Some(Trial::Tried));
    // A day later, and at the next unreadable reply.
    run(&f, "second", unreadable()).await;
    assert_eq!(trial(&f), Some(Trial::SwitchedOff));
    sql("UPDATE engine_trials SET off_until=off_until-86401");
    assert_eq!(trial(&f), Some(Trial::Tried));
    {
        let store = f.store.lock().unwrap();
        assert!(!switched_off(store.connection(), Some("fixture"), "model").unwrap());
    }
    f.usage
        .attempt_started("alice", "waiting", 1, 12)
        .await
        .unwrap();
}

#[tokio::test]
async fn one_result_proves_an_engine_whatever_comes_later() {
    let f = Fixture::new();
    let busy = Failure::new(
        "vendor_unavailable".into(),
        RefusalClass::Transient,
        "fixture".into(),
    );
    run(&f, "busy", Err(busy)).await;
    assert_eq!(trial(&f), Some(Trial::Tried));
    run(&f, "good", Ok(output())).await;
    assert_eq!(trial(&f), Some(Trial::Proven));
    run(&f, "bad", unreadable()).await;
    assert_eq!(trial(&f), Some(Trial::Proven));
}

#[test]
fn two_builds_with_the_same_version_differ_by_their_commit() {
    let version = env!("CARGO_PKG_VERSION");
    let [first, second] = ["a", "b"].map(|digit| build_name(&digit.repeat(40)));
    assert_ne!(first, second);
    assert!(first.starts_with(version) && second.starts_with(version));
    // What an earlier program without a commit left is from another build too.
    assert_ne!(first, version);
    for unstamped in ["", "declined_dirty"] {
        assert_eq!(build_name(unstamped), version);
    }
}
