//! What a withdrawn or unchecked model catalog does to call and dictation keys
//! and to the calls opened with them.

use super::*;
use crate::budget::tests::Fake;
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::usage::{Measure, Measurement, MeasurementRole, Source, Unit};

fn fixture() -> (Fixture, Arc<Fake>) {
    let fake = Fake::new([Verdict::allow_with_hold("trust-hold", 500_000)]);
    let f = Fixture::with_budget("https://127.0.0.1/v1", fake.client());
    (f, fake)
}

fn usage_entries(f: &Fixture) -> i64 {
    let store = f.calls.inputs.store.lock().unwrap();
    store
        .connection()
        .query_row("SELECT count(*) FROM usage_entries", [], |row| row.get(0))
        .unwrap()
}

fn withdrawn(error: &Refusal) {
    assert_eq!(error.code, "engine_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Permanent);
    assert_eq!(error.detail.retry_after_ms, None);
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_refuses_a_key_at_every_step_before_it_is_minted() {
    let (f, fake) = fixture();
    f.trust.withdraw();
    withdrawn(
        &f.calls
            .token("reader", f.request(), &f.lane)
            .await
            .unwrap_err(),
    );
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(f.peers.admissions.lock().unwrap().is_empty());

    for during_key_read in [false, true] {
        let (f, fake) = fixture();
        let trust = f.trust.clone();
        let hook: Hook = Box::new(move || trust.withdraw());
        if during_key_read {
            *f.peers.on_vault_read.lock().unwrap() = Some(hook);
        } else {
            *f.peers.on_admission.lock().unwrap() = Some(hook);
        }
        withdrawn(
            &f.calls
                .token("reader", f.request(), &f.lane)
                .await
                .unwrap_err(),
        );
        assert_eq!(
            f.peers.reads.load(Ordering::SeqCst),
            usize::from(during_key_read)
        );
        assert!(f.adapter.lifetimes.lock().unwrap().is_empty());
        until(|| fake.releases.lock().unwrap().len() == 1).await;
        assert_eq!(f.releases(), 1);
        assert_eq!(f.lane.in_use(), 0);
        assert_eq!(usage_entries(&f), 0);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_key_minted_before_a_withdrawal_attaches_to_nothing() {
    let (f, _) = fixture();
    let token = f.mint().await;
    let reads = f.peers.reads.load(Ordering::SeqCst);
    f.trust.withdraw();
    let error = f
        .calls
        .started("reader", f.start(&token, "invented-vendor"))
        .await
        .unwrap_err();
    withdrawn(&error);
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), reads);
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 0);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_a_withdrawal_ends_phone_dictation_once_with_its_usage() {
    let (f, fake) = fixture();
    f.attach().await;
    let mut watch = f
        .calls
        .watch("reader", WatchRequest::new("invented-call".into()))
        .unwrap();
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    f.updates
        .send(CallUpdate::Usage(vec![Measurement::new(
            MeasurementRole::InputAudio,
            Unit::Second,
            "2".into(),
            Measure::Billed,
            Source::VendorReply,
        )]))
        .unwrap();
    until(|| !f.row().usage.measurements.is_empty()).await;
    f.trust.withdraw();
    let ended = watch.events.recv().await.unwrap();
    assert_eq!(ended.event_type, WatchType::Ended);
    let failure = ended.failure.clone().unwrap();
    assert_eq!(failure.code, "engine_unavailable");
    assert_eq!(failure.class, RefusalClass::Permanent);
    assert_eq!(failure.detail.unwrap()["reason"], "catalog_withdrawn");
    let answer = f.calls.ended("reader", f.end()).await.unwrap();
    assert_eq!(answer.failure, ended.failure);
    crate::catalog::samples::sample(
        "phone-dictation-ended.json",
        serde_json::json!({"frame":"stream_data","event":ended,"ended_answer":answer}),
    );
    until(|| {
        f.adapter.hangups.load(Ordering::SeqCst) == 1 && fake.releases.lock().unwrap().len() == 1
    })
    .await;
    // The contract's usage record of an ended call carries no such failure.
    let usage = f.row().usage;
    assert_eq!(usage.status, UsageStatus::Ended);
    assert_eq!(usage.failure, None);
    assert_eq!(usage.measurements[0].quantity, "2");
    assert_eq!(usage_entries(&f), 1);
    until(|| f.releases() == 1).await;
    assert_eq!(f.lane.in_use(), 0);
    assert!(watch.events.try_recv().is_err());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_running_call_continues_while_trust_cannot_be_checked() {
    let (f, _) = fixture();
    f.attach().await;
    f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!f.row().terminal);
    // Ending it still works, including the vendor hangup.
    let answer = f.calls.ended("reader", f.end()).await.unwrap();
    assert_eq!(answer.failure, None);
    until(|| f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    f.calls.shutdown().await;
}
