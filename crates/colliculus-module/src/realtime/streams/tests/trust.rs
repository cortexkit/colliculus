//! What a withdrawn or unchecked model catalog does to dictation.

use super::*;
use crate::budget::tests::Fake;
use cortexkit_role_budget::Verdict;

fn fixture() -> (Fixture, Arc<Fake>) {
    let fake = Fake::new([Verdict::allow_with_hold("trust-hold", 500_000)]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    (Fixture::with_budget(clock, fake.client()), fake)
}

fn usage_entries(f: &Fixture) -> i64 {
    f.streams
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT count(*) FROM usage_entries", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_refuses_a_new_dictation_at_every_step_before_the_connection() {
    let (f, fake) = fixture();
    f.trust.withdraw();
    let Err(error) = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
    else {
        panic!("a withdrawn catalog names no usable address");
    };
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert!(fake.requests.lock().unwrap().is_empty());

    for during_key_read in [false, true] {
        let (f, fake) = fixture();
        let mut call = f
            .streams
            .open("direct", f.request(), &f.lane, Attribution::default())
            .unwrap();
        let trust = f.trust.clone();
        if during_key_read {
            *f.peers.on_vault_read.lock().unwrap() = Some(Box::new(move || trust.withdraw()));
        } else {
            trust.withdraw();
        }
        let error = (&mut call.answer).await.unwrap().unwrap_err();
        assert_eq!(error.code, "engine_unavailable");
        assert_eq!(error.detail.class, RefusalClass::Permanent);
        assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
        assert_eq!(
            f.peers.vault_reads.load(Ordering::SeqCst),
            usize::from(during_key_read)
        );
        assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
        assert!(f
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .is_none());
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(f.releases(), 1);
        assert_eq!(*fake.releases.lock().unwrap(), ["trust-hold"]);
        assert_eq!(f.lane.in_use(), 0);
        assert_eq!(usage_entries(&f), 0);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_a_withdrawal_ends_a_running_dictation_once_and_keeps_its_text_and_usage(
) {
    let (f, fake) = fixture();
    let mut call = f.open().await;
    f.usage();
    f.final_text();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Final { .. }
    ));
    f.trust.withdraw();
    // The vendor never finishes, and that does not keep the dictation open.
    let answer = (&mut call.answer).await.unwrap().unwrap();
    let StreamAnswer::Failure(failure) = &answer else {
        panic!("expected a terminal failure");
    };
    assert_eq!(failure.failure.code, "engine_unavailable");
    assert_eq!(
        failure.failure.detail.as_ref().unwrap()["reason"],
        "catalog_withdrawn"
    );
    assert_eq!(failure.segments[0].text, "a final");
    crate::catalog::samples::sample(
        "computer-dictation-ended.json",
        serde_json::json!({"frame":"response","answer":answer}),
    );
    let usage = f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap()
        .usage;
    assert_eq!(usage.measurements[0].quantity, "1.25");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(usage_entries(&f), 1);
    assert_eq!(f.releases(), 1);
    assert_eq!(*fake.releases.lock().unwrap(), ["trust-hold"]);
    assert_eq!(f.lane.in_use(), 0);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_running_dictation_continues_while_trust_cannot_be_checked() {
    let (f, _) = fixture();
    let mut call = f.open().await;
    f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
    tokio::time::sleep(Duration::from_secs(3)).await;
    f.audio(0).await.unwrap();
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    f.streams.shutdown().await;
}
