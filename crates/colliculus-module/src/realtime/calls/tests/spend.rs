use super::*;
use crate::budget::tests::{limit, Fake};
use cortexkit_role_budget::Verdict;

#[tokio::test(start_paused = true)]
async fn phone_dictation_retries_pending_key_and_ends_without_speaking() {
    let fake = Fake::new([
        Verdict::Pending {
            limit: limit(),
            card_id: "card-key".into(),
        },
        Verdict::allow_with_hold("phone-hold", 500_000),
        Verdict::Pending {
            limit: limit(),
            card_id: "card-mid-call".into(),
        },
    ]);
    let f = Fixture::with_budget("https://127.0.0.1/v1", fake.client());
    let error = f
        .calls
        .token("reader", f.request(), &f.lane)
        .await
        .unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["card_id"], "card-key");
    assert!(f.peers.admissions.lock().unwrap().is_empty());
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), 0);
    assert!(f.adapter.lifetimes.lock().unwrap().is_empty());

    f.attach().await;
    let mut watch = f
        .calls
        .watch("reader", WatchRequest::new("invented-call".into()))
        .unwrap();
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    f.updates
        .send(CallUpdate::Usage(vec![
            cortexkit_role_media::usage::Measurement::new(
                cortexkit_role_media::usage::MeasurementRole::InputAudio,
                cortexkit_role_media::usage::Unit::Second,
                "1".into(),
                cortexkit_role_media::usage::Measure::Billed,
                cortexkit_role_media::usage::Source::VendorReply,
            ),
        ]))
        .unwrap();
    until(|| !f.row().usage.measurements.is_empty()).await;
    f.set(61_000);
    let ended = watch.events.recv().await.unwrap();
    assert_eq!(ended.event_type, WatchType::Ended);
    let failure = f.row().usage.failure.unwrap();
    assert_eq!(failure.detail.unwrap()["card_id"], "card-mid-call");
    assert_eq!(failure.code, "spend_limit_reached");
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].request_id, requests[1].request_id);
    assert_eq!(
        requests[2].request_id,
        format!("{}:minute-1", requests[0].request_id)
    );
    assert_eq!(requests[2].hold_id.as_deref(), Some("phone-hold"));
    until(|| {
        f.adapter.hangups.load(Ordering::SeqCst) == 1 && fake.releases.lock().unwrap().len() == 1
    })
    .await;
    f.calls.shutdown().await;
}
