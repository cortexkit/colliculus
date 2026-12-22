use super::*;
use crate::budget::tests::{assert_unpriced, astro_sample, forget_price, limit, sample, Fake};
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::usage::{Measure, Measurement, MeasurementRole, Source, Unit};

fn seconds(quantity: &str) -> CallUpdate {
    CallUpdate::Usage(vec![Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        quantity.into(),
        Measure::Billed,
        Source::VendorReply,
    )])
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_phone_dictation_retries_pending_key_and_ends_without_speaking() {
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
    f.updates.send(seconds("1")).unwrap();
    until(|| !f.row().usage.measurements.is_empty()).await;
    f.set(61_000);
    let ended = watch.events.recv().await.unwrap();
    assert_eq!(ended.event_type, WatchType::Ended);
    // Phone dictation learns its end from this watch event, not from a terminal answer.
    sample(
        "phone-dictation-ended.json",
        json!({"frame":"stream_data","event":ended.clone()}),
    );
    let usage = f.row().usage;
    assert_eq!(usage.failure, ended.failure);
    let failure = ended.failure.unwrap();
    assert_eq!(failure.detail.unwrap()["card_id"], "card-mid-call");
    assert_eq!(failure.code, "spend_limit_reached");
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].request_id, requests[1].request_id);
    assert_eq!(
        usage.budget_request_id.as_deref(),
        Some(requests[0].request_id.as_str())
    );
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

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_astro_call_uses_its_initial_match_key_after_extension() {
    let fake = Fake::new([
        Verdict::allow_with_hold("example-call-hold", 500_000),
        Verdict::allow_with_hold("example-call-hold", 500_000),
    ]);
    let f = Fixture::with_budget("https://127.0.0.1/v1", fake.client());
    f.attach().await;
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    f.updates.send(seconds("18.75")).unwrap();
    until(|| !f.row().usage.measurements.is_empty()).await;
    f.set(61_000);
    fake.wait_for_calls(2).await;
    let ended = f.calls.ended("reader", f.end()).await.unwrap();
    assert!(ended.failure.is_none());
    until(|| !fake.releases.lock().unwrap().is_empty()).await;
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].est_cost_nanos, 6_000_000);
    assert_eq!(requests[1].est_cost_nanos, 6_000_000);
    assert_eq!(
        requests[1].request_id,
        format!("{}:minute-1", requests[0].request_id)
    );
    assert_eq!(requests[1].hold_id.as_deref(), Some("example-call-hold"));
    assert_eq!(*fake.releases.lock().unwrap(), ["example-call-hold"]);
    {
        let wire = fake.wire.lock().unwrap();
        assert_eq!(wire.len(), 3);
        astro_sample(
            "call",
            &wire,
            &requests[0].request_id,
            104,
            Some(f.row().usage),
        );
    }
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn phone_dictation_without_a_known_price_ends_at_a_limit_the_tracker_cannot_extend_to() {
    // This owner checks a request without a price, but can't extend a hold
    // with one, so the second minute asks for a hold of its own.
    let fake = Fake::new([
        Verdict::allow_with_hold("phone-hold", 500_000),
        Verdict::Refuse { limit: limit() },
    ]);
    *fake.capabilities.lock().unwrap() = vec![cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY];
    let f = Fixture::with_budget("https://127.0.0.1/v1", fake.client());
    forget_price(
        &f.calls.inputs.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
    );
    f.attach().await;
    let mut watch = f
        .calls
        .watch("reader", WatchRequest::new("invented-call".into()))
        .unwrap();
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    f.updates.send(seconds("1")).unwrap();
    until(|| !f.row().usage.measurements.is_empty()).await;
    f.set(61_000);
    let ended = watch.events.recv().await.unwrap();
    assert_eq!(ended.event_type, WatchType::Ended);
    assert_eq!(ended.failure.unwrap().code, "spend_limit_reached");
    assert_unpriced(&fake, 2);
    assert!(fake.asked()[1].get("hold_id").is_none());
    until(|| *fake.releases.lock().unwrap() == ["phone-hold"]).await;
    f.calls.shutdown().await;
}
