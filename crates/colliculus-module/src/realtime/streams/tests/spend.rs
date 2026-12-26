use super::*;
use crate::budget::tests::{
    assert_unpriced, astro_sample, forget_price, limit, sample, Answer, Fake,
};
use cortexkit_role_budget::Verdict;

#[tokio::test(start_paused = true)]
async fn live_open_retries_the_pending_card_before_any_paid_work() {
    let fake = Fake::new([
        Verdict::Pending {
            limit: limit(),
            card_id: "card-stream".into(),
        },
        Verdict::allow_with_hold("stream-hold", 500_000),
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_budget(clock, fake.client());
    let request = f.request().with_agent_id("untrusted-body-agent".into());
    let mut skipped = f.streams.open("direct", request.clone(), &f.lane).unwrap();
    let error = (&mut skipped.answer).await.unwrap().unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["card_id"], "card-stream");
    assert_eq!((&mut skipped.accepted).await.unwrap().unwrap_err(), error);
    assert!(f.peers.calls.lock().unwrap().is_empty());
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);

    let mut call = f.open_with(request).await;
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].request_id, requests[1].request_id);
    assert!(requests.iter().all(|request| request.agent_id.is_none()
        && request.project_id.is_none()
        && request.decision_id.as_deref() == Some("invented-decision")));
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_dictation_ends_with_the_text_it_already_has() {
    let fake = Fake::new([
        Verdict::allow_with_hold("stream-hold", 500_000),
        Verdict::Refuse { limit: limit() },
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let mut call = f.open().await;
    f.usage();
    f.final_text();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Final { .. }
    ));
    clock.0.store(61_000, Ordering::SeqCst);
    fake.wait_for_calls(2).await;
    // The limit-triggered end has sent end_input; the vendor may still
    // return a final for audio it received before the limit was reached.
    f.updates
        .send(StreamUpdate::Event(StreamEvent::final_segment(
            Segment::new(1, "last words".into(), vec![]),
        )))
        .unwrap();
    f.finish();
    let answer = (&mut call.answer).await.unwrap().unwrap();
    let StreamAnswer::Failure(failure) = &answer else {
        panic!("expected a terminal failure");
    };
    assert_eq!(failure.failure.code, "spend_limit_reached");
    assert_eq!(
        failure
            .segments
            .iter()
            .map(|segment| segment.text.as_str())
            .collect::<Vec<_>>(),
        ["a final", "last words"]
    );
    assert_eq!(
        failure.failure.detail.as_ref().unwrap()["spent_nanos"],
        "4999900000"
    );
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[1].hold_id.as_deref(), Some("stream-hold"));
    assert_eq!(
        requests[1].request_id,
        format!("{}:minute-1", requests[0].request_id)
    );
    let record = f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap()
        .usage;
    assert_eq!(record.stream_id.as_deref(), Some("invented-stream"));
    assert_eq!(
        record.budget_request_id.as_deref(),
        Some(requests[0].request_id.as_str())
    );
    assert_eq!(record.measurements[0].quantity, "1.25");
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    sample(
        "dictation-ended.json",
        json!({"frame":"response","answer":answer}),
    );
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_astro_stream_uses_its_initial_match_key_after_extension() {
    let fake = Fake::new([
        Verdict::allow_with_hold("example-stream-hold", 500_000),
        Verdict::allow_with_hold("example-stream-hold", 500_000),
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let mut request = f.request();
    request.stream_id = "dictation café".into();
    let mut call = f.open_with(request).await;
    f.usage();
    f.final_text();
    let _ = call.events.recv().await.unwrap();
    clock.0.store(61_000, Ordering::SeqCst);
    fake.wait_for_calls(2).await;
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    let usage = f
        .streams
        .store
        .stream("direct", "dictation café")
        .unwrap()
        .unwrap()
        .usage;
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].est_cost_nanos, 6_000_000);
    assert_eq!(requests[1].est_cost_nanos, 6_000_000);
    assert_eq!(
        requests[1].request_id,
        format!("{}:minute-1", requests[0].request_id)
    );
    assert_eq!(requests[1].hold_id.as_deref(), Some("example-stream-hold"));
    assert_eq!(*fake.releases.lock().unwrap(), ["example-stream-hold"]);
    {
        let wire = fake.wire.lock().unwrap();
        assert_eq!(wire.len(), 3);
        astro_sample("stream", &wire, &requests[0].request_id, 103, Some(usage));
    }
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stream_started_during_outage_links_usage_only_after_first_allowance() {
    let fake = Fake::new([
        Answer::Absent,
        Verdict::allow_with_hold("recovered-hold", 500_000).into(),
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let mut call = f.open().await;
    let record = || {
        f.streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .unwrap()
            .usage
    };
    assert!(record().budget_request_id.is_none());
    clock.0.store(61_000, Ordering::SeqCst);
    fake.wait_for_calls(2).await;
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].request_id, requests[1].request_id);
    assert_eq!(
        record().budget_request_id.as_deref(),
        Some(requests[0].request_id.as_str())
    );
    assert_eq!(*fake.releases.lock().unwrap(), ["recovered-hold"]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_stream_is_cancelled_while_its_hold_is_being_extended() {
    let fake = Fake::new([
        Answer::Verdict(Verdict::allow_with_hold("stream-hold", 500_000)),
        Answer::Slow,
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let mut call = f.open().await;
    clock.0.store(61_000, Ordering::SeqCst);
    fake.wait_for_calls(2).await;
    call.cancel();
    assert_cancelled_at_once(&mut call).await;
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn dictation_without_a_known_price_asks_without_an_estimate() {
    let fake = Fake::new([
        Verdict::allow_with_hold("stream-hold", 500_000),
        Verdict::allow_with_hold("stream-hold", 500_000),
    ])
    .taking_unpriced();
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    forget_price(
        &f.streams.inputs.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
    );
    let mut call = f.open().await;
    clock.0.store(61_000, Ordering::SeqCst);
    fake.wait_for_calls(2).await;
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    assert_unpriced(&fake, 2);
    assert_eq!(fake.asked()[1]["hold_id"], "stream-hold");
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    f.streams.shutdown().await;
}
