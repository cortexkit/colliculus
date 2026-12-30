use super::*;
use crate::budget::tests::{
    assert_unpriced, astro_sample, fill_outage_allowance, forget_price, key_limit, limit,
    limits_none, limits_set, sample, unsynced, Answer, Fake,
};
use cortexkit_role_budget::Verdict;

#[cfg(feature = "test-fakes")]
#[tokio::test(start_paused = true)]
async fn refused_dictation_leaves_no_state_or_peer_requests() {
    use crate::{
        describe::EngineCatalog,
        service::{Handler, Services},
    };

    struct StartupOnly;
    #[async_trait]
    impl colliculus_core::jobs::JobService for StartupOnly {
        async fn startup(&self) -> Result<(), Refusal> {
            Ok(())
        }
    }
    #[async_trait]
    impl colliculus_core::objects::ObjectService for StartupOnly {
        async fn startup(&self) -> Result<(), Refusal> {
            Ok(())
        }
    }
    #[async_trait]
    impl colliculus_core::usage::UsageService for StartupOnly {
        async fn startup(&self) -> Result<(), Refusal> {
            Ok(())
        }
    }

    let fake = Fake::new([Verdict::allow_with_hold("stream-hold", 500_000)]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let handler = Handler::with_realtime(
        Services {
            calls: None,
            streams: Some(f.streams.clone()),
            objects: Arc::new(StartupOnly),
            jobs: Arc::new(StartupOnly),
            usage: Arc::new(StartupOnly),
            context: Arc::new(colliculus_core::context::StubContext),
            routing: f.peers.clone(),
            clock,
        },
        EngineCatalog::default(),
        f.lane.clone(),
        Arc::new(crate::realtime::UnavailableTokenChecks),
    );
    handler.recover().await.unwrap();
    for (method, params) in [
        (
            "media.stream_audio",
            json!({"stream_id":"invented-stream", "seq":0, "data":"AA=="}),
        ),
        ("media.stream_transcribe", json!(f.request())),
    ] {
        let body = serde_json::to_vec(&json!({"method":method, "params":params})).unwrap();
        let result = handler.request_as("direct", &body).await;
        assert!(
            matches!(result, subc_client_rs::HandlerOutcome::ErrorWithDetail { ref code, .. } if code == "not_admitted"),
            "{method} must refuse an unmarked direct route"
        );
        assert_eq!(f.lane.in_use(), 0);
        assert!(f.streams.pending.lock().unwrap().is_empty());
        assert!(f
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .is_none());
        assert!(fake.asked().is_empty());
        assert!(f.peers.calls.lock().unwrap().is_empty());
        assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
        assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
    }
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_full_dictation_lane_asks_for_no_money() {
    let fake = Fake::new([Verdict::allow_with_hold("stream-hold", 500_000)]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock, fake.client());
    let _slots: Vec<_> = (0..f.lane.limit())
        .map(|_| f.lane.acquire().unwrap())
        .collect();
    let refused = match f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
    {
        Err(error) => error,
        Ok(mut call) => (&mut call.answer).await.unwrap().unwrap_err(),
    };
    assert_eq!(refused.code, "realtime_lane_full");
    assert!(fake.asked().is_empty());
    assert!(f.peers.calls.lock().unwrap().is_empty());
    f.streams.shutdown().await;
}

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
    let mut skipped = f
        .streams
        .open("direct", request.clone(), &f.lane, Attribution::default())
        .unwrap();
    let error = (&mut skipped.answer).await.unwrap().unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["card_id"], "card-stream");
    assert_eq!((&mut skipped.accepted).await.unwrap().unwrap_err(), error);
    assert!(f.peers.calls.lock().unwrap().is_empty());
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);

    // An app starts every attempt under a new id and with a new decision.
    let mut again = request.with_decision_id("later-decision".into());
    again.stream_id = "second-attempt".into();
    let mut call = f.open_with(again).await;
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].request_id, requests[1].request_id);
    assert!(requests
        .iter()
        .all(|request| request.agent_id.is_none() && request.project_id.is_none()));
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_dictation_reasks_under_a_new_id_and_card() {
    let pending = |card: &str| Verdict::Pending {
        limit: limit(),
        card_id: card.into(),
    };
    let fake = Fake::new([pending("old-stream-card"), pending("new-stream-card")]);
    let budget = fake.client();
    let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), budget.clone());
    for (stream, card) in [
        ("first-attempt", "old-stream-card"),
        ("second-attempt", "new-stream-card"),
    ] {
        if stream == "second-attempt" {
            fake.replace_owner();
            budget.catalog_changed().await;
        }
        let mut request = f.request();
        request.stream_id = stream.into();
        let mut call = f
            .streams
            .open("direct", request, &f.lane, Attribution::default())
            .unwrap();
        let error = (&mut call.answer).await.unwrap().unwrap_err();
        assert_eq!(error.detail.members["card_id"], card);
    }
    let asked = fake.asked();
    assert_eq!(asked.len(), 2);
    assert_ne!(asked[0]["request_id"], asked[1]["request_id"]);
    assert!(f.peers.calls.lock().unwrap().is_empty());
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_dictation_paying_key_opens_no_session() {
    let fake = Fake::new([
        Verdict::allow_with_hold("old-stream-hold", 500_000),
        Verdict::allow_with_hold("new-stream-hold", 500_000),
    ]);
    let budget = fake.client();
    let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), budget.clone());
    f.peers.several_keys.store(true, Ordering::SeqCst);
    let gate = Arc::new(tokio::sync::Notify::new());
    *f.peers.admission_gate.lock().unwrap() = Some(gate.clone());
    let mut call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    fake.wait_for_calls(1).await;
    fake.replace_owner();
    budget.catalog_changed().await;
    gate.notify_one();

    assert_eq!(
        (&mut call.answer).await.unwrap().unwrap_err().code,
        "spend_check_unavailable"
    );
    assert_eq!(fake.asked().len(), 1);
    assert!(fake.releases.lock().unwrap().is_empty());
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn dictations_ask_one_after_the_other_so_that_an_approval_is_used_once() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let budget = fake.client();
    fill_outage_allowance(&budget).await;
    let f = Fixture::with_budget(clock, budget);
    let mut first = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    fake.wait_for_calls(2).await;
    let mut request = f.request();
    request.stream_id = "overlapping-dictation".into();
    let mut call = f
        .streams
        .open("direct", request, &f.lane, Attribution::default())
        .unwrap();
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fake.asked().len(), 2);
    fake.reply(Verdict::Pending {
        limit: limit(),
        card_id: "one-card".into(),
    });
    fake.reply(Verdict::Refuse { limit: limit() });
    assert!((&mut first.answer).await.unwrap().is_err());
    assert!((&mut call.answer).await.unwrap().is_err());
    let asked = fake.asked();
    assert_eq!(asked.len(), 4);
    assert!(asked[1..]
        .iter()
        .all(|request| request["request_id"] == asked[1]["request_id"]));
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_dictation_keeps_ten_seconds_of_audio_during_its_spending_check() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let budget = fake.client();
    fill_outage_allowance(&budget).await;
    let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), budget.clone());
    let start = tokio::time::Instant::now();
    let mut call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    fake.wait_for_calls(2).await;

    // Fifty 200 ms frames of mono 16-bit PCM at 24 kHz, all acknowledged
    // before Spending Tracker answers. Each frame has different sample bytes.
    const FRAME_BYTES: usize = 24_000 * 2 / 5;
    for batch in 0..5 {
        if batch != 0 {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        for seq in batch * 10..(batch + 1) * 10 {
            f.sized_audio(seq, FRAME_BYTES).await.unwrap();
        }
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(start.elapsed(), Duration::from_secs(9));
    assert!(matches!(
        call.accepted.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    assert_eq!(f.lane.in_use(), 0);

    fake.reply(Verdict::allow_with_hold("stream-hold", 500_000));
    budget.catalog_changed().await;
    (&mut call.accepted).await.unwrap().unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(9));
    tokio::time::timeout(
        Duration::from_secs(1),
        f.streams.audio(
            "direct",
            json!({"stream_id":"invented-stream", "seq":50, "end":true}),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let expected: Vec<_> = (0..50).map(|seq| vec![seq; FRAME_BYTES]).collect();
    assert_eq!(*f.adapter.writes.lock().unwrap(), expected);
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_dictation_goes_on_when_the_owner_said_no_limits() {
    let fake = Fake::new([limits_none()]).with_limits().stays_away();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media.sqlite");
    let client = fake.client().with_limits_file(&path);
    let check = Attribution::default().request("learn-none".into(), Some(1), None);
    client.check(check).await.unwrap();
    drop(client);
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_budget(clock, fake.client().with_limits_file(&path));
    let now = tokio::time::Instant::now();
    let mut call = f.open().await;
    assert_eq!(now.elapsed(), Duration::ZERO);
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_dictation_uses_allowance_after_one_unanswered_try() {
    let fake = Fake::new([limits_set(), Answer::Slow])
        .with_limits()
        .stays_away();
    let budget = fake.client();
    budget
        .check(Attribution::default().request("remember-set".into(), Some(1), None))
        .await
        .unwrap();
    let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), budget);
    let now = tokio::time::Instant::now();
    let mut call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), &mut call.accepted)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(now.elapsed(), colliculus_core::budget::BOUND);
    assert_eq!(fake.asked().len(), 2);
    f.usage();
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    let record = f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap()
        .usage;
    assert!(record.budget_request_id.is_none());
    assert_eq!(record.measurements[0].quantity, "1.25");
    assert!(fake.releases.lock().unwrap().is_empty());
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_dictation_asks_at_thirty_seconds_and_ends_or_continues_at_the_minute() {
    for recover in [false, true] {
        let hold = || Verdict::allow_with_hold("stream-hold", 500_000);
        let next = if recover {
            hold()
        } else {
            Verdict::wait(5_000)
        };
        let fake = Fake::new([hold(), Verdict::wait(5_000), next]);
        let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
        let f = Fixture::with_budget(clock.clone(), fake.client());
        let mut call = f.open().await;
        f.usage();
        f.final_text();
        assert!(matches!(
            call.events.recv().await.unwrap(),
            StreamEvent::Final { .. }
        ));
        clock.0.store(30_999, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fake.asked().len(), 1);
        clock.0.store(31_000, Ordering::SeqCst);
        fake.wait_for_calls(2).await;
        clock.0.store(56_000, Ordering::SeqCst);
        fake.wait_for_calls(3).await;
        clock.0.store(60_999, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(matches!(
            call.answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(fake.releases.lock().unwrap().is_empty());
        clock.0.store(61_000, Ordering::SeqCst);
        if recover {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(matches!(
                call.answer.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            f.finish();
            assert!(matches!(
                (&mut call.answer).await.unwrap().unwrap(),
                StreamAnswer::Success(_)
            ));
        } else {
            tokio::time::timeout(Duration::from_secs(2), f.adapter.input_ended.notified())
                .await
                .unwrap();
            f.finish();
            let StreamAnswer::Failure(ended) = (&mut call.answer).await.unwrap().unwrap() else {
                panic!("expected a terminal spending failure");
            };
            assert_eq!(ended.failure.code, "spending_unsettled");
            assert_eq!(ended.failure.retry_after_ms, Some(5000));
            assert_eq!(ended.segments[0].text, "a final");
            assert_eq!(ended.causes.unwrap()[0]["code"], "spending_unsettled");
        }
        let asked = fake.asked();
        assert_eq!(asked.len(), 3);
        assert_eq!(asked[1], asked[2]);
        assert_eq!(
            asked[1]["request_id"],
            format!("{}:minute-1", asked[0]["request_id"].as_str().unwrap())
        );
        assert_eq!(asked[1]["hold_id"], "stream-hold");
        let record = f
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .unwrap()
            .usage;
        assert_eq!(record.measurements[0].quantity, "1.25");
        assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn budget_hold_owner_change_ends_dictation_at_the_paid_minute_with_its_text() {
    let fake = Fake::new([Verdict::allow_with_hold("stream-hold", 500_000)]).with_limits();
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let budget = fake.client();
    let f = Fixture::with_budget(clock.clone(), budget.clone());
    let mut call = f.open().await;
    f.final_text();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Final { .. }
    ));
    fake.replace_owner();
    budget.catalog_changed().await;
    clock.0.store(31_000, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    clock.0.store(60_999, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(matches!(
        call.answer.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(fake.asked().len(), 1);

    clock.0.store(61_000, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), f.adapter.input_ended.notified())
        .await
        .unwrap();
    f.finish();
    let StreamAnswer::Failure(ended) = (&mut call.answer).await.unwrap().unwrap() else {
        panic!("expected a terminal spending failure");
    };
    assert_eq!(ended.failure.code, "spend_check_unavailable");
    assert_eq!(ended.segments[0].text, "a final");
    assert_eq!(fake.asked().len(), 1);
    assert!(fake.releases.lock().unwrap().is_empty());
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_dictation_ends_at_five_minutes_with_its_usage_and_one_hold() {
    let fake = Fake::new([Verdict::allow_with_hold("stream-hold", 500_000)])
        .with_limits()
        .stays_away();
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let budget = fake.client();
    let f = Fixture::with_budget(clock.clone(), budget.clone());
    let mut call = f.open().await;
    fill_outage_allowance(&budget).await;
    f.usage();
    f.final_text();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Final { .. }
    ));
    for (count, minute) in [(3, 1), (4, 2), (5, 3), (6, 4)] {
        clock.0.store(1_000 + minute * 60_000, Ordering::SeqCst);
        fake.wait_for_calls(count).await;
        assert!(fake.releases.lock().unwrap().is_empty());
        assert!(matches!(
            call.answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    clock.0.store(301_000, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), f.adapter.input_ended.notified())
        .await
        .unwrap();
    f.finish();
    let StreamAnswer::Failure(ended) = (&mut call.answer).await.unwrap().unwrap() else {
        panic!("expected a terminal spending failure");
    };
    assert_eq!(ended.failure.code, "spend_check_unavailable");
    assert_eq!(ended.failure.retry_after_ms, Some(5000));
    assert_eq!(ended.segments[0].text, "a final");
    assert_eq!(ended.causes.unwrap()[0]["code"], "spending_not_checked");
    let record = f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap()
        .usage;
    assert_eq!(record.measurements[0].quantity, "1.25");
    assert_eq!(*fake.releases.lock().unwrap(), ["stream-hold"]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn dictation_is_checked_against_the_limits_of_its_route() {
    use crate::service::{Handler, Services};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};

    let fake = Fake::new([Verdict::Refuse { limit: limit() }]);
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    let handler = Handler::new(Services {
        calls: None,
        streams: Some(f.streams.clone()),
        objects: Arc::new(colliculus_core::objects::StubObjects),
        jobs: Arc::new(colliculus_core::jobs::StubJobs),
        usage: Arc::new(colliculus_core::usage::StubUsage),
        context: Arc::new(colliculus_core::context::StubContext),
        routing: f.peers.clone(),
        clock,
    });
    let mut scope = ScopeStamp::new(
        subc_protocol::Principal::Direct,
        "invented-scope",
        1,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some("invented-agent".into())));
    scope.project_id = Some("invented-project".into());
    let mut call = handler
        .open_stream("direct", Some(&scope), f.request())
        .unwrap();
    let error = (&mut call.answer).await.unwrap().unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests[0].project_id.as_deref(), Some("invented-project"));
    assert_eq!(requests[0].agent_id.as_deref(), Some("invented-agent"));
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_dictation_ends_with_the_text_it_already_has() {
    for (name, limit) in [
        ("dictation-ended.json", limit()),
        ("dictation-ended-unsynced.json", unsynced()),
    ] {
        let fake = Fake::new([
            Verdict::allow_with_hold("stream-hold", 500_000),
            Verdict::Refuse { limit },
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
        let causes = failure.causes.as_ref().unwrap();
        let cause = if name == "dictation-ended.json" {
            "spending_limit_reached"
        } else {
            "spending_total_unknown"
        };
        assert_eq!(causes[0]["code"], cause);
        assert_eq!(causes[0]["started"], "yes");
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
        sample(name, json!({"frame":"response","answer":answer}));
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn with_several_keys_dictation_asks_about_the_chosen_one_before_anything_is_opened() {
    // Where no other limit applies, only the question about the key brings a hold.
    let no_hold = Answer::Verdict(Verdict::allow());
    let first_hold = || Answer::Verdict(Verdict::allow_with_hold("first-hold", 500_000));
    let room = Answer::Verdict(Verdict::allow_with_hold("key-hold", 500_000));
    let no_room = Answer::Verdict(Verdict::Refuse {
        limit: key_limit("invented-credential"),
    });
    for (first, second, open, hold) in [
        (no_hold, room, true, "key-hold"),
        (first_hold(), no_room, false, "first-hold"),
        (first_hold(), Answer::Absent, true, "first-hold"),
    ] {
        let fake = Fake::new([first, second]);
        let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
        let f = Fixture::with_budget(clock, fake.client());
        f.peers.several_keys.store(true, Ordering::SeqCst);
        if open {
            let mut call = f.open().await;
            f.final_text();
            f.finish();
            assert!(matches!(
                (&mut call.answer).await.unwrap().unwrap(),
                StreamAnswer::Success(_)
            ));
        } else {
            let mut call = f
                .streams
                .open("direct", f.request(), &f.lane, Attribution::default())
                .unwrap();
            let error = (&mut call.answer).await.unwrap().unwrap_err();
            assert_eq!(error.code, "spend_limit_reached");
            assert_eq!(error.detail.members["limit"]["id"], "invented-credential");
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
            assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
            assert_eq!(f.releases(), 1, "routing hears that the run is over");
        }
        let asked = fake.asked();
        assert_eq!(asked.len(), 2);
        assert!(asked[0].get("credential_id").is_none());
        let mut repeat = asked[0].clone();
        repeat["credential_id"] = json!("invented-credential");
        assert_eq!(asked[1], repeat);
        let record = f.streams.store.stream("direct", "invented-stream").unwrap();
        assert_eq!(
            record.map(|record| record.usage.budget_request_id),
            open.then(|| Some(asked[0]["request_id"].as_str().unwrap().to_owned()))
        );
        assert_eq!(*fake.releases.lock().unwrap(), [hold]);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn budget_other_key_dictation_uses_and_renews_only_the_replacement() {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Refuse {
            limit: key_limit("invented-credential"),
        },
        Verdict::allow_with_hold("moving-hold", 500_000),
    ]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let f = Fixture::with_budget(clock.clone(), fake.client());
    f.peers.several_keys.store(true, Ordering::SeqCst);
    f.peers.other_key.store(true, Ordering::SeqCst);
    f.peers.lease.store(2_000, Ordering::SeqCst);
    let mut call = f.open().await;
    f.peers.lease.store(9_000, Ordering::SeqCst);
    clock.0.store(1_500, Ordering::SeqCst);
    f.renewals_asked(1).await;
    // Past the first permission: only the renewed one still allows the end.
    clock.0.store(2_500, Ordering::SeqCst);
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    f.streams.shutdown().await;
    let record = f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap();
    assert_eq!(
        record.usage.credential_ref.as_deref(),
        Some("second-reference")
    );
    let asked = fake.asked();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[2]["credential_id"], "second-reference");
    assert_eq!(asked[0]["request_id"], asked[2]["request_id"]);
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 1);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 1);
    let calls = f.peers.calls.lock().unwrap();
    let initial = &calls
        .iter()
        .find(|(method, _)| method == "admit")
        .unwrap()
        .1;
    let unused: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "release")
        .collect();
    assert_eq!(unused.len(), 1);
    assert_eq!(unused[0].1["admission_id"], initial["admission_id"]);
    let id = |wanted: fn(&serde_json::Value) -> bool| {
        let (_, request) = calls.iter().find(|(_, request)| wanted(request)).unwrap();
        request["admission_id"].as_str().unwrap()
    };
    let replacement = id(|request| request["other_key"].is_object());
    let renewal = id(|request| request["mode"] == "renew");
    assert_eq!(renewal, format!("{replacement}/renew/1"));
    assert_eq!(record.admission.admission.id, replacement);
    assert_eq!(record.renewal_sequence, 1);
}

#[tokio::test(start_paused = true)]
async fn budget_other_key_dictation_stops_on_exhaustion_wider_limit_or_pending() {
    use crate::budget::tests::OtherKeyDenial as Denial;
    let mut baseline = None;
    for (offered, denial) in Denial::CASES {
        let script =
            std::iter::once(Verdict::allow()).chain(denial.verdicts("invented-credential"));
        let fake = Fake::new(script);
        let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), fake.client());
        f.peers.several_keys.store(true, Ordering::SeqCst);
        f.peers.other_key.store(offered, Ordering::SeqCst);
        let mut call = f
            .streams
            .open("direct", f.request(), &f.lane, Attribution::default())
            .unwrap();
        let error = (&mut call.answer).await.unwrap().unwrap_err();
        let (routes, checks) = denial.questions(offered);
        assert_eq!(
            f.peers
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method == "admit")
                .count(),
            routes
        );
        assert_eq!(fake.asked().len(), checks + 1);
        match (offered, denial) {
            (false, _) => baseline = Some(serde_json::to_vec(&error).unwrap()),
            (true, Denial::Exhausted) => {
                assert_eq!(Some(serde_json::to_vec(&error).unwrap()), baseline)
            }
            (_, Denial::Wider) => assert_eq!(error.detail.members["limit"]["scope"], "overall"),
            (_, Denial::Pending) => assert_eq!(error.detail.members["card_id"], "fixture-card"),
        }
        assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
        assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn budget_other_key_dictation_hangup_gives_back_a_late_grant() {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Refuse {
            limit: key_limit("invented-credential"),
        },
    ]);
    let f = Fixture::with_budget(Arc::new(TestClock(AtomicU64::new(1_000))), fake.client());
    let gate = Arc::new(Notify::new());
    f.peers.several_keys.store(true, Ordering::SeqCst);
    f.peers.other_key.store(true, Ordering::SeqCst);
    *f.peers.other_key_gate.lock().unwrap() = Some(gate.clone());
    let mut call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    let next = tokio::time::timeout(Duration::from_millis(100), async {
        loop {
            if let Some(id) = f
                .peers
                .calls
                .lock()
                .unwrap()
                .iter()
                .find(|(method, params)| method == "admit" && params["other_key"].is_object())
                .map(|(_, params)| params["admission_id"].as_str().unwrap().to_owned())
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    call.cancel();
    assert_eq!(
        (&mut call.answer).await.unwrap().unwrap_err().code,
        "stream_closed"
    );
    gate.notify_one();
    tokio::time::timeout(Duration::from_millis(100), async {
        loop {
            if f.peers
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|(method, params)| method == "release" && params["admission_id"] == next)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fake.asked().len(), 2);
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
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
