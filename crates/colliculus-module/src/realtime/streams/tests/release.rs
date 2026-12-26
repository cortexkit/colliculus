use super::*;

const BILLING_CODE: &str = "Credit_Balance-Exhausted";

fn billing() -> EngineFailure {
    EngineFailure::Classified {
        outcome: colliculus_engines::engine::ClassifiedOutcome::Billing,
        message: "invented vendor failure".into(),
        provider_code: Some(BILLING_CODE.into()),
        retry_after_ms: None,
    }
}

async fn fail_billing(f: &Fixture, call: &mut StreamCall) {
    f.updates
        .send(StreamUpdate::Finished(StreamEngineReport {
            segments: vec![],
            measurements: vec![],
            failure: Some(billing()),
        }))
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_millis(1), &mut call.answer)
            .await
            .expect("routing must not delay the stream answer")
            .unwrap()
            .unwrap(),
        StreamAnswer::Failure(_)
    ));
    turns().await;
}

#[tokio::test(start_paused = true)]
async fn stream_open_billing_reuses_id_and_recovers_before_finish() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.failure.timed_out.store(1, Ordering::SeqCst);
    *f.adapter.open_failure.lock().unwrap() = Some(billing());
    let mut refused = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    assert_eq!(
        (&mut refused.answer).await.unwrap().unwrap_err().code,
        "vendor_billing"
    );
    turns().await;
    let request = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|(op, _)| op == "admit")
        .unwrap()
        .1
        .clone();
    let admission = &request["admission_id"];
    assert_eq!(
        f.releases(),
        0,
        "first failure observation is still pending"
    );
    assert!(f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .is_none());
    let mut retried = f.open().await;
    end(&f, &mut retried).await;
    f.streams.shutdown().await;
    f.streams.recover().await.unwrap();
    turns().await;
    let facts: Vec<_> = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(op, v)| op == "observe" && &v["admission_id"] == admission)
        .map(|(_, v)| v.clone())
        .collect();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["credential_refused", "credential_refused", "run_finished"]
    );
    assert_eq!(facts[0], facts[1]);
    assert_eq!(facts[1]["provider_code"], BILLING_CODE);
    f.streams.shutdown().await;
}

fn assert_billing_before_finish(f: &Fixture) -> Vec<Value> {
    let facts: Vec<_> = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(op, v)| op == "observe" && v["kind"] != "admission_started")
        .map(|(_, v)| v.clone())
        .collect();
    let admission = row(f).admission.admission.id;
    for pair in facts.chunks(2) {
        assert_eq!(
            pair[0],
            json!({
                "event_id": format!("{admission}/credential_refused"),
                "kind": "credential_refused", "admission_id": admission,
                "observed_at_ms": 1000, "provider_code": BILLING_CODE,
            })
        );
        assert_eq!(pair[1]["kind"], "run_finished");
        assert_eq!(pair[1]["admission_id"], admission);
    }
    facts
}

#[tokio::test(start_paused = true)]
async fn stream_billing_reports_before_finish_and_replays_on_recovery() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    fail_billing(&f, &mut call).await;
    f.streams.shutdown().await;
    assert_eq!(assert_billing_before_finish(&f).len(), 2);
    f.streams.recover().await.unwrap();
    turns().await;
    let facts = assert_billing_before_finish(&f);
    assert_eq!(facts.len(), 4);
    assert_eq!(facts[0..2], facts[2..4]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_start_does_not_wait_for_a_streams_finish_report() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    end(&f, &mut call).await;
    f.streams.shutdown().await;
    let sent = f.releases();
    f.streams.recover().await.unwrap();
    assert_eq!(f.releases(), sent);
    turns().await;
    assert_eq!(f.releases(), sent + 1);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stream_billing_observe_timeout_or_refusal_keeps_finish_bounded() {
    for silent in [false, true] {
        let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
        let script = &f.peers.failure;
        if silent {
            &script.timed_out
        } else {
            &script.refused
        }
        .store(1, Ordering::SeqCst);
        let mut call = f.open().await;
        fail_billing(&f, &mut call).await;
        assert_eq!(f.releases(), usize::from(!silent));
        if silent {
            tick(100).await;
        }
        assert_eq!(assert_billing_before_finish(&f).len(), 2);
        assert_eq!(script.acknowledged.load(Ordering::SeqCst), 0);
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn served_stream_reports_success_before_finish_and_start_has_run_id() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.success.store(true, Ordering::SeqCst);
    let mut call = f.open().await;
    end(&f, &mut call).await;
    let facts: Vec<_> = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(op, _)| op == "observe")
        .map(|(_, v)| v.clone())
        .collect();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "attempt", "run_finished"]
    );
    assert_eq!(facts[0]["run_id"], "invented-stream");
    assert_eq!(
        facts[1],
        json!({"event_id":format!("{}/served", row(&f).admission.admission.id),
        "kind":"attempt", "admission_id":row(&f).admission.admission.id,
        "served_account_id":"invented-account", "credential_id":"invented-credential",
        "observed_at_ms":1000, "attempt_outcome":{"status":"served"}})
    );
    assert!(row(&f).admission_served);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn served_stream_success_timeout_or_refusal_keeps_finish_bounded() {
    for silent in [false, true] {
        let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
        f.peers.success.store(true, Ordering::SeqCst);
        if silent {
            f.peers.served.timed_out.store(1, Ordering::SeqCst);
        } else {
            f.peers.served.refused.store(1, Ordering::SeqCst);
        }
        let mut call = f.open().await;
        end(&f, &mut call).await;
        tick(100).await;
        assert_eq!(f.releases(), 1);
        assert_eq!(
            f.peers
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, v)| v["kind"] == "attempt")
                .count(),
            1
        );
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn served_stream_recovery_replays_same_success_before_finish() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.success.store(true, Ordering::SeqCst);
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    end(&f, &mut call).await;
    f.streams.shutdown().await;
    assert!(row(&f).admission_served);
    f.streams.recover().await.unwrap();
    turns().await;
    let facts: Vec<_> = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, v)| v["kind"] == "attempt" || v["kind"] == "run_finished")
        .map(|(_, v)| v.clone())
        .collect();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["attempt", "run_finished", "attempt", "run_finished"]
    );
    assert_eq!(facts[0], facts[2]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn vendor_failed_stream_sends_no_success() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.success.store(true, Ordering::SeqCst);
    let mut call = f.open().await;
    f.updates
        .send(StreamUpdate::Finished(StreamEngineReport {
            segments: vec![],
            measurements: vec![],
            failure: Some(EngineFailure::Classified {
                outcome: colliculus_engines::engine::ClassifiedOutcome::Unavailable,
                message: "invented vendor failure".into(),
                provider_code: None,
                retry_after_ms: None,
            }),
        }))
        .unwrap();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Failure(_)
    ));
    turns().await;
    assert_eq!(f.releases(), 1);
    assert!(!row(&f).admission_served);
    assert!(!f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, v)| v["kind"] == "attempt"));
    f.streams.shutdown().await;
}

async fn turns() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

async fn tick(ms: u64) {
    tokio::time::advance(Duration::from_millis(ms)).await;
    turns().await;
}

fn row(f: &Fixture) -> Record {
    f.streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap()
}

fn finishes(f: &Fixture) -> Vec<Value> {
    f.peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, value)| value["kind"] == "run_finished")
        .map(|(_, value)| value.clone())
        .collect()
}

async fn end(f: &Fixture, call: &mut StreamCall) {
    f.final_text();
    f.finish();
    let answer = tokio::time::timeout(Duration::from_millis(1), &mut call.answer)
        .await
        .expect("routing retries must not delay the stream answer")
        .unwrap()
        .unwrap();
    assert!(matches!(answer, StreamAnswer::Success(_)));
    assert_eq!(f.lane.in_use(), 0);
    turns().await;
}

#[tokio::test(start_paused = true)]
async fn stream_finish_retries_refusal_and_timeout_without_delaying_answer() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    f.peers.finish.timed_out.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    end(&f, &mut call).await;
    assert_eq!(f.releases(), 1);
    assert!(!row(&f).admission_released);
    assert!(row(&f).cleanup_pending);
    tick(99).await;
    assert_eq!(f.releases(), 1, "retry waits the configured interval");
    tick(1).await;
    assert_eq!(f.releases(), 2);
    tick(100).await;
    assert_eq!(f.releases(), 2, "timeout also waits before retrying");
    tick(100).await;
    assert!(row(&f).admission_released);
    assert!(!row(&f).cleanup_pending);
    assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
    let requests = finishes(&f);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert_eq!(
        requests[0]["event_id"],
        format!("{}/finished", row(&f).admission.admission.id)
    );
    f.streams.recover().await.unwrap();
    tick(1000).await;
    assert_eq!(f.releases(), 3);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stream_finish_expiry_marks_exhausted_and_never_retries_after_validity() {
    for expired_before_finish in [false, true] {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let f = Fixture::with_clock(clock.clone());
        f.peers.lease.store(1100, Ordering::SeqCst);
        f.peers.finish.refused.store(usize::MAX, Ordering::SeqCst);
        let mut call = f.open().await;
        if expired_before_finish {
            clock.0.store(1100, Ordering::SeqCst);
        }
        f.final_text();
        f.finish();
        (&mut call.answer).await.unwrap().unwrap();
        turns().await;
        let sent = f.releases();
        assert_eq!(sent, 1, "expiry still owes the first finish attempt");
        clock.0.store(1100, Ordering::SeqCst);
        tick(100).await;
        assert!(row(&f).admission_released);
        assert!(!row(&f).cleanup_pending);
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 0);
        f.streams.shutdown().await;
        f.streams.recover().await.unwrap();
        tick(1000).await;
        assert_eq!(f.releases(), sent, "expiry is durable across recovery");
        f.streams.shutdown().await;
    }

    for attempted in [false, true] {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let f = Fixture::with_clock(clock.clone());
        f.peers.lease.store(1100, Ordering::SeqCst);
        let _call = f.open().await;
        f.streams.shutdown().await;
        let ended = f
            .streams
            .store
            .finish_stream("direct", "invented-stream", UsageStatus::Done, None, 1100)
            .unwrap();
        if attempted {
            f.streams
                .store
                .mark_admission_release_attempted(&ended.usage.record_id)
                .unwrap();
        }
        f.peers.finish.refused.store(usize::MAX, Ordering::SeqCst);
        clock.0.store(1100, Ordering::SeqCst);
        f.streams.recover().await.unwrap();
        turns().await;
        assert!(row(&f).admission_release_attempted);
        assert!(row(&f).admission_released);
        assert_eq!(f.releases(), usize::from(!attempted));
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 0);
        f.streams.shutdown().await;
        f.streams.recover().await.unwrap();
        tick(1000).await;
        assert_eq!(f.releases(), usize::from(!attempted));
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn stream_finish_restart_resumes_retries_and_never_resends_released() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.finish.refused.store(2, Ordering::SeqCst);
    let mut call = f.open().await;
    end(&f, &mut call).await;
    assert_eq!(f.releases(), 1);
    f.streams.shutdown().await;
    assert!(row(&f).cleanup_pending);
    assert!(!row(&f).admission_released);
    f.streams.recover().await.unwrap();
    turns().await;
    assert_eq!(f.releases(), 2);
    assert!(row(&f).cleanup_pending);
    tick(100).await;
    assert_eq!(f.releases(), 3);
    assert!(row(&f).admission_released);
    assert!(!row(&f).cleanup_pending);
    let requests = finishes(&f);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
    f.streams.shutdown().await;
    f.streams.recover().await.unwrap();
    tick(1000).await;
    assert_eq!(f.releases(), 3);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stream_finish_legacy_cleared_cleanup_recovers_or_expires_without_send() {
    for expired in [false, true] {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let f = Fixture::with_clock(clock.clone());
        f.peers.lease.store(1100, Ordering::SeqCst);
        let _call = f.open().await;
        f.streams.shutdown().await;
        let ended = f
            .streams
            .store
            .finish_stream("direct", "invented-stream", UsageStatus::Done, None, 1000)
            .unwrap();
        f.streams
            .store
            .clear_cleanup(&ended.usage.record_id)
            .unwrap();
        assert!(!row(&f).cleanup_pending);
        assert!(!row(&f).admission_released);
        if expired {
            clock.0.store(1100, Ordering::SeqCst);
        }
        f.streams.recover().await.unwrap();
        turns().await;
        assert!(row(&f).admission_released);
        assert!(!row(&f).cleanup_pending);
        assert_eq!(f.releases(), usize::from(!expired));
        f.streams.shutdown().await;
        f.streams.recover().await.unwrap();
        tick(100).await;
        assert_eq!(f.releases(), usize::from(!expired));
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn stream_start_retries_without_blocking_audio_or_finish() {
    let f = Fixture::with_clock(Arc::new(TestClock(AtomicU64::new(1000))));
    f.peers.start.refused.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    turns().await;
    tokio::time::timeout(Duration::from_millis(1), f.audio(0))
        .await
        .expect("start retry must not block audio")
        .unwrap();
    assert_eq!(*f.adapter.writes.lock().unwrap(), vec![vec![0]]);
    assert_eq!(f.peers.start.acknowledged.load(Ordering::SeqCst), 0);
    tick(100).await;
    assert_eq!(f.peers.start.acknowledged.load(Ordering::SeqCst), 1);
    let starts: Vec<_> = f
        .peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, value)| value["kind"] == "admission_started")
        .map(|(_, value)| value.clone())
        .collect();
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[0], starts[1]);
    assert_eq!(
        starts[0]["event_id"],
        format!("{}/started", row(&f).admission.admission.id)
    );
    end(&f, &mut call).await;
    assert!(row(&f).admission_released);
    f.streams.shutdown().await;

    for finish_first in [false, true] {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let f = Fixture::with_clock(clock.clone());
        f.peers.admission_valid_until.store(1100, Ordering::SeqCst);
        f.peers.start.timed_out.store(usize::MAX, Ordering::SeqCst);
        let mut call = f.open().await;
        turns().await;
        tokio::time::timeout(Duration::from_millis(1), f.audio(0))
            .await
            .expect("a pending start must not block audio")
            .unwrap();
        if finish_first {
            end(&f, &mut call).await;
        } else {
            clock.0.store(1100, Ordering::SeqCst);
        }
        tick(1000).await;
        assert_eq!(
            f.peers
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, request)| request["kind"] == "admission_started")
                .count(),
            1,
            "neither expiry nor an acknowledged finish permits another start send"
        );
        assert_eq!(f.peers.start.acknowledged.load(Ordering::SeqCst), 0);
        if !finish_first {
            end(&f, &mut call).await;
        }
        f.streams.shutdown().await;
    }
}

/// Routing can't tell yet whether we may report; `retry_after_s` is optional.
fn later(retry_after_s: Option<u64>) -> Refusal {
    crate::realtime::observations::fake::refused_by_routing(
        "account_selection_unavailable",
        retry_after_s.map_or(json!({}), |seconds| json!({"retry_after_s":seconds})),
    )
}

fn never() -> Refusal {
    crate::realtime::observations::fake::refused_by_routing("account_not_authorized", json!({}))
}

fn observed(f: &Fixture) -> Vec<Value> {
    let calls = f.peers.calls.lock().unwrap();
    let observed = calls.iter().filter(|(op, _)| op == "observe");
    observed.map(|(_, value)| value.clone()).collect()
}

fn kinds(f: &Fixture) -> Vec<String> {
    let observed = observed(f);
    let kinds = observed.iter().map(|value| value["kind"].as_str().unwrap());
    kinds.map(str::to_owned).collect()
}

async fn pass(clock: &TestClock, ms: u64) {
    clock.0.fetch_add(ms, Ordering::SeqCst);
    tick(ms).await;
}

#[tokio::test(start_paused = true)]
async fn reports_routing_cannot_take_yet_are_kept_and_arrive_in_order_once() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers.success.store(true, Ordering::SeqCst);
    f.peers
        .start
        .answers
        .lock()
        .unwrap()
        .push_back(later(Some(2)));
    f.peers
        .served
        .answers
        .lock()
        .unwrap()
        .push_back(later(None));
    f.peers
        .finish
        .answers
        .lock()
        .unwrap()
        .push_back(later(Some(1)));
    let mut call = f.open().await;
    turns().await;
    // The stream ends, with its answer, before routing takes the start.
    end(&f, &mut call).await;
    pass(&clock, 1_999).await;
    assert_eq!(
        kinds(&f),
        ["admission_started"],
        "routing named two seconds"
    );
    assert!(!row(&f).admission_release_attempted);
    pass(&clock, 1).await;
    assert_eq!(
        kinds(&f)[1..],
        ["admission_started", "attempt"],
        "the finish waits for the success report too"
    );
    pass(&clock, 99).await;
    assert_eq!(
        observed(&f).len(),
        3,
        "without a hint the usual wait applies"
    );
    pass(&clock, 1).await;
    assert_eq!(kinds(&f)[3..], ["attempt", "run_finished"]);
    pass(&clock, 999).await;
    assert_eq!(observed(&f).len(), 5);
    pass(&clock, 1).await;
    let sent = observed(&f);
    assert_eq!(sent.len(), 6, "what routing took is not sent again");
    for (refused, taken) in [(0, 1), (2, 3), (4, 5)] {
        assert_eq!(sent[refused], sent[taken], "one event id, one body");
    }
    for script in [&f.peers.start, &f.peers.served, &f.peers.finish] {
        assert_eq!(script.acknowledged.load(Ordering::SeqCst), 1);
    }
    assert!(row(&f).admission_released && !row(&f).cleanup_pending);
    pass(&clock, 60_000).await;
    assert_eq!(observed(&f).len(), 6);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failure_report_routing_cannot_take_yet_survives_a_lost_retry() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers
        .failure
        .answers
        .lock()
        .unwrap()
        .push_back(later(None));
    let mut call = f.open().await;
    fail_billing(&f, &mut call).await;
    f.peers.failure.timed_out.store(1, Ordering::SeqCst);
    pass(&clock, 100).await;
    assert_eq!(f.releases(), 0);
    pass(&clock, 100).await;
    pass(&clock, 100).await;
    assert_eq!(
        kinds(&f)[1..],
        [
            "credential_refused",
            "credential_refused",
            "credential_refused",
            "run_finished"
        ]
    );
    assert_eq!(f.peers.failure.acknowledged.load(Ordering::SeqCst), 1);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_final_refusal_ends_the_repeating_and_the_lease_bounds_it() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers.success.store(true, Ordering::SeqCst);
    f.peers.start.answers.lock().unwrap().push_back(never());
    *f.peers.served.answers.lock().unwrap() = [later(None), never()].into();
    f.peers.finish.answers.lock().unwrap().push_back(never());
    let mut call = f.open().await;
    turns().await;
    pass(&clock, 1_000).await;
    assert_eq!(kinds(&f), ["admission_started"]);
    end(&f, &mut call).await;
    pass(&clock, 100).await;
    assert_eq!(kinds(&f)[1..], ["attempt", "attempt", "run_finished"]);
    assert!(row(&f).admission_released);
    pass(&clock, 60_000).await;
    assert_eq!(observed(&f).len(), 4);
    f.streams.shutdown().await;

    // Routing never comes round: the finish still gets its one try.
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers.success.store(true, Ordering::SeqCst);
    f.peers.lease.store(1_250, Ordering::SeqCst);
    *f.peers.served.answers.lock().unwrap() = (0..20).map(|_| later(None)).collect();
    let mut call = f.open().await;
    end(&f, &mut call).await;
    for _ in 0..10 {
        pass(&clock, 50).await;
    }
    assert_eq!(
        kinds(&f)[1..],
        ["attempt", "attempt", "attempt", "run_finished"]
    );
    assert!(row(&f).admission_released);
    f.streams.shutdown().await;
}
