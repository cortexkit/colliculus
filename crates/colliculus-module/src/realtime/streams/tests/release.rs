use super::*;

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
