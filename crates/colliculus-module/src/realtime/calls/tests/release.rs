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

fn assert_billing_before_finish(f: &Fixture) -> Vec<Value> {
    let facts: Vec<_> = f
        .peers
        .observations
        .lock()
        .unwrap()
        .iter()
        .filter(|v| v["kind"] != "admission_started")
        .cloned()
        .collect();
    let admission = f.peers.admissions.lock().unwrap()[0]["admission_id"].clone();
    for pair in facts.chunks(2) {
        assert_eq!(
            pair[0],
            json!({
                "event_id": format!("{}/credential_refused", admission.as_str().unwrap()),
                "kind": "credential_refused", "admission_id": admission,
                "observed_at_ms": 1000, "provider_code": BILLING_CODE,
            })
        );
        assert_eq!(pair[1]["kind"], "run_finished");
        assert_eq!(pair[1]["admission_id"], admission);
    }
    facts
}

async fn mint_billing(f: &Fixture) -> Refusal {
    *f.adapter.mint_failure.lock().unwrap() = Some(billing());
    f.calls
        .token("reader", f.request(), &f.lane)
        .await
        .unwrap_err()
}

#[tokio::test(start_paused = true)]
async fn mint_billing_reports_before_finish() {
    let f = Fixture::new();
    assert_eq!(mint_billing(&f).await.code, "vendor_billing");
    turns().await;
    assert_eq!(assert_billing_before_finish(&f).len(), 2);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn mint_billing_observe_timeout_or_refusal_keeps_finish_bounded() {
    for silent in [false, true] {
        let f = Fixture::new();
        let script = &f.peers.failure;
        if silent {
            &script.timed_out
        } else {
            &script.refused
        }
        .store(1, Ordering::SeqCst);
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(150), mint_billing(&f))
                .await
                .expect("finish must not wait for the vendor timeout")
                .code,
            "vendor_billing"
        );
        turns().await;
        assert_eq!(assert_billing_before_finish(&f).len(), 2);
        assert_eq!(script.acknowledged.load(Ordering::SeqCst), 0);
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn attached_call_billing_reports_before_finish_and_replays_on_recovery() {
    let f = Fixture::new();
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    f.attach().await;
    f.updates
        .send(CallUpdate::Finished(Some(billing())))
        .unwrap();
    turns().await;
    f.calls.shutdown().await;
    assert_eq!(assert_billing_before_finish(&f).len(), 2);
    f.calls.recover().await.unwrap();
    turns().await;
    let facts = assert_billing_before_finish(&f);
    assert_eq!(facts.len(), 4);
    assert_eq!(facts[0..2], facts[2..4]);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn attached_call_billing_observe_timeout_or_refusal_keeps_finish_bounded() {
    for silent in [false, true] {
        let f = Fixture::new();
        let script = &f.peers.failure;
        if silent {
            &script.timed_out
        } else {
            &script.refused
        }
        .store(1, Ordering::SeqCst);
        f.attach().await;
        f.updates
            .send(CallUpdate::Finished(Some(billing())))
            .unwrap();
        turns().await;
        assert_eq!(f.releases(), usize::from(!silent));
        if silent {
            tick(100).await;
        }
        assert_eq!(assert_billing_before_finish(&f).len(), 2);
        assert_eq!(script.acknowledged.load(Ordering::SeqCst), 0);
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn served_call_reports_success_before_finish_and_start_has_run_id() {
    let f = Fixture::new();
    f.peers.success.store(true, Ordering::SeqCst);
    f.attach().await;
    end(&f).await;
    let facts = f.peers.observations.lock().unwrap().clone();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "attempt", "run_finished"]
    );
    assert_eq!(facts[0]["run_id"], "invented-call");
    assert_eq!(
        facts[1],
        json!({"event_id":format!("{}/served", f.row().admission.admission.id),
        "kind":"attempt", "admission_id":f.row().admission.admission.id,
        "served_account_id":"invented-account", "credential_id":"invented-credential",
        "observed_at_ms":1000, "attempt_outcome":{"status":"served"}})
    );
    assert!(f.row().admission_served);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn vendor_failed_call_sends_no_success() {
    let f = Fixture::new();
    f.peers.success.store(true, Ordering::SeqCst);
    f.attach().await;
    f.updates
        .send(CallUpdate::Finished(Some(EngineFailure::Classified {
            outcome: colliculus_engines::engine::ClassifiedOutcome::Unavailable,
            message: "invented vendor failure".into(),
            provider_code: None,
            retry_after_ms: None,
        })))
        .unwrap();
    turns().await;
    assert_eq!(f.releases(), 1);
    assert!(!f.row().admission_served);
    assert!(!f
        .peers
        .observations
        .lock()
        .unwrap()
        .iter()
        .any(|v| v["kind"] == "attempt"));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn unused_lapsed_key_sends_no_observations() {
    let f = Fixture::new();
    f.peers.success.store(true, Ordering::SeqCst);
    let _unused = f.mint().await;
    f.set(1_000_000);
    f.calls.settled();
    tick(1000).await;
    assert!(f.peers.observations.lock().unwrap().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn served_call_success_timeout_or_refusal_keeps_finish_bounded() {
    for silent in [false, true] {
        let f = Fixture::new();
        f.peers.success.store(true, Ordering::SeqCst);
        if silent {
            f.peers.served.timed_out.store(1, Ordering::SeqCst);
        } else {
            f.peers.served.refused.store(1, Ordering::SeqCst);
        }
        f.attach().await;
        end(&f).await;
        tick(100).await;
        assert_eq!(f.releases(), 1);
        assert_eq!(
            f.peers
                .observations
                .lock()
                .unwrap()
                .iter()
                .filter(|v| v["kind"] == "attempt")
                .count(),
            1
        );
        f.calls.shutdown().await;
    }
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

fn finishes(f: &Fixture) -> Vec<Value> {
    f.peers
        .observations
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["kind"] == "run_finished")
        .cloned()
        .collect()
}

async fn end(f: &Fixture) {
    tokio::time::timeout(Duration::from_millis(1), f.calls.ended("reader", f.end()))
        .await
        .expect("routing retries must not delay the phone answer")
        .unwrap();
    assert_eq!(f.lane.in_use(), 0);
    turns().await;
    assert_eq!(f.adapter.hangups.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn call_finish_retries_refusal_and_timeout_without_delaying_answer() {
    let f = Fixture::new();
    f.attach().await;
    f.peers.finish.refused.store(1, Ordering::SeqCst);
    f.peers.finish.timed_out.store(1, Ordering::SeqCst);
    end(&f).await;
    assert_eq!(f.releases(), 1);
    assert!(!f.row().admission_released);
    assert!(f.row().cleanup_pending);
    tick(99).await;
    assert_eq!(f.releases(), 1);
    tick(1).await;
    assert_eq!(f.releases(), 2);
    tick(100).await;
    assert_eq!(f.releases(), 2);
    tick(100).await;
    assert!(f.row().admission_released);
    assert!(!f.row().cleanup_pending);
    assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
    let requests = finishes(&f);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert_eq!(
        requests[0]["event_id"],
        format!("{}/finished", f.row().admission.admission.id)
    );
    f.calls.recover().await.unwrap();
    f.calls.settled();
    tick(1000).await;
    assert_eq!(f.releases(), 3);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn call_finish_expiry_marks_exhausted_and_never_retries_after_validity() {
    for expired_before_finish in [false, true] {
        let f = Fixture::new();
        f.peers.lease.store(1100, Ordering::SeqCst);
        f.attach().await;
        f.peers.finish.refused.store(usize::MAX, Ordering::SeqCst);
        if expired_before_finish {
            f.peers.now.0.store(1100, Ordering::SeqCst);
        }
        end(&f).await;
        let sent = f.releases();
        assert_eq!(sent, 1, "expiry still owes the first finish attempt");
        f.peers.now.0.store(1100, Ordering::SeqCst);
        tick(100).await;
        assert!(f.row().admission_released);
        assert!(!f.row().cleanup_pending);
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 0);
        f.calls.shutdown().await;
        f.calls.recover().await.unwrap();
        f.calls.settled();
        tick(1000).await;
        assert_eq!(f.releases(), sent);
        f.calls.shutdown().await;
    }

    for attempted in [false, true] {
        let f = Fixture::new();
        f.peers.lease.store(1100, Ordering::SeqCst);
        f.attach().await;
        f.calls.shutdown().await;
        f.calls
            .store
            .end_call("reader", "invented-call", 1100)
            .unwrap();
        if attempted {
            f.calls
                .store
                .mark_admission_release_attempted(&f.row().usage.record_id)
                .unwrap();
        }
        f.peers.finish.refused.store(usize::MAX, Ordering::SeqCst);
        f.peers.now.0.store(1100, Ordering::SeqCst);
        f.calls.recover().await.unwrap();
        f.calls.settled();
        turns().await;
        assert!(f.row().admission_release_attempted);
        assert!(f.row().admission_released);
        assert_eq!(f.releases(), usize::from(!attempted));
        assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 0);
        f.calls.shutdown().await;
        f.calls.recover().await.unwrap();
        f.calls.settled();
        tick(1000).await;
        assert_eq!(f.releases(), usize::from(!attempted));
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn call_finish_restart_resumes_retries_and_never_resends_released() {
    let f = Fixture::new();
    f.attach().await;
    f.peers.finish.refused.store(2, Ordering::SeqCst);
    end(&f).await;
    assert_eq!(f.releases(), 1);
    f.calls.shutdown().await;
    assert!(f.row().cleanup_pending);
    assert!(!f.row().admission_released);
    f.calls.recover().await.unwrap();
    f.calls.settled();
    turns().await;
    assert_eq!(f.releases(), 2);
    assert!(f.row().cleanup_pending);
    tick(100).await;
    assert_eq!(f.releases(), 3);
    assert!(f.row().admission_released);
    assert!(!f.row().cleanup_pending);
    let requests = finishes(&f);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert_eq!(f.peers.finish.acknowledged.load(Ordering::SeqCst), 1);
    f.calls.shutdown().await;
    f.calls.recover().await.unwrap();
    f.calls.settled();
    tick(1000).await;
    assert_eq!(f.releases(), 3);
    f.calls.shutdown().await;
}
