use super::*;
use crate::peers::PeerError;
use colliculus_core::routing::REPORT_WAIT_MS;
use cortexkit_role_routing::{
    account::{Account, AccountPin, AccountReason, AccountReasonCode, Admission},
    engine_measurements::{EngineIdentity, EngineInput},
    observe::{AccountObserveAnswer, Observation},
    select_engine::Kind,
    wire::reply_body,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::time::{advance, timeout};

/// The wait between renewals. Reports don't follow it.
const RETRY_MS: u64 = 20;

struct TestClock(Instant);

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
}

type WireReply = Result<Vec<u8>, PeerError>;

struct Rpc {
    method: String,
    params: Value,
    reply: oneshot::Sender<WireReply>,
}

impl Rpc {
    fn answer(self, body: &impl Serialize) {
        self.reply.send(Ok(reply_body(body).unwrap())).unwrap();
    }

    fn refuse(self, code: &str, retry_after_ms: u64) {
        let body = json!({"code": code, "detail": {"retry_after_ms": retry_after_ms}});
        self.reply.send(Err(PeerError::Refused(body))).unwrap();
    }

    fn later(self, retry_after_s: Option<u64>) {
        let body = json!({"code":"account_selection_unavailable","detail":{"retry_after_s":retry_after_s}});
        self.reply.send(Err(PeerError::Refused(body))).unwrap();
    }

    fn accepted(self) {
        self.answer(&AccountObserveAnswer {
            observation: Observation {
                id: "recorded".into(),
                duplicate: false,
                bound: true,
                effects: vec![],
            },
        });
    }
}

struct Wire(mpsc::UnboundedSender<Rpc>);

#[async_trait]
impl PeerTransport for Wire {
    async fn call(&self, method: &str, params: Value) -> WireReply {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Rpc {
                method: method.into(),
                params,
                reply,
            })
            .unwrap();
        result.await.unwrap()
    }
}

struct Harness {
    wire: Arc<Wire>,
    inbox: mpsc::UnboundedReceiver<Rpc>,
    clock: Arc<TestClock>,
}

impl Harness {
    fn new() -> Self {
        let (outbox, inbox) = mpsc::unbounded_channel();
        Self {
            wire: Arc::new(Wire(outbox)),
            inbox,
            clock: Arc::new(TestClock(Instant::now())),
        }
    }

    fn handle(&self) -> ScopedRoutingHandle {
        self.handle_offered(None)
    }

    fn handle_offered(&self, groups: Option<Vec<String>>) -> ScopedRoutingHandle {
        ScopedRoutingHandle::new(
            self.wire.clone(),
            self.clock.clone(),
            None,
            RETRY_MS,
            groups,
        )
    }

    async fn next(&mut self, method: &str) -> Rpc {
        let rpc = timeout(Duration::from_millis(1), self.inbox.recv())
            .await
            .expect("expected routing request")
            .unwrap();
        assert_eq!(rpc.method, method);
        rpc
    }

    fn no_requests(&mut self) {
        assert!(self.inbox.try_recv().is_err());
    }

    async fn grant(&mut self, handle: &ScopedRoutingHandle, id: &str, validity: u64, lease: u64) {
        let admitted = handle.enqueue_account_for(request(id)).unwrap();
        let rpc = self.next("route.account_for").await;
        assert_eq!(rpc.params["admission_id"], id);
        assert_eq!(rpc.params["decision_id"], "selection");
        assert_eq!(rpc.params["hold_wait_max_s"], 0);
        rpc.answer(&grant(id, 1, validity, lease));
        assert_eq!(admitted.await.unwrap().unwrap().admission.id, id);
    }
}

fn request(id: &str) -> AccountForRequest {
    AccountForRequest::new("example-provider", "example-model", id, id)
        .with_decision_id("selection")
}

fn grant(id: &str, generation: u64, admitted_until: u64, lease_until: u64) -> AccountForAnswer {
    AccountForAnswer::new(
        Admission {
            id: id.into(),
            state: "granted".into(),
        },
        Account {
            provider: "example-provider".into(),
            account_id: "account-a".into(),
            credential_id: "reference-a".into(),
            method: "example".into(),
        },
        AccountPin::new(
            "pin-a",
            generation,
            lease_until,
            admitted_until,
            lease_until,
            AccountMode::Admit,
        ),
        AccountReason {
            code: AccountReasonCode::Decision,
            decision_id: "selection".into(),
            policy_version: "one".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "unknown".into(),
        },
    )
}

fn finish(id: &str) -> AccountObserveRequest {
    AccountObserveRequest::new(format!("{id}/finished"), ObserveKind::RunFinished)
        .with_admission_id(id)
}

#[tokio::test(start_paused = true)]
async fn routing_other_key_installs_before_release_and_disposes_grant_after_cancel() {
    use cortexkit_role_routing::account_release::AccountReleaseAnswer;
    for cancelled in [false, true] {
        let mut h = Harness::new();
        let handle = h.handle();
        h.grant(&handle, "job", 100, 100).await;
        let task = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .replace_scoped_key(
                        Replacement {
                            current_id: "job".into(),
                            limited_keys: vec!["reference-a".into()],
                            until: Instant::now() + Duration::from_millis(80),
                            can_release: true,
                            progress: None,
                        },
                        Box::new(move |_| !cancelled),
                    )
                    .await
            }
        });
        let rpc = h.next("route.account_for").await;
        let next = rpc.params["admission_id"].as_str().unwrap().to_owned();
        assert_ne!(next, "job");
        assert_eq!(rpc.params["conversation_key"], "job");
        assert_eq!(rpc.params["decision_id"], "selection");
        assert_eq!(
            rpc.params["other_key"],
            json!({"admission_id":"job","limited_keys":["reference-a"]})
        );
        let cancelled_release = if cancelled {
            let release = handle.enqueue_release(finish("job")).unwrap();
            h.next("route.account_observe").await.accepted();
            Some(release)
        } else {
            None
        };
        let mut new_grant = grant(&next, 1, 100, 100);
        new_grant.account.credential_id = "reference-b".into();
        new_grant.pin.id = "pin-b".into();
        new_grant.pin.generation = 7;
        rpc.answer(&new_grant);
        let release = h.next("route.account_release").await;
        let unused = if cancelled { &next } else { "job" };
        assert_eq!(release.params, json!({"admission_id":unused}));
        if cancelled {
            cancelled_release.unwrap().await.unwrap();
            assert!(handle.live_admission("job").await.is_err());
        } else {
            assert_eq!(handle.live_admission("job").await.unwrap(), new_grant);
        }
        release.answer(
            &AccountReleaseAnswer::new(unused)
                .with_state("granted")
                .with_lease_ended(),
        );
        assert_eq!(
            task.await.unwrap(),
            (!cancelled).then_some(new_grant.clone())
        );
        if !cancelled {
            tick(50).await;
            let renewal = h.next("route.account_for").await;
            assert_eq!(renewal.params["mode"], "renew");
            assert_eq!(
                renewal.params["expected_pin"],
                json!({"id":"pin-b","generation":7})
            );
            assert_eq!(renewal.params["admission_id"], format!("{next}/renew/1"));
            assert!(renewal.params.get("other_key").is_none());
            let mut renewed = new_grant.clone();
            renewed.admission.id = format!("{next}/renew/1");
            renewed.pin.admission_valid_until_ms = 180;
            renewed.pin.lease_valid_until_ms = 180;
            renewal.answer(&renewed);
            assert_eq!(
                handle.live_admission("job").await.unwrap().admission.id,
                next
            );
            let done = handle.enqueue_release(finish(&next)).unwrap();
            let release = h.next("route.account_observe").await;
            assert_eq!(release.params["admission_id"], next);
            release.accepted();
            done.await.unwrap();
        }
        h.no_requests();
        handle.close().await;
    }
}

async fn tick(ms: u64) {
    advance(Duration::from_millis(ms)).await;
    tokio::task::yield_now().await;
}

async fn closed_promptly(handle: &ScopedRoutingHandle) {
    timeout(Duration::from_millis(1), handle.close())
        .await
        .expect("coordinator did not drain");
}

#[tokio::test(start_paused = true)]
async fn unanswered_admission_times_out_at_ten_seconds_without_delaying_close() {
    let mut h = Harness::new();
    let handle = h.handle();
    let mut result = handle.enqueue_account_for(request("unknown")).unwrap();
    let pending = h.next("route.account_for").await;
    tick(9_999).await;
    assert!(matches!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tick(1).await;
    assert_eq!(result.await.unwrap().unwrap_err().code, ROUTE_UNAVAILABLE);
    assert_eq!(h.clock.now_ms(), 10_000);
    assert!(!pending.reply.is_closed());
    closed_promptly(&handle).await;
    assert!(pending.reply.is_closed());
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn late_grant_is_released_once_without_joining_its_black_holed_finish() {
    let mut h = Harness::new();
    let handle = h.handle();
    let result = handle.enqueue_account_for(request("late")).unwrap();
    let pending = h.next("route.account_for").await;
    assert_eq!(result.await.unwrap().unwrap_err().code, ROUTE_UNAVAILABLE);
    pending.answer(&grant("late", 1, 10_100, 10_200));
    let finish = h.next("route.account_observe").await;
    assert_eq!(finish.params["kind"], "run_finished");
    assert_eq!(finish.params["admission_id"], "late");
    assert_eq!(finish.params["event_id"], "late/finished");
    assert_eq!(
        handle.live_admission("late").await.unwrap_err().code,
        "admission_lapsed"
    );
    closed_promptly(&handle).await;
    tick(200).await;
    assert!(finish.reply.is_closed());
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn refusing_reports_retires_them_at_pin_validity_with_stable_event_ids() {
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 5 * REPORT_WAIT_MS, 2 * REPORT_WAIT_MS + 10)
        .await;
    let started = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .account_observe(
                    AccountObserveRequest::new("job/started", ObserveKind::AdmissionStarted)
                        .with_admission_id("job"),
                )
                .await
        }
    });
    let first = h.next("route.account_observe").await;
    assert_eq!(first.params["event_id"], "job/started");
    first.refuse("not_applied", 100);
    assert!(started.await.unwrap().is_err());
    let mut released = handle.enqueue_release(finish("job")).unwrap();
    h.next("route.account_observe")
        .await
        .refuse("not_applied", 100);
    let closing = tokio::spawn({
        let handle = handle.clone();
        async move { handle.close().await }
    });
    for _ in 0..2 {
        tick(REPORT_WAIT_MS).await;
        let mut ids = Vec::new();
        for _ in 0..2 {
            let rpc = h.next("route.account_observe").await;
            ids.push(rpc.params["event_id"].as_str().unwrap().to_string());
            rpc.refuse("not_applied", 100);
        }
        ids.sort();
        assert_eq!(ids, ["job/finished", "job/started"]);
    }
    tick(9).await;
    assert!(!closing.is_finished());
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tick(1).await;
    timeout(Duration::from_millis(1), closing)
        .await
        .unwrap()
        .unwrap();
    released.await.unwrap();
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn black_holed_finish_retries_bounded_attempts_and_retires_at_validity() {
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 2 * REPORT_WAIT_MS + 5, 4 * REPORT_WAIT_MS)
        .await;
    let mut released = handle.enqueue_release(finish("job")).unwrap();
    let first = h.next("route.account_observe").await;
    assert_eq!(first.params["event_id"], "job/finished");
    let closing = tokio::spawn({
        let handle = handle.clone();
        async move { handle.close().await }
    });
    tick(REPORT_WAIT_MS).await;
    let second = h.next("route.account_observe").await;
    assert!(first.reply.is_closed());
    assert_eq!(second.params, first.params);
    tick(REPORT_WAIT_MS).await;
    let third = h.next("route.account_observe").await;
    assert!(second.reply.is_closed());
    assert_eq!(third.params, first.params);
    assert!(!closing.is_finished());
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tick(5).await;
    timeout(Duration::from_millis(1), closing)
        .await
        .unwrap()
        .unwrap();
    released.await.unwrap();
    assert!(third.reply.is_closed());
    tick(REPORT_WAIT_MS).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn closing_one_call_does_not_close_the_other_call_on_the_same_route() {
    let mut h = Harness::new();
    let left = h.handle();
    let right = h.handle();
    h.grant(&left, "left", 200, 300).await;
    h.grant(&right, "right", 200, 300).await;
    assert!(left.live_admission("right").await.is_err());
    let release = left.enqueue_release(finish("left")).unwrap();
    let rpc = h.next("route.account_observe").await;
    assert_eq!(rpc.params["admission_id"], "left");
    let closing = tokio::spawn({
        let left = left.clone();
        async move { left.close().await }
    });
    tokio::task::yield_now().await;
    assert!(!closing.is_finished());
    rpc.accepted();
    release.await.unwrap();
    timeout(Duration::from_millis(1), closing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        right.live_admission("right").await.unwrap().admission.id,
        "right"
    );
    h.grant(&right, "another", 200, 300).await;
    for id in ["right", "another"] {
        // A dropped waiter does not withdraw the lane's release.
        drop(right.enqueue_release(finish(id)).unwrap());
        let rpc = h.next("route.account_observe").await;
        assert_eq!(rpc.params["admission_id"], id);
        rpc.accepted();
    }
    closed_promptly(&right).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn speed_sample_drains_at_its_bound_without_describing_or_retrying() {
    let mut h = Harness::new();
    let handle = h.handle();
    let sample = tokio::spawn({
        let handle = handle.clone();
        async move {
            let request = EngineReportRequest::new(
                "selection",
                Kind::Image,
                EngineIdentity::new("example-provider", "example-model"),
                "done",
                EngineInput::default(),
                10,
            );
            handle.engine_report(request).await
        }
    });
    let rpc = h.next("route.engine_report").await;
    assert_eq!(rpc.params["decision_id"], "selection");
    let closing = tokio::spawn({
        let handle = handle.clone();
        async move { handle.close().await }
    });
    tick(REPORT_WAIT_MS - 1).await;
    assert!(!closing.is_finished());
    tick(1).await;
    assert!(sample.await.unwrap().is_err());
    timeout(Duration::from_millis(1), closing)
        .await
        .unwrap()
        .unwrap();
    assert!(rpc.reply.is_closed());
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn renewal_after_start_uses_the_lease_midpoint_and_preserves_the_admission_id() {
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 40, 100).await;
    let started = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .account_observe(
                    AccountObserveRequest::new("job/started", ObserveKind::AdmissionStarted)
                        .with_admission_id("job"),
                )
                .await
        }
    });
    h.next("route.account_observe").await.accepted();
    assert!(started.await.unwrap().is_ok());
    tick(49).await;
    h.no_requests();
    tick(1).await;
    let rpc = h.next("route.account_for").await;
    assert_eq!(rpc.params["admission_id"], "job/renew/1");
    assert_eq!(rpc.params["mode"], "renew");
    assert_eq!(
        rpc.params["expected_pin"],
        json!({"id":"pin-a", "generation":1})
    );
    assert!(rpc.params.get("decision_id").is_none());
    rpc.answer(&grant("job/renew/1", 2, 55, 180));
    tokio::task::yield_now().await;
    let renewed = handle.live_admission("job").await.unwrap();
    assert_eq!(renewed.admission.id, "job");
    assert_eq!(renewed.pin.generation, 2);
    let released = handle.enqueue_release(finish("job")).unwrap();
    h.next("route.account_observe").await.accepted();
    released.await.unwrap();
    closed_promptly(&handle).await;
}

#[tokio::test(start_paused = true)]
async fn admission_tags_routing_refusals_without_erasing_the_retry_hint() {
    let mut h = Harness::new();
    let handle = h.handle();
    let admit = handle.enqueue_account_for(request("job")).unwrap();
    h.next("route.account_for")
        .await
        .refuse("admission_lapsed", 321);
    let refusal = admit.await.unwrap().unwrap_err();
    assert_eq!(refusal.code, ROUTE_UNAVAILABLE);
    assert_eq!(refusal.detail.members["routing_code"], "admission_lapsed");
    assert_eq!(refusal.detail.retry_after_ms, Some(321));
    closed_promptly(&handle).await;
    h.no_requests();
}

struct Work {
    failure: mpsc::UnboundedSender<(String, cortexkit_role_media::errors::Failure)>,
    state: colliculus_core::routing::AdmissionState,
}

#[async_trait]
impl AdmissionWork for Work {
    async fn admission_state(
        &self,
        _: &str,
    ) -> Result<colliculus_core::routing::AdmissionState, Refusal> {
        Ok(self.state)
    }

    async fn fail_admission(
        &self,
        id: &str,
        failure: cortexkit_role_media::errors::Failure,
    ) -> Result<(), Refusal> {
        self.failure.send((id.into(), failure)).unwrap();
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn unanswered_renewal_lapses_the_job_and_cannot_reopen_the_admission() {
    let mut h = Harness::new();
    let (failure, mut failed) = mpsc::unbounded_channel();
    let work: Arc<dyn AdmissionWork> = Arc::new(Work {
        failure,
        state: colliculus_core::routing::AdmissionState::Queued,
    });
    let handle = ScopedRoutingHandle::new(
        h.wire.clone(),
        h.clock.clone(),
        Some(Arc::downgrade(&work)),
        RETRY_MS,
        None,
    );
    h.grant(&handle, "job", 30, 50).await;
    tick(15).await;
    let renewal = h.next("route.account_for").await;
    assert_eq!(renewal.params["mode"], "renew");
    tick(15).await;
    let (id, failure) = timeout(Duration::from_millis(1), failed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id, "job");
    assert_eq!(failure.code, "admission_lapsed");
    assert!(renewal.reply.is_closed());
    assert_eq!(
        handle.live_admission("job").await.unwrap_err().code,
        "admission_lapsed"
    );
    handle
        .enqueue_release(finish("job"))
        .unwrap()
        .await
        .unwrap();
    closed_promptly(&handle).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn routing_releases_a_lapsed_grant_with_no_job_and_no_lapse_callback() {
    let mut h = Harness::new();
    let (failure, mut failed) = mpsc::unbounded_channel();
    let work: Arc<dyn AdmissionWork> = Arc::new(Work {
        failure,
        state: colliculus_core::routing::AdmissionState::Missing,
    });
    let handle = ScopedRoutingHandle::new(
        h.wire.clone(),
        h.clock.clone(),
        Some(Arc::downgrade(&work)),
        RETRY_MS,
        None,
    );
    h.grant(&handle, "job", 30, 50).await;
    tick(15).await;
    let renewal = h.next("route.account_for").await;
    assert_eq!(renewal.params["admission_id"], "job/renew/1");
    tick(15).await;
    let release = h.next("route.account_observe").await;
    assert_eq!(release.params["admission_id"], "job");
    assert_eq!(release.params["event_id"], "job/finished");
    assert!(failed.try_recv().is_err());
    assert_eq!(
        handle.live_admission("job").await.unwrap_err().code,
        "admission_lapsed"
    );
    let returned = handle.enqueue_release(finish("job")).unwrap();
    release.accepted();
    returned.await.unwrap();
    closed_promptly(&handle).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn dropping_the_last_handle_does_not_keep_an_unused_pin_alive() {
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 100, 200).await;
    let mut closed = handle.closed.clone();
    drop(handle);
    tokio::task::yield_now().await;
    tick(50).await;
    h.no_requests();
    assert!(!*closed.borrow());
    tick(50).await;
    timeout(Duration::from_millis(1), closed.wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn a_finish_waits_for_the_reports_that_routing_cannot_take_yet() {
    let observe = |handle: &ScopedRoutingHandle, suffix: &str, kind| {
        let handle = handle.clone();
        let report =
            AccountObserveRequest::new(format!("job/{suffix}"), kind).with_admission_id("job");
        tokio::spawn(async move { handle.account_observe(report).await })
    };
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 4 * REPORT_WAIT_MS, 4 * REPORT_WAIT_MS)
        .await;
    let started = observe(&handle, "started", ObserveKind::AdmissionStarted);
    h.next("route.account_observe").await.later(Some(1));
    assert!(started.await.unwrap().is_err());
    // The job goes on at once, and so does its end.
    let failed = observe(&handle, "backoff", ObserveKind::TransientBackoff);
    assert_eq!(
        failed.await.unwrap().unwrap(),
        ObserveDelivery::Published { duplicate: false }
    );
    let released = handle.enqueue_release(finish("job")).unwrap();
    tick(999).await;
    h.no_requests();
    tick(1).await;
    for (event, answer) in [
        ("job/started", "taken"),
        ("job/backoff", "later"),
        ("job/backoff", "lost"),
        ("job/backoff", "taken"),
        ("job/finished", "taken"),
    ] {
        let rpc = h.next("route.account_observe").await;
        assert_eq!(rpc.params["event_id"], event);
        h.no_requests();
        match answer {
            "later" => rpc.later(None),
            "lost" => rpc.reply.send(Err(PeerError::Unavailable)).unwrap(),
            _ => {
                rpc.accepted();
                continue;
            }
        }
        tick(REPORT_WAIT_MS).await;
    }
    released.await.unwrap();
    closed_promptly(&handle).await;
    h.no_requests();

    // The pin expires first: the finish still gets its one try.
    let mut h = Harness::new();
    let handle = h.handle();
    h.grant(&handle, "job", 100, 100).await;
    let started = observe(&handle, "started", ObserveKind::AdmissionStarted);
    h.next("route.account_observe").await.later(Some(60));
    assert!(started.await.unwrap().is_err());
    let released = handle.enqueue_release(finish("job")).unwrap();
    tick(99).await;
    h.no_requests();
    tick(1).await;
    let rpc = h.next("route.account_observe").await;
    assert_eq!(rpc.params["event_id"], "job/finished");
    rpc.accepted();
    released.await.unwrap();
    closed_promptly(&handle).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn a_renewal_that_names_another_account_or_key_leaves_the_old_pin() {
    let changes: [fn(&mut AccountForAnswer); 2] = [
        |answer| answer.account.account_id = "account-b".into(),
        |answer| answer.account.credential_id = "reference-b".into(),
    ];
    for change in changes {
        let mut h = Harness::new();
        let handle = h.handle();
        h.grant(&handle, "job", 200, 200).await;
        let held = handle.live_admission("job").await.unwrap();
        tick(100).await;
        let mut other = grant("job/renew/1", 2, 400, 400);
        change(&mut other);
        h.next("route.account_for").await.answer(&other);
        tokio::task::yield_now().await;
        assert_eq!(handle.live_admission("job").await.unwrap(), held);

        // The next try uses a new number and still expects the old pin.
        tick(RETRY_MS).await;
        let renewal = h.next("route.account_for").await;
        assert_eq!(renewal.params["admission_id"], "job/renew/2");
        assert_eq!(
            renewal.params["expected_pin"],
            json!({"id":"pin-a", "generation":1})
        );
        renewal.answer(&grant("job/renew/2", 2, 400, 400));
        tokio::task::yield_now().await;
        let renewed = handle.live_admission("job").await.unwrap();
        assert_eq!(renewed.pin.generation, 2);
        assert_eq!(renewed.account, held.account);
        let released = handle.enqueue_release(finish("job")).unwrap();
        h.next("route.account_observe").await.accepted();
        released.await.unwrap();
        closed_promptly(&handle).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_served_job_is_reported_before_its_finish_only_when_the_route_offers_it() {
    for (groups, reported) in [
        (Some(vec!["account_observe_success".to_owned()]), true),
        (Some(vec![]), false),
        (None, false),
    ] {
        let mut h = Harness::new();
        let handle = h.handle_offered(groups);
        h.grant(&handle, "job", 200, 200).await;
        handle.mark_served("job").await.unwrap();
        let released = handle.enqueue_release(finish("job")).unwrap();
        if reported {
            let served = h.next("route.account_observe").await;
            assert_eq!(served.params["event_id"], "job/served");
            assert_eq!(served.params["served_account_id"], "account-a");
            h.no_requests();
            served.accepted();
        }
        let finished = h.next("route.account_observe").await;
        assert_eq!(finished.params["event_id"], "job/finished");
        finished.accepted();
        released.await.unwrap();
        closed_promptly(&handle).await;
        h.no_requests();
    }
}

/// The owner of a job that its provider has accepted.
struct AcceptedWork;

#[async_trait]
impl AdmissionWork for AcceptedWork {
    async fn admission_state(
        &self,
        _: &str,
    ) -> Result<colliculus_core::routing::AdmissionState, Refusal> {
        Ok(colliculus_core::routing::AdmissionState::Accepted)
    }

    async fn fail_admission(
        &self,
        _: &str,
        _: cortexkit_role_media::errors::Failure,
    ) -> Result<(), Refusal> {
        Ok(())
    }
}

/// Reports a refused key and then the end of the job, and nothing else.
async fn last_reports(h: &mut Harness, handle: &ScopedRoutingHandle) {
    let refused = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .account_observe(
                    AccountObserveRequest::new("job/refused", ObserveKind::CredentialRefused)
                        .with_admission_id("job"),
                )
                .await
        }
    });
    let report = h.next("route.account_observe").await;
    assert_eq!(report.params["kind"], "credential_refused");
    assert_eq!(report.params["admission_id"], "job");
    report.accepted();
    assert!(refused.await.unwrap().is_ok());
    let released = handle.enqueue_release(finish("job")).unwrap();
    let report = h.next("route.account_observe").await;
    assert_eq!(report.params["event_id"], "job/finished");
    report.accepted();
    released.await.unwrap();
    closed_promptly(handle).await;
    h.no_requests();
}

#[tokio::test(start_paused = true)]
async fn an_accepted_job_outlives_its_permission_and_its_reports_still_go_out() {
    let mut h = Harness::new();
    let work: Arc<dyn AdmissionWork> = Arc::new(AcceptedWork);
    let handle = ScopedRoutingHandle::new(
        h.wire.clone(),
        h.clock.clone(),
        Some(Arc::downgrade(&work)),
        RETRY_MS,
        None,
    );
    h.grant(&handle, "job", 30, 50).await;
    tick(15).await;
    h.next("route.account_for").await.refuse("account_hold", 0);
    tick(1_000).await;
    while let Ok(renewal) = h.inbox.try_recv() {
        assert_eq!(renewal.method, "route.account_for");
    }
    tick(60_000).await;
    h.no_requests();
    assert_eq!(
        handle.live_admission("job").await.unwrap_err().code,
        "admission_lapsed"
    );
    last_reports(&mut h, &handle).await;
}

#[tokio::test(start_paused = true)]
async fn a_job_from_an_earlier_process_only_reports_and_never_asks_for_a_permission() {
    let mut h = Harness::new();
    let handle = ScopedRoutingHandle::for_accepted_job(
        h.wire.clone(),
        h.clock.clone(),
        "job",
        "example-model",
        // It ran out long ago.
        grant("job", 1, 0, 0),
    );
    tick(60_000).await;
    h.no_requests();
    last_reports(&mut h, &handle).await;
}
