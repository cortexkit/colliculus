use super::ObserveDelivery as AccountObserveAnswer;
use super::*;
use crate::{
    clock::Clock,
    jobs::{JobService, Jobs, LaneOptions},
    objects::Objects,
    store::Store,
};
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    errors::{routing_refusal_class, Failure, RefusalClass, RefusalDetail},
    jobs::{ImageInput, JobInput, StatusAnswer, StatusRequest, SubmitRequest},
};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use cortexkit_role_routing::{account::AccountMode, observe::ObserveKind};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

struct PeerClock(RecordingRoutingPeer);
impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

#[derive(Default)]
struct Peer {
    recording: RecordingRoutingPeer,
    silent_for: AtomicBool,
    unavailable_for: AtomicBool,
    silent_finish: AtomicBool,
    slow_finish: AtomicBool,
    silent_start: AtomicBool,
    refused_start: Mutex<Option<Value>>,
    success: AtomicBool,
    /// Every first admission is answered 20 ms late.
    slow_for: AtomicBool,
    admission_answer: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    finish_answer: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    granted: Mutex<Option<Value>>,
    /// Answers renewals with the last grant, but with this value at this place.
    other_renewal: Mutex<Option<(&'static str, &'static str)>>,
    releases: Mutex<Vec<String>>,
}

fn peer_error(body: Option<Value>) -> Refusal {
    if let Some(body) = body {
        let code = body["code"].as_str().unwrap();
        let mut detail = RefusalDetail::new(routing_refusal_class(code));
        detail.members.insert("routing_code".into(), json!(code));
        if let Some(members) = body["detail"].as_object() {
            detail.members.extend(
                members
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone())),
            );
        }
        Refusal::new("routing_refused".into(), "fixture refusal".into(), detail)
    } else {
        Refusal::new(
            "routing_unavailable".into(),
            "fixture transport".into(),
            RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
        )
    }
}

#[async_trait]
impl RoutingService for Peer {
    fn supports_account_observe_success(&self) -> bool {
        self.success.load(Ordering::Acquire)
    }
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        if request.mode() == AccountMode::Renew {
            if let Some((place, value)) = *self.other_renewal.lock().unwrap() {
                let mut answer = self.granted.lock().unwrap().clone().unwrap();
                *answer.pointer_mut(place).unwrap() = json!(value);
                return Ok(serde_json::from_value(answer).unwrap());
            }
        } else if self.slow_for.load(Ordering::Acquire) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let result = self
            .recording
            .call("route.account_for", serde_json::to_value(&request).unwrap());
        let held = self.admission_answer.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        if self.silent_for.load(Ordering::Acquire) {
            return std::future::pending().await;
        }
        if self.unavailable_for.load(Ordering::Acquire) {
            return Err(peer_error(None));
        }
        let mut answer = result.map_err(|error| peer_error(error.refusal))?;
        if request.other_key.is_some() {
            answer["account"]["credential_id"] = json!("second-reference");
        }
        *self.granted.lock().unwrap() = Some(answer.clone());
        Ok(serde_json::from_value(answer).unwrap())
    }
    async fn account_release(
        &self,
        request: cortexkit_role_routing::account_release::AccountReleaseRequest,
    ) -> Result<(), Refusal> {
        self.releases.lock().unwrap().push(request.admission_id);
        Ok(())
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        let silent = match request.kind {
            ObserveKind::RunFinished => self.silent_finish.load(Ordering::Acquire),
            ObserveKind::AdmissionStarted => self.silent_start.load(Ordering::Acquire),
            _ => false,
        };
        let starts = request.kind == ObserveKind::AdmissionStarted;
        let answer = self
            .recording
            .call(
                "route.account_observe",
                serde_json::to_value(&request).unwrap(),
            )
            .map_err(|error| peer_error(error.refusal))?;
        if silent {
            return std::future::pending().await;
        }
        if starts {
            if let Some(refusal) = self.refused_start.lock().unwrap().take() {
                return Err(peer_error(Some(refusal)));
            }
        }
        if request.kind == ObserveKind::RunFinished {
            let held = self.finish_answer.lock().unwrap().take();
            if let Some(held) = held {
                held.await.unwrap();
            }
        }
        if self.slow_finish.load(Ordering::Acquire) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok(serde_json::from_value(answer).unwrap())
    }
}

#[tokio::test]
async fn routing_other_key_survives_restart_in_both_job_and_routing_store() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    let old = f.routing.live_admission(&id).await.unwrap();
    let first_refusal = Failure::new(
        "spend_limit_reached".into(),
        RefusalClass::Transient,
        "first refusal".into(),
    );
    let limited_keys = vec![old.account.credential_id];
    let deadline_ms = f.clock.now_ms() + 5_000;
    let replacement = other_key::Replacement {
        current_id: old.admission.id.clone(),
        limited_keys: limited_keys.clone(),
        until: tokio::time::Instant::now() + ADMISSION_ANSWER,
        can_release: true,
        progress: Some(Box::new(other_key::JobSearch {
            first_refusal: first_refusal.clone(),
            limited_keys: limited_keys.clone(),
            deadline_ms,
        })),
    };
    let next = f.routing.replace_job_key(replacement).await.unwrap();
    assert_eq!(next.account.credential_id, "second-reference");
    assert_eq!(*f.peer.releases.lock().unwrap(), [old.admission.id]);
    f.restart().await;
    assert_eq!(f.routing.live_admission(&id).await.unwrap(), next);
    let resumed = f.routing.job_key_search(&next.admission.id).await.unwrap();
    assert_eq!(resumed.first_refusal, first_refusal);
    assert_eq!(resumed.limited_keys, limited_keys);
    assert_eq!(resumed.deadline_ms, deadline_ms);
    let persisted = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT admission FROM jobs WHERE id=?1", [&id], |row| {
            row.get::<_, String>(0)
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<AccountForAnswer>(&persisted).unwrap(),
        next
    );
    assert_eq!(f.peer.releases.lock().unwrap().len(), 1);
}

struct Fixture {
    store: Arc<Mutex<Store>>,
    peer: Arc<Peer>,
    clock: Arc<PeerClock>,
    routing: Arc<Routing>,
    jobs: Arc<Jobs>,
    retry: u64,
}
impl Fixture {
    fn new(retry: u64) -> Self {
        let mut store = Store::in_memory().unwrap();
        store.migrate(migrations()).unwrap();
        store.migrate(crate::jobs::migrations()).unwrap();
        store.migrate(crate::objects::migrations()).unwrap();
        store.migrate(crate::usage::migrations()).unwrap();
        let store = Arc::new(Mutex::new(store));
        let peer = Arc::new(Peer::default());
        let clock = Arc::new(PeerClock(peer.recording.clone()));
        let (routing, jobs) = Self::services(store.clone(), clock.clone(), peer.clone(), retry);
        Self {
            store,
            peer,
            clock,
            routing,
            jobs,
            retry,
        }
    }
    fn services(
        store: Arc<Mutex<Store>>,
        clock: Arc<PeerClock>,
        peer: Arc<Peer>,
        retry: u64,
    ) -> (Arc<Routing>, Arc<Jobs>) {
        let routing = Arc::new(Routing::new(store.clone(), clock.clone(), peer, retry));
        let engines = [false, true]
            .into_iter()
            .map(|local| {
                Engine::new(
                    Kind::Image,
                    if local { "local" } else { "fixture" }.into(),
                    if local { "local" } else { "image" }.into(),
                    local,
                    vec!["image/png".into()],
                    LatencyClass::Batch,
                )
                .with_sizes(vec!["small".into()])
            })
            .collect();
        let jobs = Arc::new(Jobs::new(
            store.clone(),
            clock.clone(),
            engines,
            LaneOptions::default(),
            Arc::new(Objects::new(store, clock)),
            routing.clone(),
            None,
        ));
        routing
            .bind_work(Arc::downgrade(&(jobs.clone() as Arc<dyn AdmissionWork>)))
            .unwrap();
        (routing, jobs)
    }
    async fn submit(&self, local: bool) -> Result<String, Refusal> {
        let mut request = SubmitRequest::new(
            uuid::Uuid::new_v4().to_string(),
            Kind::Image,
            JobInput::Image(ImageInput::new("shape".into()).with_size("small".into())),
            if local { "local" } else { "image" }.into(),
        );
        if !local {
            request.decision_id = Some("fixture-decision".into());
        }
        self.jobs
            .submit("fixture-principal", request)
            .await
            .map(|answer| answer.job_id)
    }
    async fn status(&self, id: &str) -> StatusAnswer {
        self.jobs
            .status("fixture-principal", StatusRequest::new(id.into()))
            .await
            .unwrap()
    }
    async fn advance(&self, by: u64) {
        let target = self.clock.now_ms() + by;
        self.routing.settle().await.unwrap();
        while let Some(due) = self
            .routing
            .next_timer_ms()
            .await
            .unwrap()
            .filter(|due| *due <= target)
        {
            self.peer
                .recording
                .advance_clock(due.saturating_sub(self.clock.now_ms()));
            self.routing.fire_timer(self.clock.now_ms()).await.unwrap();
            self.routing.settle().await.unwrap();
        }
        self.peer
            .recording
            .advance_clock(target - self.clock.now_ms());
    }
    async fn restart(&mut self) {
        self.jobs.shutdown().await.unwrap();
        self.routing.shutdown().await.unwrap();
        (self.routing, self.jobs) = Self::services(
            self.store.clone(),
            self.clock.clone(),
            self.peer.clone(),
            self.retry,
        );
        self.jobs.startup().await.unwrap();
        let before = self.peer.recording.calls();
        self.routing.startup().await.unwrap();
        // The module is ready before routing has to answer anything.
        assert_eq!(self.peer.recording.calls(), before);
        self.routing.settle().await.unwrap();
    }
    fn row(&self) -> Value {
        let state: String = self
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT state FROM routing_admissions LIMIT 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        serde_json::from_str(&state).unwrap()
    }
    fn count(&self, table: &str) -> i64 {
        self.store
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }
}

#[tokio::test]
async fn admission_refusal_converts_absolute_retry_hint_at_the_module_clock() {
    let f = Fixture::new(5_000);
    f.peer.recording.advance_clock(700);
    for (key, until, delay) in [
        ("until_ms", 1_700, 1_000),
        ("reset_at_ms", 900, 200),
        ("until_ms", 100, 0),
    ] {
        f.peer.recording.refuse_next(
            json!({"code":"account_hold", "message":"fixture hold", "detail":{key:until}}),
        );
        let error = f.submit(false).await.unwrap_err();
        assert_eq!(error.code, "routing_refused");
        assert_eq!(error.detail.class, RefusalClass::Transient);
        assert_eq!(error.detail.members["routing_code"], "account_hold");
        assert_eq!(error.detail.retry_after_ms, Some(delay));
        assert_eq!(
            f.store
                .lock()
                .unwrap()
                .connection()
                .query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    assert!(f.submit(false).await.is_ok());
}

#[tokio::test]
async fn routing_startup_and_withdrawal_refusals_are_retryable_without_a_delay_hint() {
    let f = Fixture::new(5_000);
    for code in ["routing_not_ready", "catalog_withdrawn"] {
        f.peer
            .recording
            .refuse_next(json!({"code":code,"detail":{}}));
        let error = f.submit(false).await.unwrap_err();
        assert_eq!(error.code, "routing_refused");
        assert_eq!(error.detail.class, RefusalClass::Transient);
        assert_eq!(error.detail.members["routing_code"], code);
        assert_eq!(error.detail.retry_after_ms, None);
    }
    assert!(f.submit(false).await.is_ok());
}

#[tokio::test]
async fn acceptance_uses_job_keys_and_persists_all_admission_state() {
    let f = Fixture::new(5000);
    let id = f.submit(false).await.unwrap();
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "route.account_for");
    assert_eq!(calls[0].1["admission_id"], format!("{id}/1"));
    assert_eq!(calls[0].1["conversation_key"], id);
    assert_eq!(calls[0].1["hold_wait_max_s"], 0);
    assert_eq!(calls[0].1["decision_id"], "fixture-decision");
    let row = f.row();
    assert_eq!(row["request"]["decision_id"], "fixture-decision");
    assert_eq!(
        row["answer"]["account"],
        json!({"provider":"fixture", "account_id":"fixture-account", "credential_id":"fixture-credential", "method":"api_key"})
    );
    assert_eq!(row["answer"]["pin"]["admission_valid_until_ms"], 1000);
    assert_eq!(row["answer"]["pin"]["lease_valid_until_ms"], 1000);
    assert_eq!(row["renew_at_ms"], 500);
    assert_eq!(row["renewal_counter"], 0);
    assert_eq!(row["admission_started_answered"], false);
    assert_eq!(row["run_finished_answered"], false);
    assert_eq!(
        f.routing
            .live_admission(&id)
            .await
            .unwrap()
            .account
            .account_id,
        "fixture-account"
    );
}

#[tokio::test(start_paused = true)]
async fn refused_or_unanswered_acceptance_writes_nothing() {
    let f = Fixture::new(25);
    f.peer
        .recording
        .refuse_next(json!({"code":"unknown_decision", "detail":{}}));
    let error = f.submit(false).await.unwrap_err();
    assert_eq!(error.code, "routing_refused");
    assert_eq!(error.detail.members["routing_code"], "unknown_decision");
    assert_eq!(f.count("jobs"), 0);
    assert_eq!(f.count("routing_admissions"), 0);
    f.peer.unavailable_for.store(true, Ordering::Release);
    let error = f.submit(false).await.unwrap_err();
    assert_eq!(error.code, "routing_unavailable");
    assert_eq!(error.detail.retry_after_ms, Some(5000));
    assert_eq!(f.count("jobs"), 0);
    assert_eq!(f.count("routing_admissions"), 0);
    f.peer.unavailable_for.store(false, Ordering::Release);
    f.peer.silent_for.store(true, Ordering::Release);
    let error = f.submit(false).await.unwrap_err();
    assert_eq!(error.code, "routing_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Transient);
    assert_eq!(error.detail.retry_after_ms, Some(5000));
    assert_eq!(f.count("jobs"), 0);
    assert_eq!(f.count("routing_admissions"), 0);
}

#[tokio::test]
async fn renew_restart_twice_renew_keeps_counter_and_latest_expected_pin() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.advance(499).await;
    assert_eq!(f.peer.recording.calls().len(), 1);
    f.advance(1).await;
    let before = f.peer.recording.calls();
    assert_eq!(before.len(), 2);
    assert_eq!(before[1].1["admission_id"], format!("{id}/1/renew/1"));
    assert_eq!(before[1].1["mode"], "renew");
    assert!(before[1].1.get("decision_id").is_none());
    assert_eq!(before[1].1["expected_pin"]["generation"], 1);
    let pin = f.row()["answer"]["pin"].clone();
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), before);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), before);
    f.advance(500).await;
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].1["admission_id"], format!("{id}/1/renew/2"));
    assert_eq!(
        calls[2].1["expected_pin"],
        json!({"id":pin["id"], "generation":pin["generation"]})
    );
    assert_eq!(f.status(&id).await.status.as_str(), "queued");
}

#[tokio::test]
async fn refused_renewal_waits_until_lapse_and_releases_once_across_two_restarts() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.peer.recording.refuse_renewals(true);
    f.advance(999).await;
    assert_eq!(f.status(&id).await.status.as_str(), "queued");
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(1000));
    f.advance(1).await;
    let status = f.status(&id).await;
    assert_eq!(status.status.as_str(), "failed");
    let failure = status.failure.unwrap();
    assert_eq!(failure.code, "routing_refused");
    assert_eq!(failure.detail.unwrap()["routing_code"], "account_hold");
    assert_eq!(f.count("job_provider_sends"), 0);
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    assert_eq!(
        f.routing.live_admission(&id).await.unwrap_err().code,
        "routing_refused"
    );
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].1["kind"], "run_finished");
    assert_eq!(calls[2].1["event_id"], format!("{id}/1/finished"));
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test]
async fn refusal_then_successful_retry_before_expiry_keeps_job_queued() {
    for field in ["until_ms", "reset_at_ms"] {
        let f = Fixture::new(100);
        let id = f.submit(false).await.unwrap();
        f.peer
            .recording
            .refuse_next(json!({"code":"account_hold", "detail":{field:600}}));
        f.advance(500).await;
        assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(600));
        assert_eq!(f.status(&id).await.status.as_str(), "queued");
        f.advance(100).await;
        assert_eq!(f.row()["answer"]["pin"]["admission_valid_until_ms"], 1600);
        assert_eq!(f.row()["last_routing_code"], Value::Null);
        assert_eq!(f.row()["renew_at_ms"], 1100);
        f.advance(400).await;
        assert_eq!(f.status(&id).await.status.as_str(), "queued");
        assert_eq!(f.peer.recording.calls().len(), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn unanswered_renewals_use_default_retry_and_lapse_without_fresh_admission() {
    let f = Fixture::new(200);
    let id = f.submit(false).await.unwrap();
    f.peer.silent_for.store(true, Ordering::Release);
    f.advance(500).await;
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(700));
    f.advance(200).await;
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(900));
    f.advance(200).await;
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(1000));
    f.advance(100).await;
    assert_eq!(
        f.status(&id).await.failure.unwrap().code,
        "admission_lapsed"
    );
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 5);
    assert!(calls[1..4].iter().all(|(_, body)| body["mode"] == "renew"));
    assert_eq!(calls[4].1["kind"], "run_finished");
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
}

#[tokio::test]
async fn downtime_lapse_and_terminal_startup_release_are_idempotent_on_second_restart() {
    for terminal in [false, true] {
        let mut f = Fixture::new(100);
        let id = f.submit(false).await.unwrap();
        if terminal {
            f.jobs
                .fail_admission(
                    &id,
                    cortexkit_role_media::errors::Failure::new(
                        "fixture_failure".into(),
                        RefusalClass::Permanent,
                        "fixture".into(),
                    ),
                )
                .await
                .unwrap();
        } else {
            f.peer.recording.advance_clock(1001);
        }
        f.restart().await;
        assert_eq!(f.status(&id).await.status.as_str(), "failed");
        assert_eq!(
            f.status(&id).await.failure.unwrap().code,
            if terminal {
                "fixture_failure"
            } else {
                "admission_lapsed"
            }
        );
        let calls = f.peer.recording.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].1["kind"], "run_finished");
        f.restart().await;
        assert_eq!(f.peer.recording.calls(), calls);
        assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    }
}

#[tokio::test]
async fn overdue_renewal_at_startup_runs_once_and_not_on_second_restart() {
    let mut f = Fixture::new(100);
    f.submit(false).await.unwrap();
    f.peer.recording.advance_clock(700);
    f.restart().await;
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[1].1["admission_id"]
            .as_str()
            .unwrap()
            .rsplit('/')
            .next(),
        Some("1")
    );
    assert_eq!(f.row()["renew_at_ms"], 1200);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test(start_paused = true)]
async fn unanswered_finish_retries_same_event_after_two_restarts_and_marks_only_answered() {
    let mut f = Fixture::new(100);
    f.peer.recording.set_admission_ttl_ms(4 * REPORT_WAIT_MS);
    let id = f.submit(false).await.unwrap();
    f.peer.silent_finish.store(true, Ordering::Release);
    let release = AccountObserveRequest::new(format!("{id}/1/finished"), ObserveKind::RunFinished)
        .with_admission_id(format!("{id}/1"))
        .with_observed_at_ms(0);
    assert_eq!(
        f.routing
            .account_observe(release.clone())
            .await
            .unwrap_err()
            .code,
        "routing_unavailable"
    );
    assert_eq!(f.row()["run_finished_answered"], false);
    let before = f.peer.recording.calls();
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), before);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), before);
    f.advance(REPORT_WAIT_MS).await;
    assert_eq!(f.peer.recording.calls().len(), 3);
    assert_eq!(f.row()["run_finished_answered"], false);
    f.peer.silent_finish.store(false, Ordering::Release);
    f.advance(REPORT_WAIT_MS).await;
    assert_eq!(f.row()["run_finished_answered"], true);
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 4);
    assert!(calls[1..]
        .iter()
        .all(|(_, body)| *body == serde_json::to_value(&release).unwrap()));
    f.routing.account_observe(release).await.unwrap();
    assert_eq!(f.peer.recording.calls(), calls);
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn unanswered_finish_stops_at_pin_lapse_and_restart_does_not_resend() {
    let mut f = Fixture::new(500);
    f.peer.recording.set_admission_ttl_ms(2 * REPORT_WAIT_MS);
    let id = f.submit(false).await.unwrap();
    f.peer.silent_finish.store(true, Ordering::Release);
    let _ = f
        .routing
        .account_observe(
            AccountObserveRequest::new(format!("{id}/1/finished"), ObserveKind::RunFinished)
                .with_admission_id(format!("{id}/1")),
        )
        .await;
    f.advance(2 * REPORT_WAIT_MS).await;
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(f.row()["run_finished_answered"], false);
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test(start_paused = true)]
async fn started_switches_to_lease_and_unanswered_start_is_not_retried() {
    let f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    let mut row = f.row();
    row["answer"]["pin"]["lease_valid_until_ms"] = json!(2000);
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE routing_admissions SET state=?1",
            [serde_json::to_string(&row).unwrap()],
        )
        .unwrap();
    f.peer.silent_start.store(true, Ordering::Release);
    let started =
        AccountObserveRequest::new(format!("{id}/1/started"), ObserveKind::AdmissionStarted)
            .with_admission_id(format!("{id}/1"));
    assert_eq!(
        f.routing
            .account_observe(started.clone())
            .await
            .unwrap_err()
            .code,
        "routing_unavailable"
    );
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(1000));
    assert_eq!(f.row()["admission_started_answered"], false);
    assert_eq!(
        f.routing.account_observe(started).await.unwrap_err().code,
        "routing_unavailable"
    );
    assert_eq!(f.peer.recording.calls().len(), 2);
}

#[tokio::test]
async fn local_work_has_no_admission_calls_or_timers_and_shutdown_disarms_timers() {
    let mut f = Fixture::new(100);
    f.submit(true).await.unwrap();
    f.routing.settle().await.unwrap();
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    assert!(f.peer.recording.calls().is_empty());
    f.restart().await;
    assert!(f.peer.recording.calls().is_empty());
    f.restart().await;
    assert!(f.peer.recording.calls().is_empty());
    let id = f.submit(false).await.unwrap();
    f.routing.shutdown().await.unwrap();
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    assert_eq!(
        f.routing.live_admission(&id).await.unwrap_err().code,
        "routing_unavailable"
    );
    f.peer.recording.advance_clock(1000);
    f.routing.fire_timer(1000).await.unwrap();
    f.routing.settle().await.unwrap();
    assert_eq!(f.peer.recording.calls().len(), 1);
}

#[tokio::test]
async fn refused_admission_expiring_during_downtime_keeps_routing_code() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.peer.recording.refuse_renewals(true);
    f.advance(500).await;
    f.peer.recording.advance_clock(501);
    f.restart().await;
    let failure = f.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "routing_refused");
    assert_eq!(failure.detail.unwrap()["routing_code"], "account_hold");
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].1["kind"], "run_finished");
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    let original: AccountForRequest = serde_json::from_value(calls[0].1.clone()).unwrap();
    assert_eq!(
        f.routing.account_for(original).await.unwrap_err().code,
        "admission_lapsed"
    );
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test(start_paused = true)]
async fn finish_retry_that_expired_during_downtime_is_dropped_on_both_restarts() {
    let mut f = Fixture::new(100);
    f.peer.recording.set_admission_ttl_ms(REPORT_WAIT_MS + 1);
    let id = f.submit(false).await.unwrap();
    f.peer.silent_finish.store(true, Ordering::Release);
    let release = AccountObserveRequest::new(format!("{id}/1/finished"), ObserveKind::RunFinished)
        .with_admission_id(format!("{id}/1"));
    let _ = f.routing.account_observe(release.clone()).await;
    let _ = f.routing.account_observe(release).await;
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 2);
    f.peer.recording.advance_clock(REPORT_WAIT_MS + 1);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), None);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test(start_paused = true)]
async fn shutdown_passes_a_first_admission_and_returns_the_late_grant() {
    let f = Fixture::new(100);
    let (answer, held) = tokio::sync::oneshot::channel();
    *f.peer.admission_answer.lock().unwrap() = Some(held);
    let routing = f.routing.clone();
    let admission = tokio::spawn(async move {
        let mut request = AccountForRequest::new("fixture", "image", "job", "job/1");
        request.decision_id = Some("fixture-decision".into());
        routing.account_for(request).await
    });
    tokio::task::yield_now().await;
    assert_eq!(f.peer.recording.calls().len(), 1);
    let routing = f.routing.clone();
    let shutdown = tokio::spawn(async move { routing.shutdown().await });
    tokio::task::yield_now().await;
    assert!(shutdown.is_finished());
    shutdown.await.unwrap().unwrap();
    assert!(!admission.is_finished());
    answer.send(()).unwrap();
    assert_eq!(
        admission.await.unwrap().unwrap_err().code,
        "routing_unavailable"
    );
    assert_eq!(f.count("routing_admissions"), 0);
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["event_id"], "job/1/finished");
}

#[tokio::test(start_paused = true)]
async fn routing_finish_does_not_block_another_admission_but_is_joined_on_shutdown() {
    let f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    let (answer, held) = tokio::sync::oneshot::channel();
    *f.peer.finish_answer.lock().unwrap() = Some(held);
    let routing = f.routing.clone();
    let finishing = tokio::spawn(async move {
        let release =
            AccountObserveRequest::new(format!("{id}/1/finished"), ObserveKind::RunFinished)
                .with_admission_id(format!("{id}/1"));
        routing.account_observe(release).await
    });
    tokio::task::yield_now().await;
    assert_eq!(f.peer.recording.calls().len(), 2);
    let mut next = Box::pin(f.submit(false));
    std::future::poll_fn(|cx| {
        use std::{future::Future, task::Poll};
        assert!(matches!(next.as_mut().poll(cx), Poll::Ready(Ok(_))));
        Poll::Ready(())
    })
    .await;
    assert_eq!(f.count("jobs"), 2);

    let routing = f.routing.clone();
    let shutdown = tokio::spawn(async move { routing.shutdown().await });
    tokio::task::yield_now().await;
    assert!(!shutdown.is_finished());
    answer.send(()).unwrap();
    finishing.await.unwrap().unwrap();
    shutdown.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_timer_waits_for_an_admission_whose_report_is_out_and_settling_does_not() {
    use std::future::Future;
    let f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.peer.silent_start.store(true, Ordering::Release);
    let routing = f.routing.clone();
    let starting = tokio::spawn(async move {
        let start =
            AccountObserveRequest::new(format!("{id}/1/started"), ObserveKind::AdmissionStarted)
                .with_admission_id(format!("{id}/1"));
        routing.account_observe(start).await
    });
    tokio::task::yield_now().await;
    // The renewal comes due while nobody has answered the report yet.
    let due = f.routing.next_timer_ms().await.unwrap().unwrap();
    f.peer.recording.advance_clock(due - f.clock.now_ms());

    f.routing.settle().await.unwrap();
    assert!(!starting.is_finished());
    assert_eq!(f.peer.recording.calls().len(), 2);
    // Whoever drives the timers comes back at once while something is due, so
    // this must wait instead of returning without having done anything.
    let mut timer = Box::pin(f.routing.fire_timer(due));
    std::future::poll_fn(|cx| {
        assert!(timer.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    timer.await.unwrap();
    assert!(starting.await.unwrap().is_err());
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].1["mode"], "renew");
    assert!(f.routing.next_timer_ms().await.unwrap() > Some(due));
}

#[tokio::test(start_paused = true)]
async fn simultaneous_routing_requests_for_one_admission_share_the_same_answer() {
    let f = Fixture::new(100);
    let (answer, held) = tokio::sync::oneshot::channel();
    *f.peer.admission_answer.lock().unwrap() = Some(held);
    let request = AccountForRequest::new("fixture", "image", "job", "job/1")
        .with_decision_id("fixture-decision");
    let routing = f.routing.clone();
    let copy = request.clone();
    let first = tokio::spawn(async move { routing.account_for(copy).await });
    tokio::task::yield_now().await;
    assert_eq!(f.peer.recording.calls().len(), 1);
    let routing = f.routing.clone();
    let second = tokio::spawn(async move { routing.account_for(request).await });
    tokio::task::yield_now().await;
    assert_eq!(f.peer.recording.calls().len(), 1);
    answer.send(()).unwrap();
    assert_eq!(
        first.await.unwrap().unwrap(),
        second.await.unwrap().unwrap()
    );
    assert_eq!(f.count("routing_admissions"), 1);
    assert_eq!(f.peer.recording.calls().len(), 1);
}

#[tokio::test]
async fn routing_missing_job_renews_under_its_original_id_and_lapses_once() {
    let f = Fixture::new(100);
    let mut request = AccountForRequest::new("fixture", "image", "job", "job/1");
    request.decision_id = Some("fixture-decision".into());
    let initial = f.routing.account_for(request).await.unwrap();
    f.routing.settle().await.unwrap();
    assert_eq!(f.peer.recording.calls().len(), 1);

    let midpoint = f.routing.next_timer_ms().await.unwrap().unwrap();
    f.peer.recording.advance_clock(midpoint);
    f.routing.fire_timer(midpoint).await.unwrap();
    let renewed = f.routing.live_admission("job").await.unwrap();
    assert_eq!(renewed.admission.id, initial.admission.id);
    assert!(renewed.pin.admission_valid_until_ms > initial.pin.admission_valid_until_ms);
    assert_eq!(
        f.peer.recording.calls()[1].1["admission_id"],
        "job/1/renew/1"
    );

    let expires = renewed.pin.admission_valid_until_ms;
    f.peer.recording.advance_clock(expires - midpoint);
    f.routing.fire_timer(expires).await.unwrap();
    assert_eq!(
        f.routing.live_admission("job").await.unwrap_err().code,
        "admission_lapsed"
    );
    let release = AccountObserveRequest::new("job/1/finished", ObserveKind::RunFinished)
        .with_admission_id("job/1");
    f.routing.account_observe(release).await.unwrap();
    f.routing.settle().await.unwrap();
    assert_eq!(f.count("jobs"), 0);
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].1["event_id"], "job/1/finished");
}

#[tokio::test]
async fn starting_later_keeps_the_answer_midpoint_across_two_restarts() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.advance(499).await;
    f.routing
        .account_observe(
            AccountObserveRequest::new(format!("{id}/1/started"), ObserveKind::AdmissionStarted)
                .with_admission_id(format!("{id}/1")),
        )
        .await
        .unwrap();
    assert_eq!(f.row()["admission_started_answered"], true);
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(500));
    let calls = f.peer.recording.calls();
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    f.advance(1).await;
    assert_eq!(f.peer.recording.calls().len(), 3);
    assert_eq!(f.peer.recording.calls()[2].1["mode"], "renew");
}

struct PausingAdmissions {
    routing: Arc<Routing>,
    pause: AtomicBool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}
#[async_trait]
impl RoutingService for PausingAdmissions {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        if self.pause.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.routing.account_for(request).await
    }
}

struct ObservedWork {
    jobs: Arc<Jobs>,
    failing: tokio::sync::Notify,
}
#[async_trait]
impl AdmissionWork for ObservedWork {
    async fn admission_state(&self, job_id: &str) -> Result<AdmissionState, Refusal> {
        self.jobs.admission_state(job_id).await
    }
    async fn fail_admission(
        &self,
        job_id: &str,
        failure: cortexkit_role_media::errors::Failure,
    ) -> Result<(), Refusal> {
        self.failing.notify_one();
        self.jobs.fail_admission(job_id, failure).await
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_submit_and_lapse_do_not_invert_job_and_routing_locks() {
    for shutdown_before_resume in [false, true] {
        let mut store = Store::in_memory().unwrap();
        store.migrate(migrations()).unwrap();
        store.migrate(crate::jobs::migrations()).unwrap();
        store.migrate(crate::objects::migrations()).unwrap();
        store.migrate(crate::usage::migrations()).unwrap();
        let store = Arc::new(Mutex::new(store));
        let peer = Arc::new(Peer::default());
        let clock = Arc::new(PeerClock(peer.recording.clone()));
        let routing = Arc::new(Routing::new(
            store.clone(),
            clock.clone(),
            peer.clone(),
            100,
        ));
        let paused = Arc::new(PausingAdmissions {
            routing: routing.clone(),
            pause: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let engine = Engine::new(
            Kind::Image,
            "fixture".into(),
            "image".into(),
            false,
            vec!["image/png".into()],
            LatencyClass::Batch,
        )
        .with_sizes(vec!["small".into()]);
        let jobs = Arc::new(Jobs::new(
            store.clone(),
            clock.clone(),
            vec![engine],
            LaneOptions::default(),
            Arc::new(Objects::new(store, clock)),
            paused.clone(),
            None,
        ));
        let work = Arc::new(ObservedWork {
            jobs: jobs.clone(),
            failing: tokio::sync::Notify::new(),
        });
        routing
            .bind_work(Arc::downgrade(&(work.clone() as Arc<dyn AdmissionWork>)))
            .unwrap();
        let request = |id: &str| {
            SubmitRequest::new(
                id.into(),
                Kind::Image,
                JobInput::Image(ImageInput::new("shape".into()).with_size("small".into())),
                "image".into(),
            )
            .with_decision_id("fixture-decision".into())
        };
        let old = jobs
            .submit("fixture-principal", request("old"))
            .await
            .unwrap()
            .job_id;
        peer.recording.advance_clock(1000);
        paused.pause.store(true, Ordering::Release);
        let submitting = jobs.clone();
        let new_request = request("new");
        let submit =
            tokio::spawn(async move { submitting.submit("fixture-principal", new_request).await });
        paused.entered.notified().await;
        let lapsing = routing.clone();
        let lapse = tokio::spawn(async move { lapsing.fire_timer(1000).await });
        work.failing.notified().await;
        assert!(lapse.is_finished());
        lapse.await.unwrap().unwrap();
        assert!(!submit.is_finished());
        let calls = peer.recording.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].1["event_id"], format!("{old}/1/finished"));
        if shutdown_before_resume {
            routing.shutdown().await.unwrap();
        }
        paused.resume.notify_one();
        let new = submit.await.unwrap();
        assert_eq!(
            jobs.status("fixture-principal", StatusRequest::new(old.clone()))
                .await
                .unwrap()
                .failure
                .unwrap()
                .code,
            "admission_lapsed"
        );
        if shutdown_before_resume {
            assert_eq!(new.unwrap_err().code, "routing_unavailable");
        } else {
            assert_eq!(
                jobs.status("fixture-principal", StatusRequest::new(new.unwrap().job_id))
                    .await
                    .unwrap()
                    .status
                    .as_str(),
                "queued"
            );
        }
        let calls = peer.recording.calls();
        assert_eq!(calls.len(), if shutdown_before_resume { 2 } else { 3 });
        assert_eq!(calls[1].1["event_id"], format!("{old}/1/finished"));
    }
}

struct ReleasingWork {
    jobs: Arc<Jobs>,
    routing: std::sync::Weak<Routing>,
}
#[async_trait]
impl AdmissionWork for ReleasingWork {
    async fn admission_state(&self, job_id: &str) -> Result<AdmissionState, Refusal> {
        self.jobs.admission_state(job_id).await
    }
    async fn fail_admission(
        &self,
        job_id: &str,
        failure: cortexkit_role_media::errors::Failure,
    ) -> Result<(), Refusal> {
        self.jobs.fail_admission(job_id, failure).await?;
        self.routing
            .upgrade()
            .unwrap()
            .account_observe(
                AccountObserveRequest::new(
                    format!("{job_id}/1/finished"),
                    ObserveKind::RunFinished,
                )
                .with_admission_id(format!("{job_id}/1")),
            )
            .await?;
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn lapse_rechecks_state_after_job_owner_already_delivered_release() {
    let mut f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    f.routing.shutdown().await.unwrap();
    let routing = Arc::new(Routing::new(
        f.store.clone(),
        f.clock.clone(),
        f.peer.clone(),
        100,
    ));
    let work = Arc::new(ReleasingWork {
        jobs: f.jobs.clone(),
        routing: Arc::downgrade(&routing),
    });
    routing
        .bind_work(Arc::downgrade(&(work.clone() as Arc<dyn AdmissionWork>)))
        .unwrap();
    f.peer.recording.advance_clock(1000);
    tokio::time::timeout(std::time::Duration::from_secs(1), routing.fire_timer(1000))
        .await
        .expect("job callbacks must be able to deliver their release")
        .unwrap();
    let calls = f.peer.recording.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["event_id"], format!("{id}/1/finished"));
    assert_eq!(routing.next_timer_ms().await.unwrap(), None);
    routing.shutdown().await.unwrap();
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
    f.restart().await;
    assert_eq!(f.peer.recording.calls(), calls);
}

#[tokio::test(start_paused = true)]
async fn served_verdict_is_durable_idempotent_and_precedes_retried_finish_after_restart() {
    let mut f = Fixture::new(100);
    f.peer.recording.set_admission_ttl_ms(4 * REPORT_WAIT_MS);
    f.peer.success.store(true, Ordering::Release);
    let id = f.submit(false).await.unwrap();
    let admission = format!("{id}/1");
    f.routing.mark_served(&admission).await.unwrap();
    let first = f.row()["served_at_ms"].clone();
    f.peer.recording.advance_clock(1);
    f.routing.mark_served(&admission).await.unwrap();
    assert_eq!(f.row()["served_at_ms"], first);
    f.peer.silent_finish.store(true, Ordering::Release);
    let finish =
        AccountObserveRequest::new(format!("{admission}/finished"), ObserveKind::RunFinished)
            .with_admission_id(&admission);
    assert!(f.routing.account_observe(finish).await.is_err());
    f.peer.recording.advance_clock(REPORT_WAIT_MS);
    f.peer.silent_finish.store(false, Ordering::Release);
    f.restart().await;
    let facts: Vec<_> = f
        .peer
        .recording
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "route.account_observe")
        .map(|(_, v)| v)
        .collect();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["attempt", "run_finished", "attempt", "run_finished"]
    );
    assert_eq!(facts[0], facts[2], "retry reuses the entire original fact");
    assert_eq!(facts[0]["event_id"], format!("{admission}/served"));
    assert!(f.row()["run_finished_answered"].as_bool().unwrap());
}

#[tokio::test]
async fn a_report_routing_cannot_take_yet_waits_over_a_restart_and_goes_before_the_finish() {
    let mut f = Fixture::new(100);
    f.peer.recording.set_admission_ttl_ms(4 * REPORT_WAIT_MS);
    let id = f.submit(false).await.unwrap();
    let admission = format!("{id}/1");
    let report = |suffix: &str, kind| {
        AccountObserveRequest::new(format!("{admission}/{suffix}"), kind)
            .with_admission_id(&admission)
    };
    *f.peer.refused_start.lock().unwrap() =
        Some(json!({"code":"account_selection_unavailable","detail":{"retry_after_s":0}}));
    let started = f
        .routing
        .account_observe(report("started", ObserveKind::AdmissionStarted))
        .await;
    assert_eq!(
        started.unwrap(),
        AccountObserveAnswer::Published { duplicate: false }
    );
    assert_eq!(
        f.routing.next_timer_ms().await.unwrap(),
        Some(REPORT_WAIT_MS)
    );
    // The admission stays usable while its start report waits.
    f.routing.live_admission(&id).await.unwrap();
    let finish = report("finished", ObserveKind::RunFinished);
    assert!(f.routing.account_observe(finish).await.is_err());
    f.jobs
        .finish(
            &id,
            Err(Failure::new(
                "fixture".into(),
                RefusalClass::Transient,
                "fixture".into(),
            )),
        )
        .await
        .unwrap();
    assert_eq!(f.peer.recording.calls().len(), 2);
    f.restart().await;
    assert_eq!(f.peer.recording.calls().len(), 2);
    f.advance(REPORT_WAIT_MS).await;
    let calls = f.peer.recording.calls();
    let ids: Vec<_> = calls[1..]
        .iter()
        .map(|(_, report)| report["event_id"].clone())
        .collect();
    let id = |suffix: &str| json!(format!("{admission}/{suffix}"));
    assert_eq!(ids, [id("started"), id("started"), id("finished")]);
    let row = f.row();
    assert_eq!(row["admission_started_answered"], true);
    assert_eq!(row["run_finished_answered"], true);
    // Without a waiting report the state reads as before this field existed.
    assert!(row.get("waiting").is_none() && row.get("waiting_due_ms").is_none());
}

#[test]
fn a_refused_report_is_kept_dropped_or_left_to_the_sender() {
    let refused = |code: &str, detail: Value| {
        report_refusal(&peer_error(Some(json!({"code":code,"detail":detail}))))
    };
    for (seconds, wait) in [
        (json!(4), Some(4_000)),
        (json!(0), None),
        (json!("4"), None),
    ] {
        assert_eq!(
            refused(
                "account_selection_unavailable",
                json!({"retry_after_s":seconds})
            ),
            ReportRefusal::Later(wait)
        );
    }
    for code in ["account_not_authorized", "invalid_request"] {
        assert_eq!(refused(code, json!({})), ReportRefusal::Final);
    }
    assert_eq!(
        refused("routing_not_ready", json!({})),
        ReportRefusal::Unclear
    );
    assert_eq!(report_refusal(&peer_error(None)), ReportRefusal::Unclear);
}

const DAY_MS: u64 = 86_400_000;

impl Fixture {
    async fn sweep(&self) {
        self.jobs.fire_timer(self.clock.now_ms()).await.unwrap();
    }
    async fn finish_unreported(&self) -> String {
        let id = self.submit(false).await.unwrap();
        self.jobs
            .finish(
                &id,
                Err(Failure::new(
                    "fixture".into(),
                    RefusalClass::Transient,
                    "fixture".into(),
                )),
            )
            .await
            .unwrap();
        id
    }
}

#[tokio::test]
async fn a_job_waits_until_its_finish_report_is_answered() {
    let f = Fixture::new(100);
    f.finish_unreported().await;
    f.peer.recording.advance_clock(DAY_MS);
    f.sweep().await;
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (1, 1));

    f.routing.settle().await.unwrap();
    assert_eq!(f.row()["run_finished_answered"], true);
    f.peer.recording.advance_clock(3_600_000);
    f.sweep().await;
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_finish_report_holds_a_job_only_until_its_pin_expires() {
    let f = Fixture::new(100);
    f.peer.recording.set_admission_ttl_ms(2 * DAY_MS);
    f.peer.silent_finish.store(true, Ordering::Release);
    f.finish_unreported().await;
    f.routing.settle().await.unwrap();
    f.peer.recording.advance_clock(DAY_MS);
    f.sweep().await;
    assert_eq!(f.count("jobs"), 1, "the report is still retried");

    f.peer.recording.advance_clock(DAY_MS);
    f.routing.fire_timer(f.clock.now_ms()).await.unwrap();
    assert_eq!(f.row()["finish_due_ms"], Value::Null);
    assert_eq!(f.row()["run_finished_answered"], false);
    f.sweep().await;
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn a_late_finish_reply_does_not_bring_back_a_deleted_admission() {
    let f = Fixture::new(100);
    f.peer.slow_finish.store(true, Ordering::Release);
    f.finish_unreported().await;
    f.peer.recording.advance_clock(DAY_MS);
    let settle = f.routing.settle();
    let sweep = async {
        // The finish is on the wire past the pin's end when the sweep runs.
        while f.peer.recording.calls().len() < 2 {
            tokio::task::yield_now().await;
        }
        f.sweep().await;
        assert_eq!(f.count("routing_admissions"), 0);
        f.routing.fire_timer(f.clock.now_ms()).await.unwrap();
    };
    let (settled, ()) = tokio::join!(settle, sweep);
    settled.unwrap();
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (0, 0));
}

#[tokio::test]
async fn an_admission_without_a_job_goes_once_its_release_is_settled() {
    let f = Fixture::new(100);
    f.submit(false).await.unwrap();
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute_batch("DELETE FROM jobs")
        .unwrap();
    let old = f.submit(true).await.unwrap();
    f.jobs
        .cancel(
            "fixture-principal",
            cortexkit_role_media::jobs::CancelRequest::new(old),
        )
        .await
        .unwrap();
    f.peer.recording.advance_clock(DAY_MS);
    f.sweep().await;
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (0, 1));

    f.routing.startup().await.unwrap();
    f.routing.settle().await.unwrap();
    let next = f.submit(true).await.unwrap();
    f.jobs
        .cancel(
            "fixture-principal",
            cortexkit_role_media::jobs::CancelRequest::new(next),
        )
        .await
        .unwrap();
    f.peer.recording.advance_clock(DAY_MS);
    f.sweep().await;
    assert_eq!((f.count("jobs"), f.count("routing_admissions")), (0, 0));
}

#[tokio::test]
async fn a_renewal_that_names_another_account_or_key_leaves_the_old_pin() {
    for (place, value) in [
        ("/account/account_id", "another-account"),
        ("/account/credential_id", "another-key"),
    ] {
        let f = Fixture::new(100);
        let id = f.submit(false).await.unwrap();
        let held = f.row()["answer"].clone();
        *f.peer.other_renewal.lock().unwrap() = Some((place, value));
        f.advance(500).await;
        let row = f.row();
        assert_eq!(row["answer"], held, "{place}");
        assert_eq!(row["renewal_counter"], 1);
        assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(600));

        // The next try uses a new number and still expects the old pin.
        *f.peer.other_renewal.lock().unwrap() = None;
        f.advance(100).await;
        let (_, renewal) = f.peer.recording.calls().pop().unwrap();
        assert_eq!(renewal["admission_id"], format!("{id}/1/renew/2"));
        assert_eq!(
            renewal["expected_pin"],
            json!({"id":held["pin"]["id"], "generation":held["pin"]["generation"]})
        );
        let row = f.row();
        assert_eq!(row["answer"]["account"], held["account"]);
        assert_eq!(row["answer"]["pin"]["admission_valid_until_ms"], 1600);
    }

    let f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    *f.peer.other_renewal.lock().unwrap() = Some(("/account/account_id", "another-account"));
    f.advance(1000).await;
    assert_eq!(
        f.status(&id).await.failure.unwrap().code,
        "admission_lapsed"
    );
    assert_eq!(f.row()["renewal_counter"], 5);
}

#[tokio::test(start_paused = true)]
async fn a_slow_first_admission_is_accepted_however_short_the_renewal_wait_is() {
    let f = Fixture::new(0);
    f.peer.slow_for.store(true, Ordering::Release);
    let id = f.submit(false).await.unwrap();
    f.routing.live_admission(&id).await.unwrap();
}

impl Fixture {
    fn row_of(&self, job: &str) -> Value {
        let state: String = self
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT state FROM routing_admissions WHERE job_id=?1",
                [job],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str(&state).unwrap()
    }

    /// Changes the saved record of an admission, so that a test can put two
    /// of them into states that end up due at the same time.
    fn rewrite(&self, admission: &str, change: impl FnOnce(&mut Value)) {
        let store = self.store.lock().unwrap();
        let state: String = store
            .connection()
            .query_row(
                "SELECT state FROM routing_admissions WHERE admission_id=?1",
                [admission],
                |row| row.get(0),
            )
            .unwrap();
        let mut row = serde_json::from_str(&state).unwrap();
        change(&mut row);
        store
            .connection()
            .execute(
                "UPDATE routing_admissions SET state=?2 WHERE admission_id=?1",
                [admission, &row.to_string()],
            )
            .unwrap();
    }
}

#[tokio::test]
async fn a_pass_with_nothing_due_reads_no_finished_admission() {
    let f = Fixture::new(100);
    let id = f.submit(false).await.unwrap();
    for n in 0..100 {
        // These say that they are finished, but reading one of them fails.
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "INSERT INTO routing_admissions(admission_id,job_id,state) VALUES (?1,?2,?3)",
                [
                    format!("finished-{n}/1"),
                    format!("finished-{n}"),
                    r#"{"finish":{},"finish_due_ms":null}"#.to_owned(),
                ],
            )
            .unwrap();
    }
    f.routing.settle().await.unwrap();
    assert_eq!(f.routing.next_timer_ms().await.unwrap(), Some(500));
    f.routing.live_admission(&id).await.unwrap();
    f.routing.mark_served(&format!("{id}/1")).await.unwrap();
    f.advance(500).await;
    assert_eq!(f.row_of(&id)["renewal_counter"], 1);
}

#[test]
fn every_lookup_of_admissions_uses_an_index() {
    let f = Fixture::new(100);
    let store = f.store.lock().unwrap();
    for query in service::QUERIES {
        let mut statement = store
            .connection()
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap();
        // The plan doesn't depend on the value, so an unbound one will do.
        let mut rows = statement.raw_query();
        while let Some(row) = rows.next().unwrap() {
            let step: String = row.get(3).unwrap();
            assert!(!step.starts_with("SCAN"), "{query}: {step}");
        }
    }
}

#[tokio::test]
async fn an_older_stores_admissions_keep_their_timers() {
    let f = Fixture::new(100);
    f.submit(false).await.unwrap();
    let saved = f.row();
    let with = |changes: Value| {
        let mut row = saved.clone();
        for (key, value) in changes.as_object().unwrap() {
            row[key] = value.clone();
        }
        row
    };
    let finish = json!({"event_id":"finished", "kind":"run_finished"});
    let mut store = Store::in_memory().unwrap();
    store.migrate(&migrations()[..1]).unwrap();
    let rows = [
        ("open", saved.clone(), 0, Some(500)),
        (
            "without-renewal",
            with(json!({"renew_at_ms":null})),
            0,
            Some(1000),
        ),
        (
            "waiting-report",
            with(json!({"started":true, "waiting_due_ms":70})),
            0,
            Some(70),
        ),
        (
            "unanswered-finish",
            with(json!({"finish":finish, "finish_due_ms":300, "waiting_due_ms":70})),
            1,
            Some(300),
        ),
        (
            "finished",
            with(json!({"finish":finish, "renew_at_ms":null})),
            1,
            None,
        ),
    ];
    for (id, row, ..) in &rows {
        store
            .connection()
            .execute(
                "INSERT INTO routing_admissions(admission_id,job_id,state) VALUES (?1,?1,?2)",
                [(*id).to_owned(), row.to_string()],
            )
            .unwrap();
    }
    store.migrate(migrations()).unwrap();
    for (id, _, released, due) in rows {
        let columns: (i64, Option<i64>) = store
            .connection()
            .query_row(
                "SELECT released, due_ms FROM routing_admissions WHERE job_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(columns, (released, due), "{id}");
    }
}

#[tokio::test]
async fn an_expiry_goes_before_a_renewal_that_is_due_at_the_same_time() {
    let f = Fixture::new(100);
    let mut ids = [
        f.submit(false).await.unwrap(),
        f.submit(false).await.unwrap(),
    ];
    ids.sort();
    // The renewal would come first if only the ids decided.
    let [renewing, expiring] = ids;
    f.rewrite(&format!("{renewing}/1"), |row| {
        row["renew_at_ms"] = json!(1000);
        row["answer"]["pin"]["admission_valid_until_ms"] = json!(2000);
    });
    f.rewrite(&format!("{expiring}/1"), |row| {
        row["renew_at_ms"] = Value::Null;
    });
    f.peer.recording.advance_clock(1000);
    for expected in [
        json!(format!("{expiring}/1")),
        json!(format!("{renewing}/1/renew/1")),
    ] {
        f.routing.fire_timer(1000).await.unwrap();
        let (_, call) = f.peer.recording.calls().pop().unwrap();
        assert_eq!(call["admission_id"], expected);
    }
}
