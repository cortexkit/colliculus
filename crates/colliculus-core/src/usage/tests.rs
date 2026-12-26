use super::{Usage, UsageService};
use crate::routing::ObserveDelivery as AccountObserveAnswer;
use crate::{
    clock::Clock,
    jobs::{Attempt, JobRunner, JobService, Jobs, LaneOptions, RunJob},
    objects::{ObjectService, StubObjects},
    routing::{AdmissionWork, Routing, RoutingService, StubRouting},
    store::Store,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    errors::{Failure, RefusalClass},
    jobs::*,
    usage::*,
    MESSAGE_MAX, USAGE_RECORD_MAX,
};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    observe::AccountObserveRequest,
};
use rusqlite::params;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

mod feed;
mod trials;

struct TestClock;
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        90
    }
}

#[derive(Default)]
struct RecordingPeer(RecordingRoutingPeer);

#[async_trait]
impl RoutingService for RecordingPeer {
    async fn account_for(
        &self,
        request: AccountForRequest,
    ) -> Result<AccountForAnswer, cortexkit_role_media::errors::Refusal> {
        Ok(serde_json::from_value(
            self.0
                .call("route.account_for", serde_json::to_value(request).unwrap())
                .unwrap(),
        )
        .unwrap())
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, cortexkit_role_media::errors::Refusal> {
        Ok(serde_json::from_value(
            self.0
                .call(
                    "route.account_observe",
                    serde_json::to_value(request).unwrap(),
                )
                .unwrap(),
        )
        .unwrap())
    }
}

fn recovery_routing(f: &Fixture, peer: Arc<RecordingPeer>) -> (Arc<Routing>, Arc<Jobs>) {
    let routing = Arc::new(Routing::new(
        f.store.clone(),
        Arc::new(TestClock),
        peer,
        100,
    ));
    let work = Arc::new(f.jobs.clone());
    routing
        .bind_work(Arc::downgrade(&(work.clone() as Arc<dyn AdmissionWork>)))
        .unwrap();
    (routing, work)
}

struct Fixture {
    store: Arc<Mutex<Store>>,
    usage: Arc<Usage>,
    jobs: Jobs,
}

impl Fixture {
    fn new() -> Self {
        Self::from_store(Store::in_memory().unwrap())
    }

    fn from_store(mut store: Store) -> Self {
        store.migrate(crate::jobs::migrations()).unwrap();
        store.migrate(crate::routing::migrations()).unwrap();
        store.migrate(super::migrations()).unwrap();
        let store = Arc::new(Mutex::new(store));
        let usage =
            Arc::new(Usage::new(store.clone(), "reader".into()).with_clock(Arc::new(TestClock)));
        let jobs = Jobs::new(
            store.clone(),
            Arc::new(TestClock),
            vec![],
            LaneOptions::default(),
            Arc::new(StubObjects),
            Arc::new(StubRouting),
            None,
        );
        Self { store, usage, jobs }
    }

    fn seed(&self, id: &str, local: bool, status: &str) {
        let request = SubmitRequest::new(
            id.into(),
            Kind::Synthesize,
            JobInput::Synthesize(SynthesizeInput::new(
                "hello".into(),
                "voice".into(),
                "audio/wav".into(),
            )),
            "model".into(),
        )
        .with_decision_id("decision".into());
        let engine = Engine::new(
            Kind::Synthesize,
            "fixture".into(),
            "model".into(),
            local,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        );
        let admission = json!({
            "admission": {"id": format!("{id}/1"), "state": "admitted"},
            "account": {"provider": "fixture", "account_id": "invented-account", "credential_id": "invented-credential", "method": "api_key"},
            "pin": {"id": "pin", "generation": 1, "affinity_expires_at_ms": 1000,
                "admission_valid_until_ms": 1000, "lease_valid_until_ms": 1000, "mode": "fresh"},
            "reason": {"code": "selected", "decision_id": "decision", "policy_version": "1", "quota_age_band": "fresh"}
        });
        self.store.lock().unwrap().connection().execute(
            "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,admission,objects_linked,objects_ended) VALUES (?1,'alice',?1,?2,?3,0,?4,?5,1,1)",
            params![id, serde_json::to_string(&request).unwrap(), serde_json::to_string(&engine).unwrap(), status,
                (!local).then(|| admission.to_string())],
        ).unwrap();
    }

    fn record(&self, id: &str) -> UsageRecord {
        UsageRecord::new(
            "caller-record".into(),
            "alice".into(),
            "fixture".into(),
            "model".into(),
            ChargeBasis::Vendor,
            UsageStatus::Done,
        )
        .with_job_id(id.into())
        .with_times(12, 70)
        .with_measurements(vec![Measurement::new(
            MeasurementRole::Input,
            Unit::Token,
            "0.0100".into(),
            Measure::Billed,
            Source::VendorReply,
        )])
    }

    async fn page(&self) -> UsageReadAnswer {
        self.usage
            .read("reader", UsageReadRequest::new(1000))
            .await
            .unwrap()
    }

    fn state(&self, id: &str) -> (String, Option<String>, Option<String>) {
        self.store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT status,failure,output FROM jobs WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }
}

fn output() -> JobOutput {
    JobOutput::Synthesize(SynthesizeOutput::new(
        cortexkit_role_media::objects::MediaValue::new(
            "audio/wav".into(),
            0,
            format!("{:x}", Sha256::digest([])),
        )
        .with_data(String::new()),
    ))
}

#[tokio::test]
async fn success_and_failure_commit_job_payload_and_one_immutable_sequence() {
    let f = Fixture::new();
    for id in ["success", "failure"] {
        f.seed(id, false, "running");
        f.usage.attempt_started("alice", id, 1, 12).await.unwrap();
    }
    let vendor_id = "界".repeat(257);
    let record = f
        .record("success")
        .with_vendor_request_id(vendor_id.clone());
    let committed_success = f
        .usage
        .finalize_attempt(record, Ok(output()))
        .await
        .unwrap();
    let failure = Failure::new(
        "future-failure".into(),
        RefusalClass::new("future-class"),
        "界".repeat(1100),
    );
    let committed_failure = f
        .usage
        .finalize_attempt(f.record("failure"), Err(failure))
        .await
        .unwrap();
    let page = f.page().await;
    check_usage_answer(&page).unwrap();
    assert_eq!(
        page.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );
    let success = page.entries[0].record.as_ref().unwrap();
    assert_eq!(&committed_success, success);
    assert_eq!(Some(&committed_failure), page.entries[1].record.as_ref());
    assert_eq!(success.status, UsageStatus::Done);
    assert_eq!(success.started_at_ms, 12);
    assert_eq!(success.finished_at_ms, 70);
    assert_eq!(
        success.credential_ref.as_deref(),
        Some("invented-credential")
    );
    assert_eq!(success.auth_method, Some(AuthMethod::ApiKey));
    assert_eq!(
        success.vendor_request_id,
        Some(format!("sha256:{:x}", Sha256::digest(vendor_id.as_bytes())))
    );
    assert_eq!(success.measurements[0].quantity, "0.0100");
    let (status, failed, result) = f.state("success");
    assert_eq!(status, "done");
    assert!(failed.is_none());
    assert_eq!(
        serde_json::from_str::<JobOutput>(&result.unwrap()).unwrap(),
        output()
    );
    let failure = page.entries[1]
        .record
        .as_ref()
        .unwrap()
        .failure
        .as_ref()
        .unwrap();
    assert_eq!(f.state("failure").0, "failed");
    assert_eq!(
        serde_json::from_str::<Failure>(&f.state("failure").1.unwrap()).unwrap(),
        *failure
    );
    assert_eq!(failure.message.chars().count(), 1024);
    assert_eq!(failure.class.as_str(), "future-class");
    f.jobs
        .finish(
            "success",
            Err(Failure::new(
                "late".into(),
                RefusalClass::Transient,
                "late".into(),
            )),
        )
        .await
        .unwrap();
    let replay = f
        .usage
        .finalize_attempt(f.record("success"), Err(failure.clone()))
        .await
        .unwrap();
    assert_eq!(replay, committed_success);
    assert_eq!(f.page().await, page);
    assert!(f
        .store
        .lock()
        .unwrap()
        .connection()
        .execute("UPDATE usage_entries SET bytes=x'00'", [])
        .is_err());
}

#[tokio::test]
async fn failure_after_job_write_rolls_back_status_record_and_sequence() {
    let f = Fixture::new();
    f.seed("job", true, "running");
    f.usage
        .attempt_started("alice", "job", 1, 12)
        .await
        .unwrap();
    f.store.lock().unwrap().connection().execute_batch(
        "CREATE TRIGGER fail_finalize AFTER INSERT ON usage_entries BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;",
    ).unwrap();
    for outcome in [
        Ok(output()),
        Err(Failure::new(
            "failure".into(),
            RefusalClass::Permanent,
            "failed".into(),
        )),
    ] {
        let mut record = f.record("job");
        record.measurements.push(request_characters());
        assert!(f.usage.finalize_attempt(record, outcome).await.is_err());
        assert_eq!(f.state("job"), ("running".into(), None, None));
        assert!(f.page().await.entries.is_empty());
    }
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute_batch("DROP TRIGGER fail_finalize")
        .unwrap();
    let mut record = f.record("job");
    record.measurements.push(request_characters());
    let committed = f
        .usage
        .finalize_attempt(record, Ok(output()))
        .await
        .unwrap();
    assert_eq!(f.state("job").0, "done");
    assert_eq!(committed.measurements[1], request_characters());
    let page = f.page().await;
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].seq, 1);
    assert_eq!(page.entries[0].record.as_ref(), Some(&committed));
}

#[tokio::test]
async fn the_deadline_ends_a_job_whose_result_comes_after_it_and_keeps_what_was_used() {
    let f = Fixture::new();
    // The record of a finished attempt says that it ended at 70.
    for (id, deadline) in [("in-time", 71), ("late", 70)] {
        f.seed(id, false, "running");
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE jobs SET deadline_at_ms=?2 WHERE id=?1",
                params![id, deadline],
            )
            .unwrap();
        assert_eq!(
            f.usage
                .attempt_started("alice", id, 1, deadline as u64)
                .await
                .unwrap_err()
                .code,
            "deadline_exceeded"
        );
        f.usage.attempt_started("alice", id, 1, 12).await.unwrap();
    }
    let in_time = f
        .usage
        .finalize_attempt(f.record("in-time"), Ok(output()))
        .await
        .unwrap();
    assert_eq!(in_time.status, UsageStatus::Done);
    assert_eq!(f.state("in-time").0, "done");

    let late = f
        .usage
        .finalize_attempt(f.record("late"), Ok(output()))
        .await
        .unwrap();
    assert_eq!(late.status, UsageStatus::Failed);
    assert_eq!(late.failure.as_ref().unwrap().code, "deadline_exceeded");
    assert_eq!(late.measurements, f.record("late").measurements);
    let (status, failure, result) = f.state("late");
    assert_eq!(status, "failed");
    assert_eq!(
        serde_json::from_str::<Failure>(&failure.unwrap()).ok(),
        late.failure
    );
    assert!(result.is_none());
    assert_eq!(f.page().await.entries.len(), 2);
}

#[tokio::test]
async fn accounting_does_not_read_the_result() {
    let f = Fixture::new();
    f.seed("job", true, "running");
    f.usage
        .attempt_started("alice", "job", 1, 12)
        .await
        .unwrap();
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE jobs SET status='done',output='unreadable',ended_at_ms=70",
            [],
        )
        .unwrap();
    f.usage.startup().await.unwrap();
    let page = f.page().await;
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].record.as_ref().unwrap().status,
        UsageStatus::Done
    );
}

fn request_characters() -> Measurement {
    Measurement::new(
        MeasurementRole::Input,
        Unit::Character,
        "12".into(),
        Measure::Billed,
        Source::RequestDerived,
    )
}

#[tokio::test]
async fn cancellation_winning_over_a_successful_reply_records_request_derived_usage_as_observed() {
    let f = Fixture::new();
    f.seed("cancel-first", false, "running");
    f.usage
        .attempt_started("alice", "cancel-first", 1, 12)
        .await
        .unwrap();
    let mut successful_reply = f.record("cancel-first");
    let vendor_usage = successful_reply.measurements[0].clone();
    successful_reply.measurements.push(request_characters());

    f.jobs
        .cancel("alice", CancelRequest::new("cancel-first".into()))
        .await
        .unwrap();
    assert!(f.page().await.entries.is_empty());
    let committed = f
        .usage
        .finalize_attempt(successful_reply, Ok(output()))
        .await
        .unwrap();
    let mut observed = request_characters();
    observed.measure = Measure::Observed;
    assert_eq!(committed.status, UsageStatus::Cancelled);
    assert_eq!(committed.measurements, [vendor_usage, observed]);
    let page = f.page().await;
    assert_eq!(f.state("cancel-first").0, "cancelled");
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].seq, 1);
    assert_eq!(page.entries[0].record.as_ref(), Some(&committed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_wins_or_loses_without_record_rewrites() {
    let f = Fixture::new();
    for id in ["cancel-first", "complete-first", "race"] {
        f.seed(id, true, "running");
        f.usage.attempt_started("alice", id, 1, 12).await.unwrap();
    }
    f.jobs
        .cancel("alice", CancelRequest::new("cancel-first".into()))
        .await
        .unwrap();
    assert_eq!(f.state("cancel-first").0, "cancelled");
    assert!(f.page().await.entries.is_empty());
    let cancelled = f
        .usage
        .finalize_attempt(
            f.record("cancel-first"),
            Err(Failure::new(
                "ignored".into(),
                RefusalClass::Permanent,
                "ignored".into(),
            )),
        )
        .await
        .unwrap();
    assert_eq!(cancelled.status, UsageStatus::Cancelled);
    assert!(cancelled.failure.is_none());
    f.usage
        .finalize_attempt(f.record("complete-first"), Ok(output()))
        .await
        .unwrap();
    f.jobs
        .cancel("alice", CancelRequest::new("complete-first".into()))
        .await
        .unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let jobs = f.jobs.clone();
    let cancel_barrier = barrier.clone();
    let cancel = tokio::spawn(async move {
        cancel_barrier.wait().await;
        jobs.cancel("alice", CancelRequest::new("race".into()))
            .await
    });
    let usage = f.usage.clone();
    let record = f.record("race");
    let complete = tokio::spawn(async move {
        barrier.wait().await;
        usage.finalize_attempt(record, Ok(output())).await
    });
    cancel.await.unwrap().unwrap();
    let raced = complete.await.unwrap().unwrap();
    let page = f.page().await;
    assert_eq!(page.entries.len(), 3);
    assert_eq!(Some(&cancelled), page.entries[0].record.as_ref());
    assert_eq!(Some(&raced), page.entries[2].record.as_ref());
    for entry in &page.entries {
        let record = entry.record.as_ref().unwrap();
        assert_eq!(
            serde_json::to_value(record.status).unwrap(),
            json!(f.state(record.job_id.as_ref().unwrap()).0)
        );
        assert!(record.failure.is_none());
        assert_eq!(record.charge_basis, ChargeBasis::Local);
        assert!(
            record.credential_ref.is_none()
                && record.auth_method.is_none()
                && record.vendor_request_id.is_none()
        );
    }
    assert_eq!(
        page.entries[0].record.as_ref().unwrap().status,
        UsageStatus::Cancelled
    );
    assert_eq!(
        page.entries[1].record.as_ref().unwrap().status,
        UsageStatus::Done
    );
    f.usage
        .finalize_attempt(f.record("cancel-first"), Ok(output()))
        .await
        .unwrap();
    assert_eq!(f.page().await, page);
}

#[tokio::test]
async fn two_restarts_sweep_only_persisted_starts_and_copy_the_job_failure() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("accounting.sqlite");
    let f = Fixture::from_store(Store::open(&path).unwrap());
    let peer = Arc::new(RecordingPeer::default());
    peer.0.advance_clock(90);
    let (routing, work) = recovery_routing(&f, peer.clone());
    for id in ["started", "cancelled", "not-started", "queued"] {
        f.seed(id, false, if id == "queued" { "queued" } else { "running" });
        let mut request = AccountForRequest::new("fixture", "model", id, format!("{id}/1"));
        request.decision_id = Some("fixture-decision".into());
        request.hold_wait_max_s = Some(0);
        let answer = routing.account_for(request).await.unwrap();
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE jobs SET admission=?2 WHERE id=?1",
                params![id, serde_json::to_string(&answer).unwrap()],
            )
            .unwrap();
    }
    for id in ["started", "cancelled"] {
        f.usage.attempt_started("alice", id, 1, 12).await.unwrap();
    }
    f.jobs
        .cancel("alice", CancelRequest::new("cancelled".into()))
        .await
        .unwrap();
    f.usage.shutdown().await.unwrap();
    work.shutdown().await.unwrap();
    routing.shutdown().await.unwrap();
    drop((routing, work));
    drop(f);
    let f = Fixture::from_store(Store::open(&path).unwrap());
    let (routing, work) = recovery_routing(&f, peer.clone());
    f.jobs.startup().await.unwrap();
    let persisted_failure: Value = serde_json::from_str(&f.state("started").1.unwrap()).unwrap();
    f.usage.startup().await.unwrap();
    routing.startup().await.unwrap();
    routing.settle().await.unwrap();
    let calls = peer.0.calls();
    assert_eq!(calls.len(), 7);
    assert!(calls[4..]
        .iter()
        .all(|(operation, body)| operation == "route.account_observe"
            && body["kind"] == "run_finished"));
    for id in ["started", "cancelled", "not-started"] {
        assert_eq!(
            calls
                .iter()
                .filter(|(_, body)| body["event_id"] == format!("{id}/1/finished"))
                .count(),
            1
        );
    }
    let page = f.page().await;
    assert_eq!(page.entries.len(), 2);
    for entry in &page.entries {
        let record = entry.record.as_ref().unwrap();
        assert!(record.measurements.is_empty());
        if record.job_id.as_deref() == Some("started") {
            assert_eq!(record.status, UsageStatus::Failed);
            assert_eq!(
                serde_json::to_value(record.failure.as_ref().unwrap()).unwrap(),
                persisted_failure
            );
            assert_eq!(record.failure.as_ref().unwrap().code, "module_restarted");
        } else {
            assert_eq!(record.job_id.as_deref(), Some("cancelled"));
            assert_eq!(record.status, UsageStatus::Cancelled);
            assert!(record.failure.is_none());
        }
    }
    assert_eq!(f.state("not-started").0, "failed");
    assert_eq!(f.state("queued").0, "queued");
    f.usage
        .ack("reader", UsageAckRequest::new(1))
        .await
        .unwrap();
    f.usage.shutdown().await.unwrap();
    work.shutdown().await.unwrap();
    routing.shutdown().await.unwrap();
    drop((routing, work));
    drop(f);
    let f = Fixture::from_store(Store::open(&path).unwrap());
    let (routing, _work) = recovery_routing(&f, peer.clone());
    f.jobs.startup().await.unwrap();
    f.usage.startup().await.unwrap();
    routing.startup().await.unwrap();
    routing.settle().await.unwrap();
    assert_eq!(peer.0.calls(), calls);
    assert_eq!(f.page().await.entries, page.entries[1..]);
    assert_eq!(
        f.usage
            .ack("reader", UsageAckRequest::new(0))
            .await
            .unwrap()
            .acked_through_seq,
        1
    );
    f.usage.seed_usage_entry(vec![0xff]).await.unwrap();
    assert_eq!(f.page().await.entries.last().unwrap().seq, 3);
}

#[tokio::test]
async fn feed_admission_limits_watermark_and_ack_boundaries() {
    let f = Fixture::new();
    for principal in ["alice", "other-reader", ""] {
        assert_eq!(
            f.usage
                .read(principal, UsageReadRequest::new(0))
                .await
                .unwrap_err()
                .code,
            "feed_not_admitted"
        );
        assert_eq!(
            f.usage
                .ack(principal, UsageAckRequest::new(0))
                .await
                .unwrap_err()
                .code,
            "feed_not_admitted"
        );
    }
    assert_eq!(
        f.usage
            .ack("reader", UsageAckRequest::new(0))
            .await
            .unwrap()
            .acked_through_seq,
        0
    );
    assert_eq!(f.page().await.last_seq, None);
    for limit in [0, 1001, u64::MAX] {
        let error = f
            .usage
            .read("reader", UsageReadRequest::new(limit))
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.members["field"], "limit");
    }
    let error = f
        .usage
        .ack("reader", UsageAckRequest::new(1))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.members["field"], "through_seq");
    for bytes in [vec![0xff], b"not json".to_vec(), b"{}".to_vec()] {
        f.usage.seed_usage_entry(bytes).await.unwrap();
    }
    let first = f
        .usage
        .read("reader", UsageReadRequest::new(1))
        .await
        .unwrap();
    assert_eq!(first.last_seq, Some(1));
    assert_eq!(
        f.usage
            .read("reader", UsageReadRequest::new(1))
            .await
            .unwrap(),
        first
    );
    let tail = f
        .usage
        .read("reader", UsageReadRequest::new(1000).with_after_seq(1))
        .await
        .unwrap();
    assert_eq!(
        tail.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert!(f
        .usage
        .read("reader", UsageReadRequest::new(1).with_after_seq(u64::MAX))
        .await
        .unwrap()
        .entries
        .is_empty());
    assert_eq!(
        f.usage
            .ack("reader", UsageAckRequest::new(2))
            .await
            .unwrap()
            .acked_through_seq,
        2
    );
    assert_eq!(
        f.usage
            .ack("reader", UsageAckRequest::new(1))
            .await
            .unwrap()
            .acked_through_seq,
        2
    );
    assert_eq!(f.page().await.entries, tail.entries[1..]);
    assert_eq!(
        f.usage
            .ack("reader", UsageAckRequest::new(u64::MAX))
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    let count: i64 = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT COUNT(*) FROM usage_entries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[tokio::test]
async fn raw_entries_preserve_bytes_and_page_budget_including_exact_size_boundary() {
    let f = Fixture::new();
    let bytes = vec![0xff; USAGE_RECORD_MAX];
    for _ in 0..12 {
        f.usage.seed_usage_entry(bytes.clone()).await.unwrap();
    }
    let page = f.page().await;
    check_usage_answer(&page).unwrap();
    assert_eq!(page.entries.len(), 8);
    assert_eq!(page.last_seq, Some(8));
    assert_eq!(f.page().await, page);
    let raw = page.entries[0].raw.as_ref().unwrap();
    assert_eq!(raw.reason, "undecodable");
    assert_eq!(STANDARD.decode(&raw.bytes_b64).unwrap(), bytes);
    assert!(raw.bytes.is_none() && raw.sha256.is_none());
    let tail = f
        .usage
        .read("reader", UsageReadRequest::new(1000).with_after_seq(8))
        .await
        .unwrap();
    assert_eq!(tail.entries.len(), 4);
    f.usage
        .ack("reader", UsageAckRequest::new(12))
        .await
        .unwrap();
    let oversize = vec![0xaa; USAGE_RECORD_MAX + 1];
    f.usage.seed_usage_entry(oversize.clone()).await.unwrap();
    let page = f.page().await;
    check_usage_answer(&page).unwrap();
    let raw = page.entries[0].raw.as_ref().unwrap();
    assert_eq!(raw.reason, "oversize");
    assert!(raw.bytes_b64.is_empty());
    assert_eq!(raw.bytes, Some(262145));
    assert_eq!(raw.sha256, Some(format!("{:x}", Sha256::digest(&oversize))));
    let stored: Vec<u8> = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT bytes FROM usage_entries WHERE seq=13", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(stored, oversize);
}

#[tokio::test]
async fn a_page_takes_the_entry_that_fills_the_message_and_leaves_one_that_is_a_byte_longer() {
    // Three filler bytes take four in Base64; the id makes up single bytes. The
    // tenth entry also lengthens the read position by a digit.
    async fn page(filler: usize, id: usize) -> (Fixture, UsageReadAnswer) {
        let f = Fixture::new();
        for _ in 0..8 {
            f.usage
                .seed_usage_entry(vec![0xff; USAGE_RECORD_MAX])
                .await
                .unwrap();
        }
        f.usage.seed_usage_entry(vec![0xff; filler]).await.unwrap();
        let last = f.record("last").with_decision_id("d".repeat(id));
        f.usage
            .seed_usage_entry(serde_json::to_vec(&last).unwrap())
            .await
            .unwrap();
        let page = f.page().await;
        (f, page)
    }
    let size = |page: &UsageReadAnswer| serde_json::to_vec(page).unwrap().len();

    let (_, small) = page(3, 1).await;
    assert_eq!(small.entries.len(), 10);
    let room = MESSAGE_MAX - size(&small);
    for (added, entries) in [(room - 1, 10), (room, 10), (room + 1, 9)] {
        let (f, page) = page(3 + added / 4 * 3, 1 + added % 4).await;
        assert_eq!(page.entries.len(), entries);
        assert_eq!(page.last_seq, Some(entries as u64));
        check_usage_answer(&page).unwrap();
        if entries == 10 {
            assert_eq!(size(&page), size(&small) + added);
            assert!(page.entries[9].record.is_some());
            continue;
        }
        // The entry that didn't fit comes with the next page.
        let next = f
            .usage
            .read("reader", UsageReadRequest::new(1000).with_after_seq(9))
            .await
            .unwrap();
        assert_eq!(next.last_seq, Some(10));
        let mut whole = page;
        whole.entries.extend(next.entries);
        whole.last_seq = next.last_seq;
        assert_eq!(size(&whole), MESSAGE_MAX + 1);
    }
}

#[test]
fn a_page_encodes_each_entry_once_however_many_came_before() {
    struct Counted(std::cell::Cell<usize>);
    impl serde::Serialize for Counted {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            serializer.serialize_str("entry")
        }
    }
    let entries: Vec<_> = (0..1_000).map(|_| Counted(Default::default())).collect();
    let mut size = super::service::PageSize::new(&UsageReadAnswer::new(vec![])).unwrap();
    for (seq, entry) in (1..).zip(&entries) {
        assert!(size.add(seq, entry).unwrap());
    }
    assert!(entries.iter().all(|entry| entry.0.get() == 1));
}

#[tokio::test]
async fn start_is_durable_idempotent_and_never_written_for_unstarted_work() {
    let f = Fixture::new();
    f.seed("remote", false, "running");
    f.seed("queued", true, "queued");
    assert_eq!(
        f.usage
            .attempt_started("other", "remote", 1, 12)
            .await
            .unwrap_err()
            .code,
        "unknown_job"
    );
    assert_eq!(
        f.usage
            .attempt_started("alice", "queued", 1, 12)
            .await
            .unwrap_err()
            .code,
        "job_not_running"
    );
    assert_eq!(
        f.usage
            .attempt_started("alice", "remote", 0, 12)
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(
        f.usage
            .finalize_attempt(f.record("remote"), Ok(output()))
            .await
            .unwrap_err()
            .code,
        "attempt_not_started"
    );
    f.usage
        .attempt_started("alice", "remote", 1, 12)
        .await
        .unwrap();
    f.usage
        .attempt_started("alice", "remote", 1, 12)
        .await
        .unwrap();
    assert_eq!(
        f.usage
            .attempt_started("alice", "remote", 1, 13)
            .await
            .unwrap_err()
            .code,
        "attempt_already_started"
    );
    assert_eq!(
        f.usage
            .attempt_started("alice", "remote", 2, 12)
            .await
            .unwrap_err()
            .code,
        "attempt_already_started"
    );
    assert!(f.page().await.entries.is_empty());
    let started: Vec<u8> = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT template FROM usage_attempts WHERE job_id='remote'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<UsageRecord>(&started)
            .unwrap()
            .started_at_ms,
        12
    );
    f.usage.shutdown().await.unwrap();
    assert_eq!(
        f.usage
            .finalize_attempt(f.record("remote"), Ok(output()))
            .await
            .unwrap_err()
            .code,
        "usage_unavailable"
    );
    assert_eq!(
        f.usage.seed_usage_entry(vec![0]).await.unwrap_err().code,
        "usage_unavailable"
    );
    let replacement = Usage::new(f.store.clone(), "reader".into());
    assert_eq!(
        replacement
            .read("reader", UsageReadRequest::new(1))
            .await
            .unwrap()
            .entries
            .len(),
        0
    );
}

#[derive(Default)]
struct RetentionCalls(Mutex<Vec<String>>);

#[async_trait]
impl ObjectService for RetentionCalls {
    async fn reference_for_job(
        &self,
        _principal: &str,
        object: &str,
        job: &str,
    ) -> Result<(), cortexkit_role_media::errors::Refusal> {
        self.0
            .lock()
            .unwrap()
            .push(format!("reference:{job}:{object}"));
        Ok(())
    }
    async fn job_ended(
        &self,
        job: &str,
        _ended_at_ms: u64,
    ) -> Result<(), cortexkit_role_media::errors::Refusal> {
        self.0.lock().unwrap().push(format!("ended:{job}"));
        Ok(())
    }
}

struct AccountingRunner {
    usage: Arc<Usage>,
    started: tokio::sync::mpsc::UnboundedSender<String>,
    release: tokio::sync::Semaphore,
}

#[async_trait]
impl JobRunner for AccountingRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.usage
            .attempt_started(&job.principal, &job.job_id, 1, 12)
            .await
            .unwrap();
        self.started.send(job.job_id.clone()).unwrap();
        self.release.acquire().await.unwrap().forget();
        let output = JobOutput::Synthesize(SynthesizeOutput::new(
            cortexkit_role_media::objects::MediaValue::new(
                "audio/wav".into(),
                1,
                format!("{:x}", Sha256::digest([0])),
            )
            .with_object_id(format!("output-{}", job.job_id)),
        ));
        let record = UsageRecord::new(
            "caller-record".into(),
            job.principal,
            "fixture".into(),
            "model".into(),
            ChargeBasis::Local,
            UsageStatus::Done,
        )
        .with_job_id(job.job_id)
        .with_times(12, 70);
        self.usage
            .finalize_attempt(record, Ok(output.clone()))
            .await
            .unwrap();
        Ok(output)
    }

    async fn settle(&self, _dispatched: &[Arc<Attempt>]) -> Vec<String> {
        Vec::new()
    }
}

#[tokio::test]
async fn in_test_runner_atomic_finish_reconciles_retention_and_starts_next_job_once() {
    let f = Fixture::new();
    for id in ["first", "second"] {
        f.seed(id, true, "queued");
    }
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute("UPDATE jobs SET objects_ended=0", [])
        .unwrap();
    let calls = Arc::new(RetentionCalls::default());
    let (started, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let runner = Arc::new(AccountingRunner {
        usage: f.usage.clone(),
        started,
        release: tokio::sync::Semaphore::new(0),
    });
    let jobs = Jobs::new(
        f.store.clone(),
        Arc::new(TestClock),
        vec![],
        LaneOptions::default(),
        calls.clone(),
        Arc::new(StubRouting),
        Some(runner.clone()),
    );
    jobs.fire_timer(90).await.unwrap();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap(),
        "first"
    );
    runner.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap(),
        "second"
    );
    assert_eq!(
        *calls.0.lock().unwrap(),
        vec!["reference:first:output-first", "ended:first"]
    );
    jobs.finish("first", Ok(output())).await.unwrap();
    assert_eq!(
        *calls.0.lock().unwrap(),
        vec!["reference:first:output-first", "ended:first"]
    );
    runner.release.add_permits(1);
    jobs.settle().await.unwrap();
    assert_eq!(f.state("second").0, "done");
    assert_eq!(
        *calls.0.lock().unwrap(),
        vec![
            "reference:first:output-first",
            "ended:first",
            "reference:second:output-second",
            "ended:second"
        ]
    );
    let before = calls.0.lock().unwrap().clone();
    jobs.finish("first", Ok(output())).await.unwrap();
    jobs.finish("second", Ok(output())).await.unwrap();
    assert_eq!(*calls.0.lock().unwrap(), before);
    assert!(receiver.try_recv().is_err());
    assert_eq!(f.page().await.entries.len(), 2);
    assert_eq!(jobs.health(&Kind::Synthesize).unwrap().running, 0);
    jobs.shutdown().await.unwrap();
}
