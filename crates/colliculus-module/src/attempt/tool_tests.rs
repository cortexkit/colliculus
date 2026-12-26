use super::*;
use crate::{peers::fake::RecordingVault, service::fake, vault::ScopedVault};
use colliculus_core::{
    clock::SystemClock,
    jobs::{
        is_unsent, JobService, Jobs, LaneOptions, ToolCall, ToolJobSnapshot, ToolSubmission,
        TOOL_PRINCIPAL,
    },
    objects::not_implemented,
    routing::{ObserveDelivery, ScopedRouting},
    store::Store,
    usage::Usage,
};
use colliculus_engines::rows::compiled_rows;
use cortexkit_role_media::{
    describe::Kind,
    jobs::{ImageInput, ImageOutput, JobStatus, StatusRequest},
    objects::MediaValue,
    usage::UsageReadRequest,
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    engine_measurements::EngineMeasurementAnswer,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicUsize;
use tokio::sync::oneshot;

struct NoModuleRouting;

#[async_trait]
impl RoutingService for NoModuleRouting {
    async fn live_admission(&self, _: &str) -> Result<AccountForAnswer, Refusal> {
        panic!("a tool job looked up a module-wide admission")
    }
    async fn account_for(&self, _: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        panic!("a tool job used module-wide accounting")
    }
    async fn account_observe(&self, _: AccountObserveRequest) -> Result<ObserveDelivery, Refusal> {
        panic!("a tool job sent a module-wide observation")
    }
    async fn mark_served(&self, _: &str) -> Result<(), Refusal> {
        panic!("a tool job marked a module-wide admission served")
    }
    async fn engine_report(
        &self,
        _: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        panic!("a tool job sent module-wide telemetry")
    }
    async fn capability_groups(&self) -> Option<Vec<String>> {
        panic!("a tool job requested a module-wide describe")
    }
}

#[derive(Default)]
struct Pause {
    entered: Notify,
    resume: Notify,
}

impl Pause {
    async fn wait(&self) {
        self.entered.notify_one();
        self.resume.notified().await;
    }
}

#[derive(Default)]
struct Scope {
    grant: Mutex<Option<AccountForAnswer>>,
    live: AtomicUsize,
    before_start: Option<Pause>,
    speed: Option<Pause>,
    samples: AtomicUsize,
    served: Mutex<Vec<String>>,
    observations: Mutex<Vec<AccountObserveRequest>>,
    releases: Mutex<Vec<AccountObserveRequest>>,
    /// What routing said on the call's own route when it was opened.
    groups: Option<Vec<String>>,
}

#[async_trait]
impl RoutingService for Scope {
    async fn live_admission(&self, _: &str) -> Result<AccountForAnswer, Refusal> {
        if self.live.fetch_add(1, Ordering::SeqCst) == 1 {
            if let Some(pause) = &self.before_start {
                pause.wait().await;
            }
        }
        Ok(self.grant.lock().unwrap().clone().unwrap())
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<ObserveDelivery, Refusal> {
        self.observations.lock().unwrap().push(request);
        Ok(ObserveDelivery::Published { duplicate: false })
    }
    async fn mark_served(&self, admission: &str) -> Result<(), Refusal> {
        self.served.lock().unwrap().push(admission.into());
        Ok(())
    }
    async fn engine_report(
        &self,
        _: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.samples.fetch_add(1, Ordering::SeqCst);
        if let Some(pause) = &self.speed {
            pause.wait().await;
        }
        Ok(serde_json::from_value(json!({})).unwrap())
    }
    async fn capability_groups(&self) -> Option<Vec<String>> {
        self.groups.clone()
    }
}

impl ScopedRouting for Scope {
    fn enqueue_account_for(
        &self,
        request: AccountForRequest,
    ) -> Result<oneshot::Receiver<Result<AccountForAnswer, Refusal>>, Refusal> {
        let grant = serde_json::from_value::<AccountForAnswer>(json!({
            "admission":{"id":request.admission_id,"state":"active"},
            "account":{"provider":request.provider,"account_id":"fixture-account","credential_id":"fixture-credential","method":"api_key"},
            "pin":{"id":"fixture-pin","generation":1,"affinity_expires_at_ms":9999999999999_u64,"admission_valid_until_ms":9999999999999_u64,"lease_valid_until_ms":9999999999999_u64,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"fixture-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap();
        *self.grant.lock().unwrap() = Some(grant.clone());
        let (send, receive) = oneshot::channel();
        send.send(Ok(grant)).unwrap();
        Ok(receive)
    }

    fn enqueue_release(
        &self,
        request: AccountObserveRequest,
    ) -> Result<oneshot::Receiver<()>, Refusal> {
        self.releases.lock().unwrap().push(request);
        let (send, receive) = oneshot::channel();
        send.send(()).unwrap();
        Ok(receive)
    }
}

struct Adapter {
    sent: AtomicUsize,
    reply: Result<JobOutput, EngineFailure>,
    before_reply: Option<Pause>,
    report_measurements: bool,
}

#[async_trait]
impl Engine for Adapter {
    async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
        Ok(0)
    }

    async fn run(&self, _: EngineRequest) -> Result<EngineReport, Refusal> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        if let Some(pause) = &self.before_reply {
            pause.wait().await;
        }
        Ok(EngineReport::new(
            self.reply.clone(),
            self.report_measurements.then(|| {
                vec![Measurement::new(
                    MeasurementRole::OutputImage,
                    Unit::Image,
                    "1".into(),
                    Measure::Observed,
                    Source::ProviderMeasured,
                )]
            }),
            None,
            0,
        ))
    }
}

#[derive(Default)]
struct OutputStore {
    prepares: AtomicUsize,
    pause: Option<Pause>,
    fail: bool,
}

#[async_trait]
impl ObjectService for OutputStore {
    async fn prepare_output(
        &self,
        _: &str,
        _: &str,
        output: JobOutput,
    ) -> Result<JobOutput, Refusal> {
        self.prepares.fetch_add(1, Ordering::SeqCst);
        if let Some(pause) = &self.pause {
            pause.wait().await;
        }
        if self.fail {
            Err(not_implemented("fixture output storage"))
        } else {
            Ok(output)
        }
    }

    async fn job_ended(&self, _: &str, _: u64) -> Result<(), Refusal> {
        Ok(())
    }
}

const READER: &str = "fixture-usage-reader";

struct Fixture {
    row: EngineRow,
    store: Arc<Mutex<Store>>,
    usage: Arc<Usage>,
    jobs: Jobs,
    runner: Arc<AttemptRunner>,
    scope: Arc<Scope>,
    call: Arc<ToolCall>,
    adapter: Arc<Adapter>,
    objects: Arc<OutputStore>,
    vault: Arc<RecordingVault>,
}

impl Fixture {
    async fn new(adapter: Adapter, scope: Scope, objects: OutputStore) -> Self {
        Self::with_location(adapter, scope, objects, false).await
    }

    async fn with_location(
        adapter: Adapter,
        scope: Scope,
        objects: OutputStore,
        local: bool,
    ) -> Self {
        let mut row = compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.kind == Kind::Image && row.engine.provider == "openai")
            .unwrap();
        row.engine.local = local;
        row.engine.provider = "fixture-image".into();
        let mut store = Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        let store = Arc::new(Mutex::new(store));
        let catalog = fake::synthetic_catalog(
            store.clone(),
            std::slice::from_ref(&row),
            &BTreeMap::from([(row.key(), "http://127.0.0.1".into())]),
        );
        let vault = Arc::new(RecordingVault::new());
        let inventory = fake::synthetic_inventory(&vault, std::slice::from_ref(&row)).await;
        let clock = Arc::new(SystemClock);
        let routing = Arc::new(NoModuleRouting);
        let usage = Arc::new(Usage::new(store.clone(), READER.into()));
        let adapter = Arc::new(adapter);
        let objects = Arc::new(objects);
        let runner = Arc::new(AttemptRunner::new(
            RunnerServices {
                clock: clock.clone(),
                objects: objects.clone(),
                routing: routing.clone(),
                usage: usage.clone(),
                vault: Arc::new(ScopedVault::new(vault.clone())),
                inventory,
            },
            [(row.key(), adapter.clone() as Arc<dyn Engine>)].into(),
            vec![row.clone()],
            catalog,
            Config::default(),
        ));
        let jobs = Jobs::new(
            store.clone(),
            clock,
            vec![row.engine.clone()],
            LaneOptions::default(),
            objects.clone(),
            routing,
            Some(runner.clone()),
        );
        let scope = Arc::new(scope);
        let call = Arc::new(ToolCall::new("fixture-call".into(), scope.clone()));
        Self {
            row,
            store,
            usage,
            jobs,
            runner,
            scope,
            call,
            adapter,
            objects,
            vault,
        }
    }

    async fn submit(&self) -> String {
        self.jobs
            .submit_tool(
                &self.call,
                ToolSubmission::new(
                    "stamped-alfonso".into(),
                    Some("fixture-decision".into()),
                    self.row.engine.clone().into(),
                    ImageInput::new("a fox".into())
                        .with_size("1024x1024".into())
                        .with_format("image/png".into()),
                ),
            )
            .await
            .unwrap()
            .job_id
    }

    async fn settle(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.jobs.settle())
            .await
            .unwrap()
            .unwrap();
    }

    async fn status(&self, id: &str) -> JobStatus {
        self.jobs
            .status(TOOL_PRINCIPAL, StatusRequest::new(id.into()))
            .await
            .unwrap()
            .status
    }

    fn snapshot(&self) -> ToolJobSnapshot {
        let mut jobs = self.jobs.close_tool_call(&self.call).unwrap().unwrap();
        assert_eq!(jobs.len(), 1);
        jobs.remove(0)
    }

    async fn records(&self) -> Vec<UsageRecord> {
        self.usage
            .read(READER, UsageReadRequest::new(100))
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|entry| entry.record.unwrap())
            .collect()
    }

    fn sql(&self, sql: &str) {
        self.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(sql)
            .unwrap();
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

    async fn join_reports(&self) {
        let mut reports = std::mem::take(&mut *self.runner.reports.lock().unwrap());
        while let Some(joined) = reports.join_next().await {
            joined.unwrap();
        }
    }
}

#[tokio::test]
async fn paid_image_tool_refusal_uses_scope_attribution_without_touching_routing_or_vendor() {
    use crate::{
        budget::tests::{limit, Fake},
        catalog::{fake::RecordingCatalog, CatalogService},
        peers::fake::VaultCall,
    };
    use cortexkit_role_budget::Verdict;
    // The catalog is empty, so the image has no known price.
    let fake = Fake::new([Verdict::Refuse { limit: limit() }]).taking_unpriced();
    let mut f = Fixture::new(
        adapter(Ok(JobOutput::Image(ImageOutput::new(vec![png()])))),
        Scope::default(),
        OutputStore::default(),
    )
    .await;
    f.jobs = f.jobs.with_budget(
        fake.client(),
        Arc::new(CatalogService::new(
            f.store.clone(),
            Arc::new(RecordingCatalog::default()),
            crate::catalog::fake::ScriptedTrust::verified(),
        )),
    );
    f.call = Arc::new(
        ToolCall::new("fixture-call".into(), f.scope.clone())
            .with_budget_project("stamped-project".into()),
    );
    let error = f
        .jobs
        .submit_tool(
            &f.call,
            ToolSubmission::new(
                "stamped-alfonso".into(),
                Some("fixture-decision".into()),
                f.row.engine.clone().into(),
                ImageInput::new("a fox".into()).with_size("1024x1024".into()),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert!(f.scope.grant.lock().unwrap().is_none());
    assert!(f
        .vault
        .calls()
        .iter()
        .all(|call| matches!(call, VaultCall::List | VaultCall::Watch)));
    assert_eq!(f.adapter.sent.load(Ordering::SeqCst), 0);
    assert_eq!(f.count("jobs"), 0);
    let requests = fake.unpriced.lock().unwrap();
    assert_eq!(requests[0].agent_id.as_deref(), Some("stamped-alfonso"));
    assert_eq!(requests[0].project_id.as_deref(), Some("stamped-project"));
    assert_eq!(requests[0].decision_id.as_deref(), Some("fixture-decision"));
}

fn png() -> MediaValue {
    let data = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jU1sAAAAASUVORK5CYII=";
    let bytes = STANDARD.decode(data).unwrap();
    MediaValue::new(
        "image/png".into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(&bytes)),
    )
    .with_width(1)
    .with_height(1)
    .with_data(data.into())
}

fn adapter(reply: Result<JobOutput, EngineFailure>) -> Adapter {
    Adapter {
        sent: 0.into(),
        reply,
        before_reply: None,
        report_measurements: true,
    }
}

fn valid_image() -> Result<JobOutput, EngineFailure> {
    Ok(JobOutput::Image(ImageOutput::new(vec![png()])))
}

#[tokio::test]
async fn tool_status_keeps_bounded_provider_code_but_not_vendor_text() {
    for (provider_code, expected_code) in [
        ("not_allowed".to_owned(), Some("not_allowed")),
        ("x".repeat(129), None),
    ] {
        let f = Fixture::new(
            adapter(Err(EngineFailure::Classified {
                outcome: ClassifiedOutcome::Refused,
                message: "vendor echoed the submitted prompt".into(),
                provider_code: Some(provider_code),
                retry_after_ms: None,
            })),
            Scope::default(),
            OutputStore::default(),
        )
        .await;
        let id = f.submit().await;
        f.settle().await;
        let status = f
            .jobs
            .status(TOOL_PRINCIPAL, StatusRequest::new(id))
            .await
            .unwrap();
        let failure = status.failure.unwrap();
        assert_eq!(failure.code, "vendor_refused");
        assert_eq!(failure.message, "The provider refused the request.");
        assert_eq!(
            failure
                .detail
                .as_ref()
                .and_then(|detail| detail.get("provider_code"))
                .map(String::as_str),
            expected_code
        );
    }
}

#[tokio::test]
async fn a_failed_tool_job_says_whether_nothing_of_it_was_sent() {
    for unsent in [true, false] {
        let mut f = Fixture::new(
            adapter(Err(classified(ClassifiedOutcome::Unavailable, "down"))),
            Scope::default(),
            OutputStore::default(),
        )
        .await;
        if unsent {
            let call = ToolCall::new("fixture-call".into(), f.scope.clone());
            f.call = Arc::new(call.with_send_check(Arc::new(|| -> Result<(), Failure> {
                Err(Failure::new(
                    "catalog_unchecked".into(),
                    RefusalClass::Transient,
                    "fixture".into(),
                ))
            })));
        }
        f.submit().await;
        f.settle().await;
        assert_eq!(f.adapter.sent.load(Ordering::SeqCst), usize::from(!unsent));
        assert_eq!(is_unsent(&f.snapshot().status.failure.unwrap()), unsent);
    }
}

#[tokio::test]
async fn tool_start_after_close_cancels_once_without_start_or_vendor_send() {
    for cleanup_first in [false, true] {
        let f = Fixture::new(
            adapter(valid_image()),
            Scope {
                before_start: Some(Pause::default()),
                ..Scope::default()
            },
            OutputStore::default(),
        )
        .await;
        let id = f.submit().await;
        let pause = f.scope.before_start.as_ref().unwrap();
        tokio::time::timeout(Duration::from_secs(2), pause.entered.notified())
            .await
            .unwrap();
        assert_eq!(f.snapshot().status.status, JobStatus::Queued);
        if cleanup_first {
            f.jobs.cancel_queued_tool_jobs(&f.call).await.unwrap();
        }
        pause.resume.notify_one();
        f.settle().await;
        assert_eq!(f.status(&id).await, JobStatus::Cancelled);
        f.jobs.cancel_queued_tool_jobs(&f.call).await.unwrap();
        assert_eq!(f.count("usage_attempts"), 0);
        assert_eq!(f.adapter.sent.load(Ordering::SeqCst), 0);
        assert!(f.scope.observations.lock().unwrap().is_empty());
        let releases = f.scope.releases.lock().unwrap();
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].event_id, format!("{id}/1/finished"));
    }
}

#[tokio::test]
async fn tool_validation_rejects_bad_cardinality_and_foreign_object_before_storage() {
    let mut foreign = png().with_object_id("sibling-object".into());
    foreign.data = None;
    for images in [vec![], vec![png(), png()], vec![foreign]] {
        let f = Fixture::new(
            adapter(Ok(JobOutput::Image(ImageOutput::new(images)))),
            Scope::default(),
            OutputStore::default(),
        )
        .await;
        f.submit().await;
        f.settle().await;
        let snapshot = f.snapshot();
        assert_eq!(snapshot.status.status, JobStatus::Failed);
        assert_eq!(
            snapshot.status.failure.unwrap().code,
            "vendor_malformed_reply"
        );
        assert!(snapshot.reply.remote_reply);
        assert_eq!(f.objects.prepares.load(Ordering::SeqCst), 0);
        assert_eq!(f.count("object_job_references"), 0);
        assert!(f.scope.served.lock().unwrap().is_empty());
        let records = f.records().await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, UsageStatus::Failed);
        assert_eq!(records[0].measurements.len(), 1);
    }
}

#[tokio::test]
async fn tool_snapshot_marks_remote_reply_at_arrival_even_if_storage_fails() {
    for (reply_before_snapshot, local) in [(true, false), (false, false), (true, true)] {
        let f = Fixture::with_location(
            Adapter {
                before_reply: (!reply_before_snapshot).then(Pause::default),
                report_measurements: false,
                ..adapter(valid_image())
            },
            Scope::default(),
            OutputStore {
                pause: Some(Pause::default()),
                fail: true,
                ..OutputStore::default()
            },
            local,
        )
        .await;
        let id = f.submit().await;
        let storage = f.objects.pause.as_ref().unwrap();
        let first = f.adapter.before_reply.as_ref().unwrap_or(storage);
        tokio::time::timeout(Duration::from_secs(2), first.entered.notified())
            .await
            .unwrap();
        let snapshot = f.snapshot();
        assert_eq!(snapshot.status.status, JobStatus::Running);
        assert_eq!(snapshot.reply.remote_reply, reply_before_snapshot && !local);
        if !reply_before_snapshot {
            first.resume.notify_one();
            tokio::time::timeout(Duration::from_secs(2), storage.entered.notified())
                .await
                .unwrap();
        }
        storage.resume.notify_one();
        f.settle().await;
        assert_eq!(f.status(&id).await, JobStatus::Failed);
        let records = f.records().await;
        assert_eq!(records.len(), 1);
        assert!(records[0].measurements.is_empty());
        assert_eq!(snapshot.reply.remote_reply, reply_before_snapshot && !local);
        assert!(f.scope.served.lock().unwrap().is_empty());
    }
}

fn classified(outcome: ClassifiedOutcome, provider_code: &str) -> EngineFailure {
    EngineFailure::Classified {
        outcome,
        message: "fixture failure".into(),
        provider_code: Some(provider_code.into()),
        retry_after_ms: None,
    }
}

#[tokio::test]
async fn tool_snapshot_preserves_only_allowed_classified_provider_codes() {
    let passthrough = Failure::new(
        "vendor_refused".into(),
        RefusalClass::Permanent,
        "fixture failure".into(),
    )
    .with_detail([("provider_code".into(), "fixture_1".into())].into());
    for (error, vendor_code, spent, code) in [
        (
            classified(ClassifiedOutcome::Refused, "fixture_1"),
            Some("fixture_1"),
            false,
            "vendor_refused",
        ),
        (
            EngineFailure::Passthrough(passthrough),
            None,
            false,
            "vendor_refused",
        ),
        (
            classified(ClassifiedOutcome::Refused, "not a code"),
            None,
            false,
            "vendor_refused",
        ),
        (
            classified(ClassifiedOutcome::MalformedReply, "fixture_1"),
            None,
            true,
            "vendor_malformed_reply",
        ),
        (
            classified(ClassifiedOutcome::EmptyResult, "fixture_1"),
            None,
            true,
            "engine_empty_result",
        ),
    ] {
        let f = Fixture::new(
            adapter(Err(error)),
            Scope::default(),
            OutputStore::default(),
        )
        .await;
        let id = f.submit().await;
        f.settle().await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while f.jobs.tool_call(&id).is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let snapshot = f.snapshot();
        assert_eq!(snapshot.status.failure.unwrap().code, code);
        assert_eq!(snapshot.reply.provider_code.as_deref(), vendor_code);
        assert_eq!(snapshot.reply.remote_reply, spent);
        f.join_reports().await;
        assert_eq!(f.scope.samples.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn tool_reports_use_the_call_scope_and_speed_keeps_the_job_association_alive() {
    let f = Fixture::new(
        adapter(valid_image()),
        Scope {
            speed: Some(Pause::default()),
            groups: Some(vec!["engine_reports".into()]),
            ..Scope::default()
        },
        OutputStore::default(),
    )
    .await;
    let id = f.submit().await;
    f.settle().await;
    let speed = f.scope.speed.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(2), speed.entered.notified())
        .await
        .unwrap();
    assert_eq!(f.scope.live.load(Ordering::SeqCst), 3);
    assert_eq!(
        f.scope.observations.lock().unwrap()[0].kind,
        ObserveKind::AdmissionStarted
    );
    assert_eq!(*f.scope.served.lock().unwrap(), [format!("{id}/1")]);
    assert_eq!(f.scope.releases.lock().unwrap().len(), 1);
    assert_eq!(f.status(&id).await, JobStatus::Done);
    assert!(f.jobs.tool_call(&id).is_some());
    speed.resume.notify_one();
    f.join_reports().await;
    assert_eq!(f.scope.samples.load(Ordering::SeqCst), 1);
    let snapshot = f.snapshot();
    assert_eq!(snapshot.status.status, JobStatus::Done);
    assert!(snapshot.reply.remote_reply);
}

#[tokio::test]
async fn tool_failure_observation_uses_the_call_scope_then_releases_once() {
    let f = Fixture::new(
        adapter(Err(classified(ClassifiedOutcome::RateLimited, "retry"))),
        Scope {
            groups: Some(vec!["observe_backoff".into()]),
            ..Scope::default()
        },
        OutputStore::default(),
    )
    .await;
    f.submit().await;
    f.settle().await;
    let observed = f.scope.observations.lock().unwrap();
    assert_eq!(observed.len(), 2);
    assert_eq!(observed[0].kind, ObserveKind::AdmissionStarted);
    assert_eq!(observed[1].kind, ObserveKind::TransientBackoff);
    assert_eq!(f.scope.releases.lock().unwrap().len(), 1);
    assert!(!f.snapshot().reply.remote_reply);
}

#[tokio::test]
async fn tool_accounting_failure_does_not_park_and_startup_recovers_its_usage_once() {
    let f = Fixture::new(
        adapter(valid_image()),
        Scope::default(),
        OutputStore::default(),
    )
    .await;
    f.sql(
        "CREATE TRIGGER fail_usage_insert BEFORE INSERT ON usage_entries
           BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
    );
    f.submit().await;
    f.settle().await;
    let snapshot = f.snapshot();
    assert_eq!(snapshot.status.status, JobStatus::Failed);
    assert_eq!(
        snapshot.status.failure.unwrap().code,
        "attempt_accounting_failed"
    );
    assert!(snapshot.reply.remote_reply);
    assert_eq!(f.scope.releases.lock().unwrap().len(), 1);
    assert_eq!(f.count("usage_attempts"), 1);
    assert!(f.records().await.is_empty());

    f.sql("DROP TRIGGER fail_usage_insert");
    let restarted = Usage::new(f.store.clone(), READER.into());
    for _ in 0..2 {
        restarted.startup().await.unwrap();
        let records = f.records().await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, UsageStatus::Failed);
        assert_eq!(
            records[0].failure.as_ref().unwrap().code,
            "attempt_accounting_failed"
        );
        assert_eq!(
            records[0].caller.as_ref().unwrap().agent_id.as_deref(),
            Some("stamped-alfonso")
        );
    }
}
