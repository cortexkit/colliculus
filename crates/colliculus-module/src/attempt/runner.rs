use super::{
    outcome,
    tracking::{Activity, Progress, Tracked},
};
use crate::{
    catalog::CatalogService,
    config::Config,
    vault::{
        effective_key, report_provider_auth_failure, InventorySnapshot, ScopeMismatch,
        VaultInventory, VaultService,
    },
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    catalog::CatalogValue,
    clock::Clock,
    jobs::{normalize_tool_image, JobOrigin, JobRunner, RunJob, ToolJobTask},
    objects::ObjectService,
    privacy::MediaRules,
    routing::RoutingService,
    usage::UsageService,
};
use colliculus_engines::engine::{
    CancelError, CancelSlot, ClassifiedOutcome, Engine, EngineCredential, EngineFailure,
    EngineReport, EngineRequest, InvalidKeyRule,
};
use colliculus_engines::rows::{request_url, EngineKey, EngineRow};
use cortexkit_role_media::{
    bias::{privacy_for, trim_bias, BiasApplied},
    errors::{Failure, Refusal, RefusalClass},
    jobs::{JobInput, JobOutput},
    usage::{
        ChargeBasis, Measure, Measurement, MeasurementRole, Source, Unit, UsageRecord, UsageStatus,
    },
};
use cortexkit_role_routing::{
    engine_measurements::{EngineIdentity, EngineInput, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::sync::Notify;
use tokio::task::JoinSet;

pub struct RunnerServices {
    pub clock: Arc<dyn Clock>,
    pub objects: Arc<dyn ObjectService>,
    pub routing: Arc<dyn RoutingService>,
    pub usage: Arc<dyn UsageService>,
    pub vault: Arc<dyn VaultService>,
    pub inventory: VaultInventory,
}

/// The groups held, or, when no describe has arrived yet, routing's answer
/// asked for now and kept. A job reaches this only after routing admitted it,
/// so routing is up and a report must not be skipped just because the
/// describe asked for at startup had not landed. Empty only when routing
/// gives no describe within `timeout`.
async fn known_groups(
    groups: &Mutex<Option<Vec<String>>>,
    routing: &dyn RoutingService,
    timeout: Duration,
) -> Vec<String> {
    let held = groups.lock().unwrap().clone();
    if let Some(held) = held {
        return held;
    }
    match tokio::time::timeout(timeout, routing.capability_groups()).await {
        Ok(Some(fetched)) => groups.lock().unwrap().get_or_insert(fetched).clone(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;
    #[cfg(feature = "test-fakes")]
    use crate::vault::ScopedVault;
    use colliculus_core::{clock::SystemClock, objects::StubObjects};
    use colliculus_engines::rows::compiled_rows;
    use cortexkit_role_media::jobs::SubmitRequest;
    use cortexkit_role_routing::account::AccountForAnswer;
    use serde_json::json;

    struct Admission;
    #[async_trait]
    impl RoutingService for Admission {
        async fn live_admission(&self, job: &str) -> Result<AccountForAnswer, Refusal> {
            Ok(serde_json::from_value(json!({
                "admission":{"id":job,"state":"active"},
                "account":{"provider":"fixture","account_id":"account-fixture","credential_id":"fixture-credential","method":"api_key"},
                "pin":{"id":"pin-fixture","generation":1,"affinity_expires_at_ms":9999999999999_u64,"admission_valid_until_ms":9999999999999_u64,"lease_valid_until_ms":9999999999999_u64,"mode":"admit"},
                "reason":{"code":"headroom","decision_id":"decision-fixture","policy_version":"1","quota_age_band":"fresh"}
            })).unwrap())
        }
    }

    struct Usage;
    #[async_trait]
    impl UsageService for Usage {
        async fn attempt_started(&self, _: &str, _: &str, _: u32, _: u64) -> Result<(), Refusal> {
            Ok(())
        }
    }

    struct Vault(colliculus_engines::engine::KeyDescriptor);
    #[async_trait]
    impl VaultService for Vault {
        async fn get_scoped(&self, _: &str) -> Result<crate::vault::ScopedCredential, Refusal> {
            Ok(crate::vault::ScopedCredential {
                credential: cortexkit_claustrum_client::ResolvedCredential::new(
                    (65..81).collect(),
                    "1".into(),
                    None,
                ),
                descriptor: self.0.clone(),
            })
        }
        async fn list(&self) -> Result<Vec<crate::vault::ListedKey>, Refusal> {
            Ok(vec![crate::vault::ListedKey {
                credential_id: "fixture-credential".into(),
                provider_ids: vec!["future-provider".into()],
                fusiform_provider_id: None,
                usable: true,
                hosts: None,
            }])
        }
    }

    #[async_trait]
    impl crate::catalog::CatalogSource for Vault {
        async fn get(
            &self,
            _: &str,
            _: &str,
            _: &[String],
        ) -> Result<crate::catalog::CatalogAnswer, crate::catalog::CatalogError> {
            panic!("attempt checks must use only the stored catalog entry")
        }
    }

    #[cfg(feature = "test-fakes")]
    struct Probe(Mutex<Vec<String>>);
    #[cfg(feature = "test-fakes")]
    #[async_trait]
    impl Engine for Probe {
        async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
            Ok(1)
        }
        async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
            self.0.lock().unwrap().push(request.url);
            Err(colliculus_core::objects::not_implemented("probe finished"))
        }
    }

    #[tokio::test]
    #[cfg(feature = "test-fakes")]
    async fn same_model_under_two_providers_dispatches_to_its_adapter_and_url() {
        let probes = [
            Arc::new(Probe(Mutex::default())),
            Arc::new(Probe(Mutex::default())),
        ];
        let rows: Vec<_> = ["provider-a", "provider-b"]
            .into_iter()
            .enumerate()
            .map(|(index, provider)| {
                let mut row = compiled_rows().unwrap().remove(0);
                row.engine.provider = provider.into();
                row.engine.model = "shared-model".into();
                row.path = format!("endpoint-{index}");
                row
            })
            .collect();
        let adapters = rows
            .iter()
            .zip(&probes)
            .map(|(row, probe)| (row.key(), probe.clone() as Arc<dyn Engine>))
            .collect();
        let bases: BTreeMap<_, String> = rows
            .iter()
            .enumerate()
            .map(|(index, row)| (row.key(), format!("http://127.0.0.1/prefix-{index}")))
            .collect();
        let mut store = colliculus_core::store::Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        let catalog =
            crate::service::fake::synthetic_catalog(Arc::new(Mutex::new(store)), &rows, &bases);
        let vault = crate::peers::fake::RecordingVault::new();
        let inventory = crate::service::fake::synthetic_inventory(&vault, &rows).await;
        let runner = AttemptRunner::new(
            RunnerServices {
                clock: Arc::new(SystemClock),
                objects: Arc::new(StubObjects),
                routing: Arc::new(Admission),
                usage: Arc::new(Usage),
                vault: Arc::new(ScopedVault::new(Arc::new(vault))),
                inventory,
            },
            adapters,
            rows.clone(),
            catalog,
            Config::default(),
        );
        for row in rows {
            let job = RunJob {
                job_id: row.engine.provider.clone(), principal: "fixture".into(),
                request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"shared-model","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
                account_provider: row.engine.provider.clone(),
                engine: row.engine, decoded_duration_ms: Some(1), origin: None,
                budget_request_id: None,
            };
            runner
                .pending
                .lock()
                .unwrap()
                .insert(job.job_id.clone(), Pending::new(&job, None, Arc::default()));
            assert!(runner.send(&job).await.is_err());
        }
        assert_eq!(
            *probes[0].0.lock().unwrap(),
            ["http://127.0.0.1/prefix-0/endpoint-0"]
        );
        assert_eq!(
            *probes[1].0.lock().unwrap(),
            ["http://127.0.0.1/prefix-1/endpoint-1"]
        );
    }

    #[tokio::test]
    async fn production_unknown_provider_never_sends_with_invented_auth() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let server = wiremock::MockServer::start().await;
        let mut row = compiled_rows().unwrap().remove(0);
        row.engine.provider = "future-provider".into();
        let key = row.key();
        let adapters = [(key.clone(), row.adapter(Duration::from_secs(1)))].into();
        let mut store = colliculus_core::store::Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        colliculus_core::catalog::apply(
            &store,
            &key.1,
            &key.2,
            &crate::catalog::CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(0),
                value: CatalogValue::Entry(crate::catalog::CatalogEntry {
                    pricing: Default::default(),
                    decommissioned: false,
                    wire_api: Some(server.uri()),
                    price_states: row
                        .rate_keys
                        .iter()
                        .map(|key| (key.clone(), "priced".into()))
                        .collect(),
                }),
            },
        )
        .unwrap();
        let vault = Arc::new(Vault(Default::default()));
        let catalog = Arc::new(CatalogService::new(
            Arc::new(Mutex::new(store)),
            vault.clone(),
            crate::catalog::fake::ScriptedTrust::verified(),
        ));
        let inventory = VaultInventory::default();
        assert!(inventory.refresh(vault.as_ref()).await);
        let runner = AttemptRunner::new(
            RunnerServices {
                clock: Arc::new(SystemClock),
                objects: Arc::new(StubObjects),
                routing: Arc::new(Admission),
                usage: Arc::new(Usage),
                vault,
                inventory,
            },
            adapters,
            vec![row.clone()],
            catalog,
            Config::default(),
        );
        let job = RunJob {
            job_id: "future-provider-job".into(), principal: "fixture".into(),
            request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"gpt-transcribe","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
            account_provider: row.engine.provider.clone(),
            engine: row.engine, decoded_duration_ms: Some(1), origin: None,
            budget_request_id: None,
        };
        runner
            .pending
            .lock()
            .unwrap()
            .insert(job.job_id.clone(), Pending::new(&job, None, Arc::default()));
        let failure = runner.send(&job).await.unwrap_err();
        assert_eq!(failure.code, "credential_scope_mismatch");
        assert_eq!(failure.detail.unwrap()["reason"], "no_hosts");
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[cfg(all(test, feature = "test-fakes"))]
#[path = "checks_tests.rs"]
mod checks_tests;

#[cfg(all(test, feature = "test-fakes"))]
#[path = "tool_tests.rs"]
mod tool_tests;

#[derive(Clone)]
struct Pending {
    job: RunJob,
    tool: Option<ToolJobTask>,
    admission_id: Option<String>,
    record: Option<UsageRecord>,
    outcome: Option<Result<JobOutput, Failure>>,
    error: Option<EngineFailure>,
    record_version: Option<String>,
    invalid_key: Option<InvalidKeyRule>,
    deadline: Option<u64>,
    timer: Arc<Notify>,
    observation_stop: Arc<Notify>,
    observations_interrupted: Arc<AtomicBool>,
    speed: Option<Speed>,
    report_attempted: bool,
    vendor_cancel: Option<Arc<CancelSlot>>,
    joined: Arc<Notify>,
}

impl Pending {
    fn new(job: &RunJob, tool: Option<&ToolJobTask>, vendor_cancel: Arc<CancelSlot>) -> Self {
        Self {
            job: job.clone(),
            tool: tool.cloned(),
            admission_id: None,
            record: None,
            outcome: None,
            error: None,
            record_version: None,
            invalid_key: None,
            deadline: None,
            timer: Arc::new(Notify::new()),
            observation_stop: Arc::new(Notify::new()),
            observations_interrupted: Arc::new(AtomicBool::new(false)),
            speed: None,
            report_attempted: false,
            vendor_cancel: Some(vendor_cancel),
            joined: Arc::default(),
        }
    }
}

#[derive(Clone)]
struct Speed {
    started_at_ms: u64,
    wall_ms: Option<u64>,
    input: EngineInput,
}

pub struct AttemptRunner {
    services: RunnerServices,
    engines: BTreeMap<EngineKey, Arc<dyn Engine>>,
    rows: BTreeMap<EngineKey, EngineRow>,
    catalog: Arc<CatalogService>,
    privacy: MediaRules,
    config: Config,
    /// Routing's capability groups from the describe this instance holds;
    /// `None` until one has arrived, which is not the same as routing lacking
    /// every group.
    groups: Arc<Mutex<Option<Vec<String>>>>,
    pending: Mutex<BTreeMap<String, Pending>>,
    progress: Arc<Progress>,
    // Jobs whose task Jobs has joined but whose progress is still kept, because
    // accounting has not yet marked an aborted attempt ended.
    joined_jobs: Mutex<BTreeSet<String>>,
    stopped: AtomicBool,
    reports: Mutex<JoinSet<()>>,
    cancel_slots: Mutex<BTreeMap<String, Weak<CancelSlot>>>,
    cancel_tasks: Mutex<JoinSet<()>>,
}

impl AttemptRunner {
    pub fn new(
        services: RunnerServices,
        engines: BTreeMap<EngineKey, Arc<dyn Engine>>,
        rows: Vec<EngineRow>,
        catalog: Arc<CatalogService>,
        config: Config,
    ) -> Self {
        Self {
            services,
            engines,
            rows: rows.into_iter().map(|row| (row.key(), row)).collect(),
            catalog,
            privacy: config.privacy.clone().into(),
            config,
            groups: Arc::default(),
            pending: Mutex::default(),
            progress: Arc::default(),
            joined_jobs: Mutex::default(),
            stopped: AtomicBool::new(false),
            reports: Mutex::new(JoinSet::new()),
            cancel_slots: Mutex::default(),
            cancel_tasks: Mutex::new(JoinSet::new()),
        }
    }

    pub(crate) fn with_media_rules(mut self, rules: MediaRules) -> Self {
        self.privacy = rules;
        self
    }

    pub fn set_routing_groups(&self, groups: Vec<String>) {
        *self.groups.lock().unwrap() = Some(groups);
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.reports.lock().unwrap().abort_all();
    }

    pub async fn shutdown_work(&self) {
        for value in self.pending.lock().unwrap().values_mut() {
            if let Some(slot) = value.vendor_cancel.take() {
                slot.take();
            }
        }
        let mut reports = std::mem::take(&mut *self.reports.lock().unwrap());
        reports.shutdown().await;
        let mut cancels = std::mem::take(&mut *self.cancel_tasks.lock().unwrap());
        while cancels.join_next().await.is_some() {}
    }

    /// Cancel can acquire the slot before dispatch starts the attempt. A weak
    /// index lets both paths meet without retaining a key after either is done.
    pub fn vendor_cancel_slot(&self, id: &str) -> Arc<CancelSlot> {
        let mut slots = self.cancel_slots.lock().unwrap();
        if let Some(slot) = slots.get(id).and_then(Weak::upgrade) {
            return slot;
        }
        slots.retain(|_, slot| slot.strong_count() > 0);
        let slot = Arc::new(CancelSlot::default());
        slots.insert(id.into(), Arc::downgrade(&slot));
        slot
    }

    pub fn cancel_vendor(&self, job_id: &str, slot: &CancelSlot) {
        self.spawn_vendor_cancel(job_id, slot, None);
    }

    fn spawn_vendor_cancel(&self, job_id: &str, slot: &CancelSlot, joined: Option<Arc<Notify>>) {
        let Some(work) = slot.take() else { return };
        let mut tasks = self.cancel_tasks.lock().unwrap();
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let job_id = job_id.to_owned();
        tasks.spawn(async move {
            let cancel = async {
                if let Some(joined) = joined {
                    joined.notified().await;
                }
                work.await
            };
            match tokio::time::timeout(Duration::from_secs(5), cancel).await {
                Ok(Ok(())) => {}
                Ok(Err(CancelError::Status(status))) => {
                    tracing::warn!(job_id, status, "vendor cancel failed")
                }
                Ok(Err(CancelError::Refused)) => tracing::warn!(job_id, "vendor cancel refused"),
                Ok(Err(CancelError::Unavailable(fault))) => tracing::warn!(
                    job_id,
                    reason = fault.map(|fault| fault.as_str()),
                    "vendor cancel unavailable"
                ),
                Err(_) => tracing::warn!(job_id, "vendor cancel timed out"),
            }
        });
    }

    /// Drop progress only for attempts whose task Jobs has joined. An ended
    /// attempt whose task Jobs still owns stays tracked: the next barrier call
    /// will name it, and a missing entry would read as a task not yet polled,
    /// so that call would wait for progress that never comes.
    pub fn forget_joined(&self) {
        let mut joined = self.joined_jobs.lock().unwrap();
        let mut progress = self.progress.jobs.lock().unwrap();
        let mut pending = self.pending.lock().unwrap();
        joined.retain(|id| {
            // An aborted attempt stays until reaping finishes its accounting.
            if progress.get(id).is_some_and(|state| !state.ended) {
                return true;
            }
            progress.remove(id);
            pending.remove(id);
            false
        });
    }

    #[cfg(test)]
    pub(crate) fn tracks(&self, job: &str) -> bool {
        self.progress.jobs.lock().unwrap().contains_key(job)
    }

    pub fn active(&self, job: &str) -> bool {
        self.progress
            .jobs
            .lock()
            .unwrap()
            .get(job)
            .is_some_and(|state| !state.ended)
    }

    pub fn interrupt_observations(&self, job: &str) {
        if let Some(value) = self.pending.lock().unwrap().get(job) {
            value
                .observations_interrupted
                .store(true, Ordering::Release);
            value.observation_stop.notify_one();
        }
    }

    pub fn next_timer_ms(&self) -> Option<u64> {
        self.pending
            .lock()
            .unwrap()
            .values()
            .filter_map(|value| value.deadline)
            .min()
    }

    pub fn fire_timer(&self, now: u64) {
        for pending in self.pending.lock().unwrap().values_mut() {
            if pending.deadline.is_some_and(|due| due <= now) {
                pending.deadline = None;
                pending.timer.notify_one();
            }
        }
    }

    async fn wait_until(&self, id: &str, due: u64) {
        let timer = {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(id).unwrap();
            value.deadline = Some(due);
            value.timer = Arc::new(Notify::new());
            value.timer.clone()
        };
        if self.services.clock.now_ms() < due {
            timer.notified().await;
        }
    }

    fn clear_timer(&self, id: &str) {
        if let Some(value) = self.pending.lock().unwrap().get_mut(id) {
            value.deadline = None;
        }
    }

    fn routing<'a>(&'a self, tool: Option<&'a ToolJobTask>) -> &'a dyn RoutingService {
        match tool {
            Some(task) => task.call().routing(),
            None => self.services.routing.as_ref(),
        }
    }

    async fn observe(
        &self,
        id: &str,
        tool: Option<&ToolJobTask>,
        request: AccountObserveRequest,
    ) -> bool {
        let routing = self.routing(tool);
        if tool.is_some() {
            // The scoped handle owns report timeouts and retries.
            return routing.account_observe(request).await.is_ok();
        }
        let due = self
            .services
            .clock
            .now_ms()
            .saturating_add(self.config.renewal_retry_ms.max(1));
        let result = tokio::select! {
            result = routing.account_observe(request) => result.is_ok(),
            _ = self.wait_until(id, due) => false,
        };
        self.clear_timer(id);
        result
    }

    async fn release(&self, value: &Pending) {
        let job = &value.job;
        // The lane releases tool admissions once, regardless of which path
        // moves the row to a terminal state.
        if value.tool.is_none() && !job.engine.local {
            let admission = format!("{}/1", job.job_id);
            self.observe(
                &job.job_id,
                None,
                AccountObserveRequest::new(
                    format!("{admission}/finished"),
                    ObserveKind::RunFinished,
                )
                .with_admission_id(admission)
                .with_observed_at_ms(self.services.clock.now_ms()),
            )
            .await;
        }
    }

    async fn failure_observation(&self, value: &Pending) {
        let Some(error) = &value.error else {
            return;
        };
        let job = &value.job;
        if job.engine.local {
            return;
        }
        let ordinary_admission = format!("{}/1", job.job_id);
        let admission = value.admission_id.as_deref().unwrap_or(&ordinary_admission);
        let Some(request) =
            super::outcome::account_failure(error, admission, self.services.clock.now_ms())
        else {
            return;
        };
        if matches!(
            error,
            EngineFailure::Classified {
                outcome: ClassifiedOutcome::CredentialInvalid,
                ..
            }
        ) {
            if let (Some(version), Some(record)) = (&value.record_version, &value.record) {
                if let Some(credential) = &record.credential_ref {
                    match &value.invalid_key {
                        Some(InvalidKeyRule::Legacy) => {
                            let _ = report_provider_auth_failure(
                                self.services.vault.as_ref(),
                                credential,
                                version,
                                &job.engine.provider,
                                401,
                            )
                            .await;
                        }
                        // The vault records a key's rejection reply as an observation
                        // but accepts reports only for 401 and 403. Google's
                        // observation is a 400, so that key goes to routing only.
                        Some(InvalidKeyRule::Vault(evidence))
                            if matches!(evidence.status, 401 | 403) =>
                        {
                            if let Ok(version) = version.parse::<u64>() {
                                let _ = self
                                    .services
                                    .vault
                                    .report_auth_failure(credential, version, evidence.status)
                                    .await;
                            }
                        }
                        Some(InvalidKeyRule::Vault(_) | InvalidKeyRule::Never) | None => {}
                    }
                }
            }
        }
        let timeout = Duration::from_millis(self.config.renewal_retry_ms.max(1));
        let tool = value.tool.as_ref();
        let routing = self.routing(tool);
        let groups = if tool.is_some() {
            let held = self.groups.lock().unwrap().clone();
            match held {
                Some(groups) => groups,
                None => tokio::time::timeout(timeout, routing.capability_groups())
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default(),
            }
        } else {
            known_groups(&self.groups, routing, timeout).await
        };
        if !super::outcome::supports_account_failure(&groups, &request.kind) {
            return;
        }
        if tool.is_some() {
            self.observe(&job.job_id, tool, request).await;
            return;
        }
        // A failed observation cannot change the already committed outcome. Reuse
        // its event id so a delayed answer cannot produce a second observation.
        for retry in 0..=3 {
            if self.observe(&job.job_id, None, request.clone()).await {
                return;
            }
            if retry < 3 {
                self.wait_until(
                    &job.job_id,
                    self.services.clock.now_ms().saturating_add(1_000),
                )
                .await;
            }
        }
        eprintln!("routing failure observation was not acknowledged");
    }

    async fn complete(
        &self,
        id: &str,
        aborted_cancel: Option<Arc<CancelSlot>>,
    ) -> Result<(), Refusal> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(colliculus_core::objects::not_implemented("stopped attempt"));
        }
        let value = self.pending.lock().unwrap().get(id).unwrap().clone();
        if let Some(mut record) = value.record.clone() {
            record.finished_at_ms = self.services.clock.now_ms();
            let outcome = value.outcome.clone().unwrap_or_else(|| {
                Err(Failure::new(
                    "attempt_stopped".into(),
                    RefusalClass::Transient,
                    "attempt stopped before a reply".into(),
                ))
            });
            let finalized = self
                .services
                .usage
                .finalize_attempt(record, outcome)
                .await?;
            // Only the durable job result tells us whether the deadline expired
            // or whether the task stopped for another reason, such as a lost routing lease.
            if let Some(slot) = aborted_cancel {
                if finalized
                    .failure
                    .as_ref()
                    .is_some_and(|failure| failure.code == "deadline_exceeded")
                {
                    // Reaping can notice an abort before the scheduler has joined the task.
                    self.spawn_vendor_cancel(id, &slot, Some(value.joined.clone()));
                }
            }
            if !value.job.engine.local && finalized.status == UsageStatus::Done {
                // The job and its usage are already committed. Failing to mark
                // it served loses only routing's success report, so it must
                // not turn a finished job into a failed attempt.
                let ordinary_admission = format!("{}/1", value.job.job_id);
                if let Err(error) = self
                    .routing(value.tool.as_ref())
                    .mark_served(value.admission_id.as_deref().unwrap_or(&ordinary_admission))
                    .await
                {
                    tracing::warn!(
                        job_id = value.job.job_id,
                        code = error.code,
                        "served report not recorded"
                    );
                }
            }
            if !value.observations_interrupted.load(Ordering::Acquire) {
                tokio::select! {
                    biased;
                    _ = value.observation_stop.notified() => {},
                    _ = self.failure_observation(&value) => {},
                }
                self.clear_timer(id);
            }
            // Release the account before best-effort telemetry, so a slow or
            // refused report cannot hold the lease or reorder run_finished.
            self.release(&value).await;
            self.report_speed(&value, finalized);
            return Ok(());
        }
        self.release(&value).await;
        Ok(())
    }

    fn report_speed(&self, value: &Pending, finalized: UsageRecord) {
        let job = &value.job;
        let Some(speed) = &value.speed else { return };
        // Operator evaluations use admitted, accounted jobs without a selection
        // decision; reference clips must not become production speed samples.
        if job.origin.is_some() {
            return;
        }
        let Some(decision) = &job.request.decision_id else {
            return;
        };
        let held = self.groups.lock().unwrap().clone();
        let tool = value.tool.as_ref();
        if job.engine.local
            || (tool.is_some() && held.is_none())
            || held
                .as_ref()
                .is_some_and(|groups| !groups.iter().any(|group| group == "engine_reports"))
        {
            return;
        }
        {
            let mut pending = self.pending.lock().unwrap();
            let current = pending.get_mut(&job.job_id).unwrap();
            if current.report_attempted {
                return;
            }
            // Reaping an interrupted completion must not send a second sample.
            current.report_attempted = true;
        }
        let outcome = match finalized.status {
            UsageStatus::Done => "done",
            UsageStatus::Cancelled => "cancelled",
            UsageStatus::Ended => "ended",
            _ => "failed",
        };
        let request = EngineReportRequest::new(
            decision,
            job.request.kind.clone(),
            EngineIdentity::new(&job.account_provider, &job.engine.model),
            outcome,
            speed.input.clone(),
            speed
                .wall_ms
                .unwrap_or_else(|| finalized.finished_at_ms.saturating_sub(speed.started_at_ms)),
        );
        let timeout = Duration::from_millis(self.config.renewal_retry_ms.max(1));
        let ordinary_routing = self.services.routing.clone();
        let tool = tool.cloned();
        let groups = self.groups.clone();
        let mut reports = self.reports.lock().unwrap();
        while reports.try_join_next().is_some() {}
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        // Telemetry owns no job state and must never delay finish or cancel.
        // Keep its task owned so shutdown can abort and join it before restart.
        reports.spawn(async move {
            let routing: &dyn RoutingService = match &tool {
                Some(task) => task.call().routing(),
                None => ordinary_routing.as_ref(),
            };
            // With no describe held yet, the decision waits for one here, off
            // the finish path, rather than reading its absence as a refusal.
            if held.is_none()
                && !known_groups(&groups, routing, timeout)
                    .await
                    .iter()
                    .any(|group| group == "engine_reports")
            {
                return;
            }
            if !matches!(
                tokio::time::timeout(timeout, routing.engine_report(request)).await,
                Ok(Ok(_))
            ) {
                eprintln!("routing engine report was not acknowledged");
            }
        });
    }

    /// Jobs aborts its task after persisting cancellation, deadline or lapse. The
    /// retained reply snapshot lets the lifecycle owner finish accounting without
    /// detached tasks that could write after a replacement instance starts.
    pub async fn reap(&self) -> Result<(), Refusal> {
        {
            let mut tasks = self.cancel_tasks.lock().unwrap();
            while tasks.try_join_next().is_some() {}
        }
        let aborted: Vec<_> = self
            .progress
            .jobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, state)| state.aborted && !state.ended)
            .map(|(id, _)| id.clone())
            .collect();
        for id in aborted {
            // Explicit cancel already owns a reference if it is waiting for
            // core to join. Only the deadline path can send from reaping.
            let slot = self
                .pending
                .lock()
                .unwrap()
                .get_mut(&id)
                .and_then(|value| value.vendor_cancel.take());
            self.complete(&id, slot).await?;
            self.forget_tool_task(&id);
            self.progress
                .jobs
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .ended = true;
        }
        Ok(())
    }

    async fn execute(&self, job: &RunJob) -> Result<JobOutput, Failure> {
        let result = self.send(job).await;
        let tool = {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            if let Some(slot) = value.vendor_cancel.take() {
                slot.take();
            }
            let tool = value.tool.is_some();
            if tool
                && value.record.is_none()
                && result.as_ref().is_err_and(|e| e.code == "call_closed")
            {
                // There is no usage attempt to finalize, and the lane owns
                // the cancellation and the release of the unused admission.
                return result;
            }
            value.outcome = Some(result.clone());
            tool
        };
        if self.complete(&job.job_id, None).await.is_err() {
            if tool {
                // Never publish an unaccounted success. Startup recovers the
                // usage record from the durable start and the failure Jobs::finish commits.
                return Err(Failure::new(
                    "attempt_accounting_failed".into(),
                    RefusalClass::Transient,
                    "could not finalize attempt accounting".into(),
                ));
            }
            // Do not let Jobs commit an outcome alone after accounting failed.
            // Shutdown leaves the durable start for recovery at restart.
            eprintln!("attempt finalization failed; durable recovery required");
            std::future::pending::<()>().await;
        }
        result
    }

    fn forget_tool_task(&self, id: &str) {
        if let Some(value) = self.pending.lock().unwrap().get_mut(id) {
            value.tool = None;
        }
    }

    /// The vendor address, and the trust period of the catalog that named it.
    fn remote_url(
        &self,
        key: &EngineKey,
        account_provider: &str,
    ) -> Result<(String, Option<String>), Failure> {
        let inventory = self.services.inventory.snapshot();
        if inventory == InventorySnapshot::Unknown {
            return Err(Failure::new(
                "credential_unavailable".into(),
                RefusalClass::Transient,
                "credential inventory unavailable".into(),
            )
            .with_retry_after_ms(5_000));
        }
        if !inventory.usable_keys(&key.1).any(|listed| {
            listed
                .account_providers(&key.1)
                .any(|id| id == account_provider)
        }) {
            return Err(Failure::new(
                "credential_missing".into(),
                RefusalClass::Permanent,
                "no usable credential for engine provider".into(),
            ));
        }
        let row = self.rows.get(key).ok_or_else(|| {
            Failure::new(
                "internal".into(),
                RefusalClass::Transient,
                "engine row unavailable".into(),
            )
        })?;
        let record = self
            .catalog
            .record(&key.1, &key.2)
            .map_err(|error| engine_unavailable(error.reason()))?
            .ok_or_else(|| engine_unavailable("catalog_unavailable"))?;
        let trust_id = record.trust_id;
        let CatalogValue::Entry(entry) = record.value else {
            return Err(engine_unavailable("no_catalog"));
        };
        if entry.decommissioned {
            return Err(engine_unavailable("decommissioned"));
        }
        let Some(base) = entry.wire_api.as_ref() else {
            return Err(engine_unavailable("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(engine_unavailable("unpriced"));
        }
        // Retain this URL across the vault read, even if a refresh replaces the entry.
        Ok((request_url(base, row), trust_id))
    }

    async fn permit_send(&self, trust_id: Option<&str>) -> Result<(), Failure> {
        self.catalog
            .permit_send(trust_id)
            .await
            .map_err(|error| engine_unavailable(error.reason()))
    }

    async fn send(&self, job: &RunJob) -> Result<JobOutput, Failure> {
        let tool = self.pending.lock().unwrap()[&job.job_id].tool.clone();
        if let Some(task) = &tool {
            task.call()
                .while_open(|| Ok(()))
                .map_err(outcome::refusal)?;
        }
        // The person can tighten the setting while an accepted job is queued: the
        // change restarts this module, and the job is still queued afterwards.
        // Evaluation jobs ignore it, because the operator starts them by hand on
        // their own recordings to compare cloud engines.
        if job.origin != Some(JobOrigin::OperatorEval) {
            self.privacy
                .check(&job.request.kind, job.engine.local)
                .map_err(outcome::refusal)?;
        }
        let routing = self.routing(tool.as_ref());
        let key = (
            job.request.kind.clone(),
            job.engine.provider.clone(),
            job.request.model.clone(),
        );
        let engine = self.engines.get(&key).ok_or_else(|| {
            outcome::refusal(colliculus_core::objects::not_implemented("engine model"))
        })?;
        let (url, trust_id) = if job.engine.local {
            (String::new(), None)
        } else {
            self.remote_url(&key, &job.account_provider)?
        };
        let media = if let JobInput::Transcribe(input) = &job.request.input {
            if input.audio.object_id.is_some() {
                self.services
                    .objects
                    .resolve_input(&job.principal, &input.audio, "input.audio")
                    .await
                    .map_err(outcome::refusal)?
                    .1
            } else {
                STANDARD
                    .decode(input.audio.data.as_deref().unwrap_or_default())
                    .map_err(|_| {
                        Failure::new(
                            "invalid_params".into(),
                            RefusalClass::Permanent,
                            "invalid inline audio".into(),
                        )
                    })?
            }
        } else {
            vec![]
        };
        let mut request = EngineRequest {
            url,
            request: job.request.clone(),
            media,
            terms: vec![],
            credential: None,
            decoded_duration_ms: job.decoded_duration_ms.unwrap_or(0),
        };
        let mut applied = None;
        if let JobInput::Transcribe(input) = &mut request.request.input {
            if let Some(bias) = input.bias.take() {
                // Operator evaluation compares runs with and without names, so
                // it can send bias independently of the feature's privacy rule.
                let allowed = job.origin == Some(JobOrigin::OperatorEval)
                    || job.engine.local
                    || privacy_for(&self.config.privacy, &job.request.kind).bias_remote;
                let used = if allowed {
                    let max = job.engine.bias_limit.as_ref().map_or(0, |limit| limit.max);
                    let trimmed = trim_bias(&vec![1; bias.terms.len()], None, max);
                    request.terms = bias.terms.into_iter().take(trimmed.terms_used).collect();
                    trimmed
                } else {
                    BiasApplied::new(0, bias.terms.len(), false)
                };
                applied = Some(used);
            }
        }
        request.decoded_duration_ms = engine
            .decoded_duration_ms(&request)
            .await
            .map_err(outcome::refusal)?;
        if job
            .engine
            .max_duration_ms
            .is_some_and(|max| request.decoded_duration_ms > max)
        {
            return Err(Failure::new(
                "input_too_large".into(),
                RefusalClass::Permanent,
                "decoded audio exceeds the engine duration limit".into(),
            )
            .with_detail(
                [
                    ("field".into(), "input.audio".into()),
                    ("limit".into(), "max_duration_ms".into()),
                ]
                .into(),
            ));
        }
        let mut admission = None;
        let mut version = None;
        let mut invalid_key = None;
        if !job.engine.local {
            let live = routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
            self.permit_send(trust_id.as_deref()).await?;
            let credential = self
                .services
                .vault
                .get_scoped(&live.account.credential_id)
                .await
                .inspect_err(|refusal| {
                    let mut log = crate::logging::RequestLog::new(
                        "media.job_vault_read",
                        &job.principal,
                        &serde_json::json!({
                            "job_id": job.job_id, "decision_id": job.request.decision_id,
                            "provider": job.engine.provider, "model": job.engine.model,
                            "kind": job.request.kind,
                        }),
                    );
                    log.engine_kind = job.engine.kind.as_str().to_owned();
                    log.credential_id.clone_from(&live.account.credential_id);
                    log.refusal(refusal);
                })
                .map_err(outcome::refusal)?;
            let policy =
                effective_key(&job.engine.provider, &credential.descriptor).map_err(|reason| {
                    scope_mismatch(match reason {
                        ScopeMismatch::NoHosts => "no_hosts",
                        ScopeMismatch::NoAuth => "no_auth",
                    })
                })?;
            let allowed = reqwest::Url::parse(&request.url)
                .ok()
                .is_some_and(|url| url.host_str().is_some_and(|host| policy.allows_host(host)));
            if !allowed {
                return Err(scope_mismatch("host_not_allowed"));
            }
            let credential = credential.credential;
            invalid_key = Some(policy.invalid_key.clone());
            request.credential = Some(
                EngineCredential::new(
                    credential.expose().to_vec(),
                    policy.auth,
                    policy.invalid_key,
                )
                .with_hosts(policy.hosts),
            );
            version = Some(credential.record_version.clone());
            admission = Some(live);
            // A vault read can outlive its admission. Never persist a start or
            // send with an account whose admission expired during that read.
            let live = routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
            if admission.as_ref().unwrap().account.credential_id != live.account.credential_id {
                return Err(Failure::new(
                    "admission_lapsed".into(),
                    RefusalClass::Transient,
                    "routing credential changed before send".into(),
                ));
            }
            admission = Some(live);
        }
        let started = self.services.clock.now_ms();
        if let Some(task) = &tool {
            self.services
                .usage
                .attempt_started_tool(task, 1, started, admission.as_ref())
                .map_err(outcome::refusal)?;
        } else {
            self.services
                .usage
                .attempt_started(&job.principal, &job.job_id, 1, started)
                .await
                .map_err(outcome::refusal)?;
        }
        let scoped_admission = admission
            .as_ref()
            .filter(|_| tool.is_some())
            .map(|live| live.admission.id.clone());
        let mut record = UsageRecord::new(
            format!("{}/1", job.job_id),
            job.principal.clone(),
            job.engine.provider.clone(),
            job.engine.model.clone(),
            if job.engine.local {
                ChargeBasis::Local
            } else {
                ChargeBasis::Vendor
            },
            UsageStatus::Cancelled,
        )
        .with_job_id(job.job_id.clone())
        .with_times(started, started);
        // Selectors name price variants, and Astrocyte prices a selected record only
        // at a matching selector rate. Evaluation jobs cost the same as any other
        // job, so their record carries no evaluation-specific selector; with one,
        // their usage would go unpriced.
        if let Some(live) = &admission {
            record.credential_ref = Some(live.account.credential_id.clone());
        }
        {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.record = Some(record);
            value.record_version = version;
            value.invalid_key = invalid_key;
            value.admission_id.clone_from(&scoped_admission);
        }
        if admission.is_some() {
            let id = scoped_admission.unwrap_or_else(|| format!("{}/1", job.job_id));
            if !self
                .observe(
                    &job.job_id,
                    tool.as_ref(),
                    AccountObserveRequest::new(
                        format!("{id}/started"),
                        ObserveKind::AdmissionStarted,
                    )
                    .with_admission_id(id)
                    .with_run_id(&job.job_id)
                    .with_observed_at_ms(started),
                )
                .await
            {
                eprintln!("routing attempt start was not acknowledged");
            }
            // Starting can await a router response. Re-check immediately at the
            // send boundary as well as before accessing the vault.
            routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
            if let Err(failure) = self.permit_send(trust_id.as_deref()).await {
                // Nothing was sent, so the started attempt must leave no usage.
                self.services
                    .usage
                    .discard_attempt(&job.job_id)
                    .map_err(outcome::refusal)?;
                let mut pending = self.pending.lock().unwrap();
                pending.get_mut(&job.job_id).unwrap().record = None;
                return Err(failure);
            }
        }
        let duration = request.decoded_duration_ms;
        let mut input = EngineInput::default();
        if matches!(job.request.input, JobInput::Transcribe(_)) {
            input.duration_ms = Some(duration);
            input.bytes = Some(request.media.len() as u64);
        }
        self.pending
            .lock()
            .unwrap()
            .get_mut(&job.job_id)
            .unwrap()
            .speed = Some(Speed {
            started_at_ms: self.services.clock.now_ms(),
            wall_ms: None,
            input,
        });
        let due = self
            .services
            .clock
            .now_ms()
            .saturating_add(self.config.vendor_timeout_s.saturating_mul(1_000));
        let cancel = self.pending.lock().unwrap()[&job.job_id]
            .vendor_cancel
            .clone()
            .unwrap();
        let reply = tokio::select! {
            result = async {
                if job.budget_request_id.is_some() {
                    self.services.usage.mark_budget_sent(&job.job_id)?;
                }
                engine.run_with_cancel(request, &cancel).await
            } => result,
            _ = self.wait_until(&job.job_id, due) => {
                self.cancel_vendor(&job.job_id, &cancel);
                Ok(EngineReport::new(Err(EngineFailure::Classified {
                    outcome: ClassifiedOutcome::Unavailable, message: "vendor reply timed out".into(), provider_code: None, retry_after_ms: Some(5_000),
                }), None, None, duration))
            },
        };
        if let (Some(task), Ok(report)) = (&tool, &reply) {
            if !job.engine.local
                && matches!(
                    report.outcome,
                    Ok(_)
                        | Err(EngineFailure::Classified {
                            outcome: ClassifiedOutcome::EmptyResult
                                | ClassifiedOutcome::MalformedReply,
                            ..
                        })
                )
            {
                task.mark_remote_reply();
            }
        }
        self.clear_timer(&job.job_id);
        {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            if reply.is_err() {
                value.speed = None;
            } else if let Some(speed) = value.speed.as_mut() {
                speed.wall_ms = Some(
                    self.services
                        .clock
                        .now_ms()
                        .saturating_sub(speed.started_at_ms),
                );
            }
        }
        let mut report = reply.map_err(outcome::refusal)?;
        if let Ok(JobOutput::Transcribe(output)) = &mut report.outcome {
            // Adapters can trim further to satisfy the vendor's vocabulary limits.
            output.bias_applied = applied.map(|mut before| {
                if let Some(after) = output.bias_applied.take() {
                    before.terms_used = after.terms_used;
                    before.terms_dropped += after.terms_dropped;
                }
                before
            });
        }
        if let Ok(mut output) = report.outcome {
            // Validate transcript semantics before an oversized answer becomes
            // an opaque JSON object. Media limits are checked after externalizing.
            let checked = match (&job.request.input, &tool) {
                (JobInput::Image(input), Some(_)) => normalize_tool_image(input, &mut output)
                    .ok_or_else(|| EngineFailure::Classified {
                        outcome: ClassifiedOutcome::MalformedReply,
                        message: "engine returned an invalid image".into(),
                        provider_code: None,
                        retry_after_ms: None,
                    })
                    .map(|_| ()),
                _ if matches!(output, JobOutput::Transcribe(_)) => outcome::check_output(&output),
                _ => Ok(()),
            };
            report.outcome = match checked {
                Err(error) => Err(error),
                Ok(()) => {
                    // Storage can fail after the vendor has billed the reply, so
                    // keep the report intact until its usage has been recorded.
                    self.services
                        .objects
                        .prepare_output(&job.principal, &job.job_id, output)
                        .await
                        .map_err(|error| EngineFailure::Passthrough(outcome::refusal(error)))
                        .and_then(|output| outcome::check_output(&output).map(|_| output))
                }
            };
        }
        let has_reply = report.outcome.is_ok()
            || matches!(
                &report.outcome,
                Err(EngineFailure::Classified {
                    outcome: ClassifiedOutcome::EmptyResult | ClassifiedOutcome::MalformedReply,
                    ..
                })
            );
        let measurements = if has_reply {
            report
                .measurements
                .filter(|values| !values.is_empty())
                .unwrap_or_else(|| {
                    if matches!(job.request.input, JobInput::Transcribe(_)) {
                        vec![Measurement::new(
                            MeasurementRole::InputAudio,
                            Unit::Second,
                            outcome::seconds(duration),
                            Measure::Observed,
                            Source::ProviderMeasured,
                        )]
                    } else {
                        vec![]
                    }
                })
        } else {
            report.measurements.unwrap_or_default()
        };
        if let (
            Some(task),
            Err(EngineFailure::Classified {
                outcome:
                    ClassifiedOutcome::CredentialInvalid
                    | ClassifiedOutcome::Billing
                    | ClassifiedOutcome::RateLimited
                    | ClassifiedOutcome::Refused
                    | ClassifiedOutcome::Unavailable,
                provider_code: Some(code),
                ..
            }),
        ) = (&tool, &report.outcome)
        {
            task.record_classified_provider_code(code);
        }
        let mut pending = self.pending.lock().unwrap();
        let value = pending.get_mut(&job.job_id).unwrap();
        let record = value.record.as_mut().unwrap();
        record.measurements = measurements;
        record.selectors = report.selectors;
        if !job.engine.local {
            record.vendor_request_id = report.vendor_request_id;
        }
        value.error = report.outcome.as_ref().err().cloned();
        report.outcome.map_err(|error| outcome::failure(&error))
    }

    async fn run_job(&self, job: RunJob, tool: Option<&ToolJobTask>) -> Result<JobOutput, Failure> {
        let vendor_cancel = self.vendor_cancel_slot(&job.job_id);
        self.pending
            .lock()
            .unwrap()
            .insert(job.job_id.clone(), Pending::new(&job, tool, vendor_cancel));
        self.progress
            .jobs
            .lock()
            .unwrap()
            .insert(job.job_id.clone(), Activity::default());
        let result = Tracked {
            future: Box::pin(self.execute(&job)),
            progress: self.progress.clone(),
            job: job.job_id.clone(),
        }
        .await;
        self.forget_tool_task(&job.job_id);
        result
    }
}

fn engine_unavailable(reason: &str) -> Failure {
    let transient = crate::catalog::transient(reason);
    let mut failure = Failure::new(
        "engine_unavailable".into(),
        if transient {
            RefusalClass::Transient
        } else {
            RefusalClass::Permanent
        },
        crate::catalog::message(reason).into(),
    )
    .with_detail([("reason".into(), reason.into())].into());
    if transient {
        failure.retry_after_ms = Some(5_000);
    }
    failure
}

fn scope_mismatch(reason: &str) -> Failure {
    Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this request".into(),
    )
    .with_detail([("reason".into(), reason.into())].into())
}

#[async_trait]
impl JobRunner for AttemptRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.run_job(job, None).await
    }

    async fn run_tool(&self, job: RunJob, task: &ToolJobTask) -> Result<JobOutput, Failure> {
        self.run_job(job, Some(task)).await
    }

    async fn settle(&self, dispatched: &[String]) -> Vec<String> {
        loop {
            let changed = self.progress.changed.notified();
            self.reap()
                .await
                .expect("attempt accounting requires recovery");
            let paused = {
                let jobs = self.progress.jobs.lock().unwrap();
                if dispatched.iter().all(|id| {
                    jobs.get(id)
                        .is_some_and(|state| state.ended || state.paused)
                }) {
                    Some(
                        dispatched
                            .iter()
                            .filter(|id| jobs.get(*id).is_some_and(|state| !state.ended))
                            .cloned()
                            .collect(),
                    )
                } else {
                    None
                }
            };
            if let Some(paused) = paused {
                return paused;
            }
            changed.await;
        }
    }

    fn joined(&self, job: &str) {
        if let Some(value) = self.pending.lock().unwrap().get(job) {
            value.joined.notify_one();
        }
        self.joined_jobs.lock().unwrap().insert(job.to_owned());
    }
}
