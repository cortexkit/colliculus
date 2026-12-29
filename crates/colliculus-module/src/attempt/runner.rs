use super::outcome;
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
    jobs::{
        deadline_exceeded, mark_unsent, normalize_tool_image, Attempt, JobRunner, Progress, RunJob,
        ToolJobTask, VendorWork,
    },
    objects::ObjectService,
    privacy::MediaRules,
    routing::{
        other_key::{self, Replacement, SearchStart},
        RoutingService, REPORT_WAIT_MS,
    },
    usage::UsageService,
};
use colliculus_engines::engine::{
    CancelError, CancelSlot, ClassifiedOutcome, Engine, EngineCredential, EngineFailure,
    EngineReport, EngineRequest, InvalidKeyRule, VendorJob,
};
use colliculus_engines::rows::{request_url, EngineKey, EngineRow};
use cortexkit_role_media::{
    bias::{drop_bias, privacy_for, trim_bias, BiasApplied, Privacy},
    describe::Engine as EngineFacts,
    errors::{Failure, Refusal, RefusalClass},
    jobs::{JobInput, JobOutput},
    usage::{
        ChargeBasis, Measure, Measurement, MeasurementRole, Source, Unit, UsageRecord, UsageStatus,
    },
};
use cortexkit_role_routing::{
    account::AccountForAnswer,
    engine_measurements::{EngineIdentity, EngineInput, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use std::{
    collections::BTreeMap,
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

const REPORT_WAIT: Duration = Duration::from_millis(REPORT_WAIT_MS);
/// A timer that comes later than this has waited for a computer that slept.
const OVERSLEPT_MS: u64 = 10_000;
/// How long an accepted job is asked about at least after the computer woke up, or after
/// this program started: ten minutes, and one for the pause before the first question.
const AFTER_WAKING_MS: u64 = 11 * 60 * 1_000;
/// Right after a start the vault may not answer yet.
const KEY_RETRY_MS: u64 = 5_000;

/// The optional reports that routing takes now. The ordinary route answers
/// from the describe its peer keeps current, and asks routing when it holds
/// none yet: routing admitted the job, so it is up, and a report must not be
/// skipped just because the describe asked for at startup had not landed. A
/// tool call's route answers from what was found out when it was opened. Empty
/// when neither gives an answer in time.
async fn offered(routing: &dyn RoutingService) -> Vec<String> {
    tokio::time::timeout(REPORT_WAIT, routing.capability_groups())
        .await
        .ok()
        .flatten()
        .unwrap_or_default()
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

    #[test]
    fn only_a_local_engine_without_a_bias_limit_keeps_names_for_repair() {
        use cortexkit_role_media::{
            bias::{Bias, BiasLimit, BiasTerm, BiasUnit, MediaPrivacy, PrivacyRule},
            describe::{Kind, LatencyClass},
            jobs::TranscribeInput,
            objects::MediaValue,
        };

        let privacy = Privacy::from([(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
        )]);
        for (local, limit) in [
            (true, None),
            (false, None),
            (true, Some(1)),
            (false, Some(1)),
        ] {
            let mut facts = EngineFacts::new(
                Kind::Transcribe,
                "example".into(),
                "example-model".into(),
                local,
                vec!["audio/wav".into()],
                LatencyClass::Interactive,
            );
            facts.bias_limit = limit.map(|max| BiasLimit::new(BiasUnit::Phrase, max));
            let bias = Bias::new(vec![BiasTerm::new("Fusiform".into(), 1.0)]);
            let mut request = EngineRequest {
                url: String::new(),
                request: SubmitRequest::new(
                    "example-job".into(),
                    Kind::Transcribe,
                    JobInput::Transcribe(
                        TranscribeInput::new(MediaValue::new("audio/wav".into(), 1, String::new()))
                            .with_bias(bias.clone().with_prompt("private prompt".into())),
                    ),
                    "example-model".into(),
                ),
                media: vec![],
                terms: vec![],
                credential: None,
                decoded_duration_ms: 0,
                vendor_job: None,
            };
            let applied = choose_names(&facts, &privacy, &mut request).unwrap();
            let JobInput::Transcribe(input) = request.request.input else {
                unreachable!()
            };
            assert_eq!(input.bias, (local && limit.is_none()).then_some(bias));
            assert_eq!(request.terms.len(), usize::from(limit.is_some()));
            assert_eq!(applied.terms_dropped, usize::from(limit.is_none()));
            assert!(!applied.prompt_used);
        }
    }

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
                attempt: Attempt::new(row.engine.provider.clone()), deadline_at_ms: None,
                request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"shared-model","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
                account_provider: row.engine.provider.clone(),
                engine: row.engine, decoded_duration_ms: Some(1), origin: None,
                budget_request_id: None, key_check: None, vendor_work: None,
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
            attempt: Attempt::new("future-provider-job".into()), deadline_at_ms: None,
            request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"gpt-transcribe","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
            account_provider: row.engine.provider.clone(),
            engine: row.engine, decoded_duration_ms: Some(1), origin: None,
            budget_request_id: None, key_check: None, vendor_work: None,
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
    /// The adapter has got the request. Whatever fails from then on may have
    /// reached the provider.
    sent: bool,
    /// The provider has the job, and what it takes to ask about it is saved. So a
    /// later process can go on with it.
    accepted: Arc<AtomicBool>,
    vendor_cancel: Option<Arc<CancelSlot>>,
}

/// A provider's key as it was read for one attempt.
struct ReadKey {
    credential: EngineCredential,
    record_version: String,
    invalid_key: InvalidKeyRule,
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
            // A job that is taken up again was sent long ago. Taking it for unsent
            // would have it made, and paid, a second time.
            sent: job.vendor_work.is_some(),
            accepted: Arc::new(AtomicBool::new(job.vendor_work.is_some())),
            vendor_cancel: Some(vendor_cancel),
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
    /// The attempts that have begun and not ended. An aborted one stays here
    /// until its accounting is finished.
    pending: Mutex<BTreeMap<String, Pending>>,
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
            pending: Mutex::default(),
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

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.reports.lock().unwrap().abort_all();
    }

    pub async fn shutdown_work(&self) {
        // The next start goes on with the jobs that it can ask about. The others are
        // lost, so their providers needn't finish them.
        let lost: Vec<_> = self
            .pending
            .lock()
            .unwrap()
            .iter_mut()
            .filter_map(|(id, value)| {
                let slot = value.vendor_cancel.take()?;
                (!value.accepted.load(Ordering::Acquire)).then(|| (id.clone(), slot))
            })
            .collect();
        for (id, slot) in lost {
            let mut tasks = self.cancel_tasks.lock().unwrap();
            Self::spawn_cancel(&mut tasks, &id, &slot, None);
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

    fn spawn_vendor_cancel(&self, job_id: &str, slot: &CancelSlot, aborted: Option<Arc<Attempt>>) {
        let mut tasks = self.cancel_tasks.lock().unwrap();
        // The shutdown decides about the cancels that are left then.
        if !self.stopped.load(Ordering::Acquire) {
            Self::spawn_cancel(&mut tasks, job_id, slot, aborted);
        }
    }

    fn spawn_cancel(
        tasks: &mut JoinSet<()>,
        job_id: &str,
        slot: &CancelSlot,
        aborted: Option<Arc<Attempt>>,
    ) {
        let Some(work) = slot.take() else { return };
        let job_id = job_id.to_owned();
        tasks.spawn(async move {
            let cancel = async {
                if let Some(attempt) = aborted {
                    attempt.joined().await;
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

    /// The job's attempt, from its first step until its accounting is finished.
    pub fn attempt(&self, job: &str) -> Option<Arc<Attempt>> {
        self.pending
            .lock()
            .unwrap()
            .get(job)
            .map(|value| value.job.attempt.clone())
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
        let due = self.services.clock.now_ms().saturating_add(REPORT_WAIT_MS);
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
            let admission = match &value.admission_id {
                Some(id) => id.clone(),
                None => self
                    .routing(None)
                    .live_admission(&job.job_id)
                    .await
                    .map_or_else(
                        |_| format!("{}/1", job.job_id),
                        |answer| answer.admission.id,
                    ),
            };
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
        if value.accepted.load(Ordering::Acquire)
            && matches!(
                error,
                EngineFailure::Classified {
                    outcome: ClassifiedOutcome::RateLimited,
                    ..
                }
            )
        {
            // This limit is for questions about a job. New jobs aren't held back by it.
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
        let tool = value.tool.as_ref();
        let groups = offered(self.routing(tool)).await;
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

    async fn complete(&self, id: &str, aborted: bool) -> Result<(), Refusal> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(colliculus_core::objects::not_implemented("stopped attempt"));
        }
        let value = self.pending.lock().unwrap().get(id).unwrap().clone();
        if let Some(mut record) = value.record.clone() {
            record.finished_at_ms = self.services.clock.now_ms();
            record.incomplete = value.sent
                && (value.accepted.load(Ordering::Acquire)
                    || !matches!(
                        value.error.as_ref(),
                        Some(
                            EngineFailure::NoConnection(_)
                                | EngineFailure::Classified {
                                    outcome: ClassifiedOutcome::CredentialInvalid
                                        | ClassifiedOutcome::RateLimited
                                        | ClassifiedOutcome::Billing
                                        | ClassifiedOutcome::Refused,
                                    ..
                                }
                        )
                    ));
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
            if finalized.status != UsageStatus::Done {
                // A job closes its file references when it ends, and its attempt
                // is stopped only then. A file stored in between would stay for
                // a day. Nothing is stored any more now, so close them again.
                if let Err(error) = self
                    .services
                    .objects
                    .job_ended(id, finalized.finished_at_ms)
                    .await
                {
                    tracing::warn!(
                        job_id = id,
                        code = error.code,
                        "files of an ended job were not let go"
                    );
                }
            }
            // Nobody waits for the provider's work any more. An explicit cancel may
            // have emptied the slot already.
            if let Some(slot) = value.vendor_cancel.as_ref().filter(|_| aborted) {
                // The scheduler may not have joined the aborted task yet.
                self.spawn_vendor_cancel(id, slot, Some(value.job.attempt.clone()));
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
        if job.engine.local {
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
        let ordinary_routing = self.services.routing.clone();
        let tool = value.tool.clone();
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
            // Asked here, off the finish path, because routing may have to
            // describe itself first.
            if !offered(routing)
                .await
                .iter()
                .any(|group| group == "engine_reports")
            {
                return;
            }
            if !matches!(
                tokio::time::timeout(REPORT_WAIT, routing.engine_report(request)).await,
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
        let attempts: Vec<_> = self
            .pending
            .lock()
            .unwrap()
            .values()
            .map(|value| value.job.attempt.clone())
            .collect();
        for attempt in attempts {
            self.clean_up(&attempt).await?;
        }
        Ok(())
    }

    /// Finish an aborted attempt, or wait until the caller that has already
    /// begun with it is done.
    async fn clean_up(&self, attempt: &Arc<Attempt>) -> Result<(), Refusal> {
        if attempt.progress() != Progress::Aborted {
            return Ok(());
        }
        let Some(cleanup) = attempt.clean_up().await else {
            return Ok(());
        };
        self.complete(attempt.job_id(), true).await?;
        self.pending.lock().unwrap().remove(attempt.job_id());
        cleanup.finish();
        Ok(())
    }

    async fn execute(&self, job: &RunJob) -> Result<JobOutput, Failure> {
        let mut result = match &job.vendor_work {
            Some(work) => self.take_up(job, work).await,
            None => self.send(job).await,
        };
        let stopped = self.stopped.load(Ordering::Acquire);
        // While the program stops, the shutdown decides about the cancel.
        let slot = (result.is_ok() || !stopped)
            .then(|| {
                let mut pending = self.pending.lock().unwrap();
                pending.get_mut(&job.job_id).unwrap().vendor_cancel.take()
            })
            .flatten();
        if let Some(slot) = slot {
            if result.is_err() {
                // The provider may still be working on it.
                self.cancel_vendor(&job.job_id, &slot);
            } else {
                slot.take();
            }
        }
        let (tool, sent) = {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            let tool = value.tool.is_some();
            if tool
                && value.record.is_none()
                && result.as_ref().is_err_and(|e| e.code == "call_closed")
            {
                // There is no usage attempt to finalize, and the lane owns
                // the cancellation and the release of the unused admission.
                return result;
            }
            if tool && !value.sent {
                if let Err(failure) = &mut result {
                    mark_unsent(failure);
                }
            }
            value.outcome = Some(result.clone());
            (tool, value.sent)
        };
        if let Err(error) = self.complete(&job.job_id, false).await {
            // While the program stops, nothing is decided: the next start goes on with
            // the job, or ends it.
            if tool && !self.stopped.load(Ordering::Acquire) {
                // Never publish an unaccounted success. Startup recovers the
                // usage record from the durable start and the failure Jobs::finish commits.
                let mut failure = Failure::new(
                    "attempt_accounting_failed".into(),
                    RefusalClass::Transient,
                    "could not finalize attempt accounting".into(),
                );
                if let Some(reason) = error
                    .detail
                    .members
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                {
                    failure = failure.with_detail([("reason".into(), reason.into())].into());
                }
                if !sent || job.engine.local {
                    mark_unsent(&mut failure);
                }
                return Err(failure);
            }
            // Do not let Jobs commit an outcome alone after accounting failed.
            // Shutdown leaves the durable start for recovery at restart.
            eprintln!("attempt finalization failed; durable recovery required");
            std::future::pending::<()>().await;
        }
        result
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
        if inventory
            .account_keys(&key.1, account_provider)
            .next()
            .is_none()
        {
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

    /// Nothing was sent, so the started attempt must leave no usage.
    fn discard_unsent(&self, id: &str) -> Result<(), Failure> {
        self.services
            .usage
            .discard_attempt(id)
            .map_err(outcome::refusal)?;
        self.pending.lock().unwrap().get_mut(id).unwrap().record = None;
        Ok(())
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
        self.privacy
            .check(&job.request.kind, job.engine.local)
            .map_err(outcome::refusal)?;
        let routing = self.routing(tool.as_ref());
        let key = engine_key(job);
        let engine = self.engines.get(&key).ok_or_else(|| {
            outcome::refusal(colliculus_core::objects::not_implemented("engine model"))
        })?;
        let (url, trust_id) = if job.engine.local {
            (String::new(), None)
        } else {
            self.remote_url(&key, &job.account_provider)?
        };
        let media_input = match &job.request.input {
            JobInput::Transcribe(input) => Some((&input.audio, "input.audio")),
            JobInput::Video(input)
                if self
                    .rows
                    .get(&key)
                    .is_some_and(|row| row.video_reference_count == Some(1)) =>
            {
                let [picture] = input.references.as_deref().unwrap_or_default() else {
                    return Err(invalid_media("input.references"));
                };
                if input.aspect_ratio.is_some() {
                    return Err(invalid_media("input.aspect_ratio"));
                }
                Some((picture, "input.references[0]"))
            }
            _ => None,
        };
        let media = if let Some((input, field)) = media_input {
            if input.object_id.is_some() {
                self.services
                    .objects
                    .resolve_input(&job.principal, input, field)
                    .await
                    .map_err(outcome::refusal)?
                    .1
            } else {
                STANDARD
                    .decode(input.data.as_deref().unwrap_or_default())
                    .map_err(|_| invalid_media(field))?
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
            vendor_job: None,
        };
        let applied = choose_names(&job.engine, &self.config.privacy, &mut request);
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
        let mut spend_allowed = job.budget_request_id.is_some();
        let mut version = None;
        let mut invalid_key = None;
        if !job.engine.local {
            let mut live = routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
            self.permit_send(trust_id.as_deref()).await?;
            // Only routing's answer tells which key pays, if there are several, and
            // that key may have a spending limit of its own.
            if let Some(check) = &job.key_check {
                let clock = self.services.clock.as_ref();
                let now = tokio::time::Instant::now();
                let mut start =
                    SearchStart::from(now + cortexkit_role_budget::NEW_SPEND_CHECK_WAIT);
                if tool.is_none() {
                    if let Some(progress) = routing.job_key_search(&live.admission.id).await {
                        start.deadline = now
                            + Duration::from_millis(
                                progress.deadline_ms.saturating_sub(clock.now_ms()),
                            );
                        start.earlier = Some((progress.first_refusal, progress.limited_keys));
                    }
                }
                let checked = other_key::check(
                    &mut check.clone(),
                    routing,
                    clock,
                    &mut live,
                    start,
                    |replacement: Replacement| {
                        let tool = tool.as_ref();
                        async move {
                            if let Some(tool) = tool {
                                let task = tool.clone();
                                let previous = replacement.current_id.clone();
                                tool.call()
                                    .routing()
                                    .replace_scoped_key(
                                        replacement,
                                        Box::new(move |grant| {
                                            task.replace_admission(&previous, grant)
                                        }),
                                    )
                                    .await
                            } else {
                                routing.replace_job_key(replacement).await
                            }
                        }
                    },
                    |_, _, _| std::future::ready(()),
                )
                .await;
                self.pending
                    .lock()
                    .unwrap()
                    .get_mut(&job.job_id)
                    .unwrap()
                    .admission_id = Some(live.admission.id.clone());
                spend_allowed |= checked?;
            }
            let key = self
                .read_key(job, &live.account.credential_id, &request.url)
                .await?;
            request.credential = Some(key.credential);
            version = Some(key.record_version);
            invalid_key = Some(key.invalid_key);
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
        let admission_id = admission.as_ref().map(|live| live.admission.id.clone());
        let record = started_record(job, started, admission.as_ref());
        {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.record = Some(record);
            value.record_version = version;
            value.invalid_key = invalid_key;
            value.admission_id.clone_from(&admission_id);
        }
        if admission.is_some() {
            let id = admission_id.expect("a remote attempt has a routing admission");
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
                self.discard_unsent(&job.job_id)?;
                return Err(failure);
            }
            // Routing and the catalog can take longer than the job has left.
            if job
                .deadline_at_ms
                .is_some_and(|deadline| deadline <= self.services.clock.now_ms())
            {
                self.discard_unsent(&job.job_id)?;
                return Err(deadline_exceeded());
            }
            // The price can have risen since the person approved it, for as long
            // as the job has waited in the queue.
            if let Some(Err(failure)) = tool.as_ref().map(|task| task.call().check_send()) {
                self.discard_unsent(&job.job_id)?;
                return Err(failure);
            }
        }
        let mut input = EngineInput::default();
        if matches!(job.request.input, JobInput::Transcribe(_)) {
            input.duration_ms = Some(request.decoded_duration_ms);
            input.bytes = Some(request.media.len() as u64);
        }
        let now = self.services.clock.now_ms();
        let due = now.saturating_add(self.time_limit_ms(&**engine, &request));
        let accepted = {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.speed = Some(Speed {
                started_at_ms: now,
                wall_ms: None,
                input,
            });
            value.accepted.clone()
        };
        if let Some(admission) = admission {
            let work = VendorWork {
                reference: String::new(),
                url: request.url.clone(),
                admission,
                started_at_ms: started,
            };
            let usage = self.services.usage.clone();
            let id = job.job_id.clone();
            request = request.with_vendor_job(VendorJob::new(None, move |reference| {
                let work = VendorWork {
                    reference: reference.to_owned(),
                    ..work.clone()
                };
                usage.save_vendor_work(&id, &work)?;
                accepted.store(true, Ordering::Release);
                Ok(())
            }));
        }
        if !job.engine.local {
            self.services
                .usage
                .mark_attempt_sent(&job.job_id, spend_allowed)
                .map_err(outcome::refusal)?;
        }
        self.pending
            .lock()
            .unwrap()
            .get_mut(&job.job_id)
            .unwrap()
            .sent = true;
        self.receive(job, tool.as_ref(), &**engine, request, applied, due)
            .await
    }

    /// Goes on with a job that its provider accepted from an earlier process. It asks
    /// under the same number and the same permission, and sends nothing new: no media,
    /// no spending check and no question to routing or the catalog.
    async fn take_up(&self, job: &RunJob, work: &VendorWork) -> Result<JobOutput, Failure> {
        let account = &work.admission.account;
        let tool = {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.record = Some(started_record(
                job,
                work.started_at_ms,
                Some(&work.admission),
            ));
            value.admission_id = Some(work.admission.admission.id.clone());
            value.tool.clone()
        };
        let engine = self.engines.get(&engine_key(job)).ok_or_else(|| {
            Failure::new(
                "module_restarted".into(),
                RefusalClass::Transient,
                "this version no longer has the engine".into(),
            )
        })?;
        let mut request = EngineRequest {
            url: work.url.clone(),
            request: job.request.clone(),
            media: vec![],
            terms: vec![],
            credential: None,
            decoded_duration_ms: job.decoded_duration_ms.unwrap_or(0),
            // It is never saved again.
            vendor_job: Some(VendorJob::new(Some(work.reference.clone()), |_| Ok(()))),
        };
        let applied = choose_names(&job.engine, &self.config.privacy, &mut request);
        let now = || self.services.clock.now_ms();
        let due = work
            .started_at_ms
            .saturating_add(self.time_limit_ms(&**engine, &request))
            .max(now().saturating_add(AFTER_WAKING_MS));
        let key = loop {
            match self
                .read_key(job, &account.credential_id, &request.url)
                .await
            {
                Ok(key) => break key,
                Err(failure) => {
                    let again = now().saturating_add(KEY_RETRY_MS);
                    if failure.class != RefusalClass::Transient || again >= due {
                        return Err(failure);
                    }
                    self.wait_until(&job.job_id, again).await;
                }
            }
        };
        self.clear_timer(&job.job_id);
        request.credential = Some(key.credential);
        {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.record_version = Some(key.record_version);
            value.invalid_key = Some(key.invalid_key);
        }
        self.receive(job, tool.as_ref(), &**engine, request, applied, due)
            .await
    }

    /// Reads the key and checks that it may go to this address.
    async fn read_key(
        &self,
        job: &RunJob,
        credential_id: &str,
        url: &str,
    ) -> Result<ReadKey, Failure> {
        let credential = self
            .services
            .vault
            .get_scoped(credential_id)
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
                log.credential_id = credential_id.to_owned();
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
        if !policy.allows_url(url) {
            return Err(scope_mismatch("host_not_allowed"));
        }
        let credential = credential.credential;
        Ok(ReadKey {
            record_version: credential.record_version.clone(),
            invalid_key: policy.invalid_key.clone(),
            credential: EngineCredential::new(
                credential.expose().to_vec(),
                policy.auth,
                policy.invalid_key,
            )
            .with_hosts(policy.hosts),
        })
    }

    fn time_limit_ms(&self, engine: &dyn Engine, request: &EngineRequest) -> u64 {
        engine.time_limit(request).map_or(
            self.config.vendor_timeout_s.saturating_mul(1_000),
            |limit| u64::try_from(limit.as_millis()).unwrap_or(u64::MAX),
        )
    }

    /// Runs the engine until it has a reply or the time is up. A job that its provider
    /// has accepted isn't given up only because the computer slept meanwhile.
    async fn reply(
        &self,
        id: &str,
        engine: &dyn Engine,
        request: EngineRequest,
        mut due: u64,
    ) -> Result<EngineReport, Refusal> {
        let duration = request.decoded_duration_ms;
        let (cancel, accepted) = {
            let pending = self.pending.lock().unwrap();
            let value = &pending[id];
            (value.vendor_cancel.clone().unwrap(), value.accepted.clone())
        };
        let mut run = std::pin::pin!(engine.run_with_cancel(request, &cancel));
        let reply = loop {
            tokio::select! {
                reply = &mut run => break reply,
                _ = self.wait_until(id, due) => {
                    let now = self.services.clock.now_ms();
                    if accepted.load(Ordering::Acquire) && now.saturating_sub(due) > OVERSLEPT_MS {
                        due = now.saturating_add(AFTER_WAKING_MS);
                        continue;
                    }
                    let failure = engine.timed_out().unwrap_or_else(outcome::timed_out);
                    break Ok(EngineReport::new(Err(failure), None, None, duration));
                }
            }
        };
        self.clear_timer(id);
        reply
    }

    /// Gets the reply and turns it into the job's result and its usage.
    async fn receive(
        &self,
        job: &RunJob,
        tool: Option<&ToolJobTask>,
        engine: &dyn Engine,
        request: EngineRequest,
        applied: Option<BiasApplied>,
        due: u64,
    ) -> Result<JobOutput, Failure> {
        let duration = request.decoded_duration_ms;
        let reply = self.reply(&job.job_id, engine, request, due).await;
        if let (Some(task), Ok(report)) = (tool, &reply) {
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
            let checked = match (&job.request.input, tool) {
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
                    // Cancellation can stop output storage after the vendor has
                    // replied. Leave its known charges with the attempt, not the output.
                    {
                        let mut pending = self.pending.lock().unwrap();
                        let record = pending
                            .get_mut(&job.job_id)
                            .unwrap()
                            .record
                            .as_mut()
                            .unwrap();
                        record.measurements = report.measurements.clone().unwrap_or_default();
                        record.selectors.clone_from(&report.selectors);
                        if !job.engine.local {
                            record
                                .vendor_request_id
                                .clone_from(&report.vendor_request_id);
                        }
                    }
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
        ) = (tool, &report.outcome)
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
        report.outcome.map_err(|error| outcome::job_failure(&error))
    }

    async fn run_job(&self, job: RunJob, tool: Option<&ToolJobTask>) -> Result<JobOutput, Failure> {
        let vendor_cancel = self.vendor_cancel_slot(&job.job_id);
        self.pending
            .lock()
            .unwrap()
            .insert(job.job_id.clone(), Pending::new(&job, tool, vendor_cancel));
        let result = self.execute(&job).await;
        self.pending.lock().unwrap().remove(&job.job_id);
        result
    }
}

/// Keeps the unsent list in the input only for local spelling repair. Provider
/// adapters get just the names they may send in `request.terms`, never that list.
fn choose_names(
    engine: &EngineFacts,
    privacy: &Privacy,
    request: &mut EngineRequest,
) -> Option<BiasApplied> {
    let JobInput::Transcribe(input) = &mut request.request.input else {
        return None;
    };
    if engine.local && engine.bias_limit.is_none() {
        let bias = input.bias.as_mut()?;
        bias.prompt = None;
        return Some(drop_bias(bias));
    }
    let bias = input.bias.take()?;
    if !engine.local && !privacy_for(privacy, &request.request.kind).bias_remote {
        return Some(drop_bias(&bias));
    }
    let max = engine.bias_limit.as_ref().map_or(0, |limit| limit.max);
    let trimmed = trim_bias(&vec![1; bias.terms.len()], None, max);
    request.terms = bias.terms.into_iter().take(trimmed.terms_used).collect();
    Some(trimmed)
}

fn engine_key(job: &RunJob) -> EngineKey {
    (
        job.request.kind.clone(),
        job.engine.provider.clone(),
        job.request.model.clone(),
    )
}

fn invalid_media(field: &str) -> Failure {
    Failure::new(
        "invalid_params".into(),
        RefusalClass::Permanent,
        "invalid media input".into(),
    )
    .with_detail([("field".into(), field.into())].into())
}

/// The attempt's usage while nothing is known about it but that it started. Selectors
/// name price variants, and Astrocyte prices a selected record only at a matching
/// selector rate. Evaluation jobs cost the same as any other job, so their record
/// carries no evaluation-specific selector; with one, their usage would go unpriced.
fn started_record(
    job: &RunJob,
    started_at_ms: u64,
    admission: Option<&AccountForAnswer>,
) -> UsageRecord {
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
    .with_times(started_at_ms, started_at_ms);
    record.credential_ref = admission.map(|live| live.account.credential_id.clone());
    record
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

    async fn settle(&self, dispatched: &[Arc<Attempt>]) -> Vec<String> {
        loop {
            self.reap()
                .await
                .expect("attempt accounting requires recovery");
            let progress = Attempt::rest(dispatched).await;
            if progress.contains(&Progress::Aborted) {
                continue;
            }
            return dispatched
                .iter()
                .zip(progress)
                .filter(|(_, progress)| *progress == Progress::Paused)
                .map(|(attempt, _)| attempt.job_id().to_owned())
                .collect();
        }
    }
}
