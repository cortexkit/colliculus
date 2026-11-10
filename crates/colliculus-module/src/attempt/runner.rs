use super::{
    outcome,
    tracking::{Activity, Progress, Tracked},
};
use crate::{
    config::Config,
    vault::{report_provider_auth_failure, VaultService},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    clock::Clock,
    jobs::{JobOrigin, JobRunner, RunJob},
    objects::ObjectService,
    routing::RoutingService,
    usage::UsageService,
};
use colliculus_engines::engine::{
    legacy_descriptor, ClassifiedOutcome, Engine, EngineCredential, EngineFailure, EngineReport,
    EngineRequest, InvalidKeyRule,
};
use colliculus_engines::rows::{request_url, EngineBases, EngineKey, EngineRow};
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
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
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
}

#[cfg(test)]
mod identity_tests {
    use super::*;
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

    struct Vault;
    #[async_trait]
    impl VaultService for Vault {
        async fn get_scoped(&self, _: &str) -> Result<crate::vault::ScopedCredential, Refusal> {
            Ok(crate::vault::ScopedCredential {
                credential: cortexkit_claustrum_client::ResolvedCredential::new(
                    (65..81).collect(),
                    "1".into(),
                    None,
                ),
                descriptor: Default::default(),
            })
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
        let runner = AttemptRunner::new(
            RunnerServices {
                clock: Arc::new(SystemClock),
                objects: Arc::new(StubObjects),
                routing: Arc::new(Admission),
                usage: Arc::new(Usage),
                vault: Arc::new(Vault),
            },
            adapters,
            rows.clone(),
            Arc::new(bases),
            Config::default(),
        );
        for row in rows {
            let job = RunJob {
                job_id: row.engine.provider.clone(), principal: "fixture".into(),
                request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"shared-model","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
                engine: row.engine, decoded_duration_ms: Some(1), origin: None,
            };
            runner.pending.lock().unwrap().insert(
                job.job_id.clone(),
                Pending {
                    job: job.clone(),
                    record: None,
                    outcome: None,
                    error: None,
                    record_version: None,
                    deadline: None,
                    timer: Arc::new(Notify::new()),
                    observation_stop: Arc::new(Notify::new()),
                    observations_interrupted: Arc::new(AtomicBool::new(false)),
                    speed: None,
                    report_attempted: false,
                },
            );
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
    #[cfg(not(feature = "test-fakes"))]
    async fn production_unknown_provider_never_sends_with_invented_auth() {
        let server = wiremock::MockServer::start().await;
        let mut row = compiled_rows().unwrap().remove(0);
        row.engine.provider = "future-provider".into();
        let key = row.key();
        let adapters = [(key.clone(), row.adapter(Duration::from_secs(1)))].into();
        let bases: BTreeMap<_, String> = [(key, server.uri())].into();
        let runner = AttemptRunner::new(
            RunnerServices {
                clock: Arc::new(SystemClock),
                objects: Arc::new(StubObjects),
                routing: Arc::new(Admission),
                usage: Arc::new(Usage),
                vault: Arc::new(Vault),
            },
            adapters,
            vec![row.clone()],
            Arc::new(bases),
            Config::default(),
        );
        let job = RunJob {
            job_id: "future-provider-job".into(), principal: "fixture".into(),
            request: serde_json::from_value::<SubmitRequest>(json!({"client_job_id":"fixture","kind":"transcribe","model":"gpt-transcribe","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
            engine: row.engine, decoded_duration_ms: Some(1), origin: None,
        };
        runner.pending.lock().unwrap().insert(
            job.job_id.clone(),
            Pending {
                job: job.clone(),
                record: None,
                outcome: None,
                error: None,
                record_version: None,
                deadline: None,
                timer: Arc::new(Notify::new()),
                observation_stop: Arc::new(Notify::new()),
                observations_interrupted: Arc::new(AtomicBool::new(false)),
                speed: None,
                report_attempted: false,
            },
        );
        let failure = runner.send(&job).await.unwrap_err();
        assert_eq!(failure.code, "internal");
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[derive(Clone)]
struct Pending {
    job: RunJob,
    record: Option<UsageRecord>,
    outcome: Option<Result<JobOutput, Failure>>,
    error: Option<EngineFailure>,
    record_version: Option<String>,
    deadline: Option<u64>,
    timer: Arc<Notify>,
    observation_stop: Arc<Notify>,
    observations_interrupted: Arc<AtomicBool>,
    speed: Option<Speed>,
    report_attempted: bool,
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
    bases: Arc<dyn EngineBases>,
    config: Config,
    groups: Mutex<Vec<String>>,
    pending: Mutex<BTreeMap<String, Pending>>,
    progress: Arc<Progress>,
    stopped: AtomicBool,
    reports: Mutex<JoinSet<()>>,
}

impl AttemptRunner {
    pub fn new(
        services: RunnerServices,
        engines: BTreeMap<EngineKey, Arc<dyn Engine>>,
        rows: Vec<EngineRow>,
        bases: Arc<dyn EngineBases>,
        config: Config,
    ) -> Self {
        Self {
            services,
            engines,
            rows: rows.into_iter().map(|row| (row.key(), row)).collect(),
            bases,
            config,
            groups: Mutex::default(),
            pending: Mutex::default(),
            progress: Arc::default(),
            stopped: AtomicBool::new(false),
            reports: Mutex::new(JoinSet::new()),
        }
    }

    pub fn set_routing_groups(&self, groups: Vec<String>) {
        *self.groups.lock().unwrap() = groups;
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.reports.lock().unwrap().abort_all();
    }

    pub async fn shutdown_reports(&self) {
        let mut reports = std::mem::take(&mut *self.reports.lock().unwrap());
        reports.shutdown().await;
    }

    pub fn forget_ended(&self) {
        let mut progress = self.progress.jobs.lock().unwrap();
        let mut pending = self.pending.lock().unwrap();
        progress.retain(|id, state| {
            if state.ended {
                pending.remove(id);
            }
            !state.ended
        });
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

    async fn observe(&self, id: &str, request: AccountObserveRequest) -> bool {
        let due = self
            .services
            .clock
            .now_ms()
            .saturating_add(self.config.renewal_retry_ms.max(1));
        let result = tokio::select! {
            result = self.services.routing.account_observe(request) => result.is_ok(),
            _ = self.wait_until(id, due) => false,
        };
        self.clear_timer(id);
        result
    }

    async fn release(&self, job: &RunJob) {
        if !job.engine.local {
            let admission = format!("{}/1", job.job_id);
            self.observe(
                &job.job_id,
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
        let Some(EngineFailure::Classified {
            outcome,
            provider_code,
            retry_after_ms,
            ..
        }) = &value.error
        else {
            return;
        };
        let job = &value.job;
        if job.engine.local {
            return;
        }
        let (kind, suffix) = match outcome {
            ClassifiedOutcome::CredentialInvalid | ClassifiedOutcome::Billing => {
                (ObserveKind::CredentialRefused, "credential_refused")
            }
            ClassifiedOutcome::RateLimited => (ObserveKind::TransientBackoff, "backoff"),
            _ => return,
        };
        if *outcome == ClassifiedOutcome::CredentialInvalid {
            if let (Some(version), Some(record)) = (&value.record_version, &value.record) {
                if let Some(credential) = &record.credential_ref {
                    let _ = report_provider_auth_failure(
                        self.services.vault.as_ref(),
                        credential,
                        version,
                        &job.engine.provider,
                        401,
                    )
                    .await;
                }
            }
        }
        let groups = self.groups.lock().unwrap().clone();
        if !groups.iter().any(|group| group == "observe_backoff")
            || (kind == ObserveKind::CredentialRefused
                && !groups
                    .iter()
                    .any(|group| group == "observe_credential_refused"))
        {
            return;
        }
        let admission = format!("{}/1", job.job_id);
        let mut request = AccountObserveRequest::new(format!("{admission}/{suffix}"), kind.clone())
            .with_admission_id(admission)
            .with_observed_at_ms(self.services.clock.now_ms());
        if let Some(code) = provider_code
            .as_ref()
            .filter(|code| !code.is_empty() && code.chars().count() <= 128)
        {
            request.provider_code = Some(code.clone());
        }
        if kind == ObserveKind::TransientBackoff {
            request.retry_at_ms = Some(
                self.services
                    .clock
                    .now_ms()
                    .saturating_add(retry_after_ms.unwrap_or(20_000)),
            );
        }
        // A failed observation cannot change the already committed outcome. Reuse
        // its event id so a delayed answer cannot produce a second observation.
        for retry in 0..=3 {
            if self.observe(&job.job_id, request.clone()).await {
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

    async fn complete(&self, id: &str) -> Result<(), Refusal> {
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
            self.release(&value.job).await;
            self.report_speed(&value, finalized);
            return Ok(());
        }
        self.release(&value.job).await;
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
        if job.engine.local
            || !self
                .groups
                .lock()
                .unwrap()
                .iter()
                .any(|group| group == "engine_reports")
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
            EngineIdentity::new(&job.engine.provider, &job.engine.model),
            outcome,
            speed.input.clone(),
            speed
                .wall_ms
                .unwrap_or_else(|| finalized.finished_at_ms.saturating_sub(speed.started_at_ms)),
        );
        let timeout = Duration::from_millis(self.config.renewal_retry_ms.max(1));
        let routing = self.services.routing.clone();
        let mut reports = self.reports.lock().unwrap();
        while reports.try_join_next().is_some() {}
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        // Telemetry owns no job state and must never delay finish or cancel.
        // Keep its task owned so shutdown can abort and join it before restart.
        reports.spawn(async move {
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
            self.complete(&id).await?;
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
        if let Some(value) = self.pending.lock().unwrap().get_mut(&job.job_id) {
            value.outcome = Some(result.clone());
        }
        if self.complete(&job.job_id).await.is_err() {
            // Do not let Jobs commit an outcome alone after accounting failed.
            // Shutdown leaves the durable start for recovery at restart.
            eprintln!("attempt finalization failed; durable recovery required");
            std::future::pending::<()>().await;
        }
        result
    }

    async fn send(&self, job: &RunJob) -> Result<JobOutput, Failure> {
        let key = (job.engine.provider.clone(), job.request.model.clone());
        let engine = self.engines.get(&key).ok_or_else(|| {
            outcome::refusal(colliculus_core::objects::not_implemented("engine model"))
        })?;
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
            url: if job.engine.local {
                String::new()
            } else {
                let row = self.rows.get(&key).ok_or_else(|| {
                    Failure::new(
                        "internal".into(),
                        RefusalClass::Transient,
                        "engine row unavailable".into(),
                    )
                })?;
                let base = self.bases.base(&key.0, &key.1).ok_or_else(|| {
                    Failure::new(
                        "internal".into(),
                        RefusalClass::Transient,
                        "engine base unavailable".into(),
                    )
                })?;
                request_url(&base, row)
            },
            request: job.request.clone(),
            media,
            terms: vec![],
            credential: None,
            decoded_duration_ms: job.decoded_duration_ms.unwrap_or(0),
        };
        let mut applied = None;
        if let JobInput::Transcribe(input) = &mut request.request.input {
            if let Some(bias) = input.bias.take() {
                // Operator evaluation measures whether forwarding should be
                // enabled, so it must send bias while forwarding is still off.
                let allowed = job.origin == Some(JobOrigin::OperatorEval)
                    || (self.config.bias_forwarding
                        && (job.engine.local
                            || (self
                                .config
                                .bias_remote_providers
                                .contains(&job.engine.provider)
                                && privacy_for(&self.config.privacy, &job.request.kind)
                                    .bias_remote)));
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
        if !job.engine.local {
            let live = self
                .services
                .routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
            let credential = self
                .services
                .vault
                .get_scoped(&live.account.credential_id)
                .await
                .map_err(outcome::refusal)?;
            let credential = credential.credential;
            let auth = match legacy_descriptor(&job.engine.provider)
                .and_then(|descriptor| descriptor.auth)
            {
                Some(auth) => auth,
                None => {
                    #[cfg(feature = "test-fakes")]
                    {
                        colliculus_engines::engine::AuthDescriptor {
                            header: "Authorization".into(),
                            scheme: colliculus_engines::engine::AuthScheme::Bearer,
                        }
                    }
                    #[cfg(not(feature = "test-fakes"))]
                    {
                        return Err(Failure::new(
                            "internal".into(),
                            RefusalClass::Transient,
                            "engine auth descriptor unavailable".into(),
                        ));
                    }
                }
            };
            request.credential = Some(EngineCredential::new(
                credential.expose().to_vec(),
                auth,
                InvalidKeyRule::Legacy,
            ));
            version = Some(credential.record_version.clone());
            admission = Some(live);
            // A vault read can outlive its admission. Never persist a start or
            // send with an account whose admission expired during that read.
            let live = self
                .services
                .routing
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
        self.services
            .usage
            .attempt_started(&job.principal, &job.job_id, 1, started)
            .await
            .map_err(outcome::refusal)?;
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
        if job.origin.is_some() {
            record
                .selectors
                .insert("origin".into(), "operator_eval".into());
        }
        if let Some(live) = &admission {
            record.credential_ref = Some(live.account.credential_id.clone());
        }
        {
            let mut pending = self.pending.lock().unwrap();
            let value = pending.get_mut(&job.job_id).unwrap();
            value.record = Some(record);
            value.record_version = version;
        }
        if admission.is_some() {
            let id = format!("{}/1", job.job_id);
            if !self
                .observe(
                    &job.job_id,
                    AccountObserveRequest::new(
                        format!("{id}/started"),
                        ObserveKind::AdmissionStarted,
                    )
                    .with_admission_id(id)
                    .with_observed_at_ms(started),
                )
                .await
            {
                eprintln!("routing attempt start was not acknowledged");
            }
            // Starting can await a router response. Re-check immediately at the
            // send boundary as well as before accessing the vault.
            self.services
                .routing
                .live_admission(&job.job_id)
                .await
                .map_err(outcome::refusal)?;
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
        let reply = tokio::select! {
            result = engine.run(request) => result,
            _ = self.wait_until(&job.job_id, due) => Ok(EngineReport::new(Err(EngineFailure::Classified {
                outcome: ClassifiedOutcome::Unavailable, message: "vendor reply timed out".into(), provider_code: None, retry_after_ms: Some(5_000),
            }), None, None, duration)),
        };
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
            output.bias_applied = applied;
        }
        if let Ok(output) = report.outcome {
            // Validate transcript semantics before an oversized answer becomes
            // an opaque JSON object. Media limits are checked after externalizing.
            let checked = if matches!(output, JobOutput::Transcribe(_)) {
                outcome::check_output(&output)
            } else {
                Ok(())
            };
            report.outcome = match checked {
                Err(error) => Err(error),
                Ok(()) => {
                    let output = self
                        .services
                        .objects
                        .prepare_output(&job.principal, &job.job_id, output)
                        .await
                        .map_err(outcome::refusal)?;
                    outcome::check_output(&output).map(|_| output)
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
        let mut pending = self.pending.lock().unwrap();
        let value = pending.get_mut(&job.job_id).unwrap();
        let record = value.record.as_mut().unwrap();
        record.measurements = measurements;
        if !job.engine.local {
            record.vendor_request_id = report.vendor_request_id;
        }
        value.error = report.outcome.as_ref().err().cloned();
        report.outcome.map_err(|error| outcome::failure(&error))
    }
}

#[async_trait]
impl JobRunner for AttemptRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.pending.lock().unwrap().insert(
            job.job_id.clone(),
            Pending {
                job: job.clone(),
                record: None,
                outcome: None,
                error: None,
                record_version: None,
                deadline: None,
                timer: Arc::new(Notify::new()),
                observation_stop: Arc::new(Notify::new()),
                observations_interrupted: Arc::new(AtomicBool::new(false)),
                speed: None,
                report_attempted: false,
            },
        );
        self.progress
            .jobs
            .lock()
            .unwrap()
            .insert(job.job_id.clone(), Activity::default());
        Tracked {
            future: Box::pin(self.execute(&job)),
            progress: self.progress.clone(),
            job: job.job_id.clone(),
        }
        .await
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
}
