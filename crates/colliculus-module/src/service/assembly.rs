use super::Services;
use crate::{
    attempt::{AttemptRunner, RunnerServices},
    catalog::CatalogService,
    config::Config,
    peers::RoutingPeer,
    vault::{VaultInventory, VaultService},
};
use async_trait::async_trait;
use colliculus_core::{
    budget::{Attribution, Budget},
    clock::Clock,
    context::ContextService,
    jobs::{EngineBinding, JobRunner, JobService, Jobs, LaneOptions},
    objects::Objects,
    privacy::MediaRules,
    routing::{AdmissionState, AdmissionWork, Routing, RoutingService},
    store::Store,
    usage::{Usage, UsageReaderPresence},
};
use colliculus_engines::engine::Engine as EngineAdapter;
use colliculus_engines::rows::{EngineKey, EngineRow};
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::{Failure, Refusal},
    jobs::*,
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    describe::RoleDescribe,
    observe::AccountObserveRequest,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
};
use tokio::sync::Mutex as AsyncMutex;

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

/// Only the peer boundaries differ between supervised startup and the harness.
pub struct AssemblyInputs {
    pub store: Arc<Mutex<Store>>,
    pub clock: Arc<dyn Clock>,
    pub routing: Arc<dyn RoutingPeer>,
    pub vault: Arc<dyn VaultService>,
    pub inventory: VaultInventory,
    pub context: Arc<dyn ContextService>,
    pub engines: BTreeMap<EngineKey, Arc<dyn EngineAdapter>>,
    /// Vendor-only overrides for in-process conformance; startup always supplies None.
    pub stream_engines:
        Option<BTreeMap<EngineKey, Arc<dyn colliculus_engines::engine::stream::StreamEngine>>>,
    /// Session-bound core and runner peers for the voice front.
    pub voice_front: Option<crate::realtime::VoiceFrontInputs>,
    pub rows: Vec<EngineRow>,
    pub catalog: Arc<CatalogService>,
    pub facts: Vec<Engine>,
    pub config: Config,
}

pub fn assemble(inputs: AssemblyInputs) -> Result<Services, Refusal> {
    assemble_with_budget(inputs, Budget::default())
}

pub(crate) fn assemble_with_budget(
    inputs: AssemblyInputs,
    budget: Budget,
) -> Result<Services, Refusal> {
    let usage = Usage::for_spending_tracker(inputs.store.clone());
    assemble_with_usage(inputs, budget, usage)
}

#[cfg(feature = "test-fakes")]
pub fn assemble_with_usage_reader(
    inputs: AssemblyInputs,
    reader: String,
    catalog: crate::peers::fake::RecordingContextInputs,
) -> Result<Services, Refusal> {
    let usage = Usage::new(inputs.store.clone(), reader).with_reader_presence(Arc::new(
        crate::context::UsageReaderCatalog(Arc::new(catalog)),
    ));
    assemble_with_usage(inputs, Budget::default(), usage)
}

fn assemble_with_usage(
    inputs: AssemblyInputs,
    budget: Budget,
    usage: Usage,
) -> Result<Services, Refusal> {
    let declared = Arc::new(RwLock::new(
        inputs.facts.iter().cloned().map(Into::into).collect(),
    ));
    let budget = budget.with_keys(Arc::new(inputs.inventory.clone()));
    let mut sets = super::EngineSets::new(
        inputs.rows.clone(),
        inputs.vault.clone(),
        inputs.catalog.clone(),
        Arc::new(super::UnsupportedPublisher),
    );
    sets.inventory = inputs.inventory.clone();
    assemble_services(inputs, declared, Arc::new(sets), budget, usage).map(|(services, _)| services)
}

#[cfg(all(test, feature = "test-fakes"))]
pub(super) fn assemble_with_declared(
    inputs: AssemblyInputs,
    sets: Arc<super::EngineSets>,
) -> Result<Services, Refusal> {
    let usage = Usage::for_spending_tracker(inputs.store.clone());
    assemble_services(inputs, sets.declared(), sets, Budget::default(), usage)
        .map(|(services, _)| services)
}

pub(super) fn assemble_with_image_lane(
    inputs: AssemblyInputs,
    sets: Arc<super::EngineSets>,
    budget: Budget,
    reader_presence: Arc<dyn UsageReaderPresence>,
) -> Result<(Services, super::image_tool::Lane), Refusal> {
    let usage =
        Usage::for_spending_tracker(inputs.store.clone()).with_reader_presence(reader_presence);
    assemble_services(inputs, sets.declared(), sets, budget, usage)
}

fn assemble_services(
    inputs: AssemblyInputs,
    declared: Arc<RwLock<Vec<EngineBinding>>>,
    sets: Arc<super::EngineSets>,
    budget: Budget,
    usage: Usage,
) -> Result<(Services, super::image_tool::Lane), Refusal> {
    let voice_front = inputs.voice_front.clone();
    let AssemblyInputs {
        store,
        clock,
        routing: upstream,
        vault,
        inventory,
        context,
        engines,
        stream_engines,
        rows,
        catalog,
        facts: _,
        config,
        ..
    } = inputs;
    let media_rules = MediaRules::from(config.privacy.clone());
    let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
    let usage = Arc::new(usage.with_clock(clock.clone()));
    let calls = crate::realtime::Calls::new(crate::realtime::StreamInputs {
        store: store.clone(),
        clock: clock.clone(),
        routing: upstream.clone(),
        vault: vault.clone(),
        catalog: catalog.clone(),
        declared: declared.clone(),
        rows: rows.clone(),
        config: config.clone(),
    })?
    .with_media_rules(media_rules.clone())
    .with_engine_sets(sets.clone())
    .with_budget(budget.clone())
    .with_voice_front(voice_front);
    let calls = Arc::new(calls);
    let streams = Arc::new(
        crate::realtime::Streams::new(crate::realtime::StreamInputs {
            store: store.clone(),
            clock: clock.clone(),
            routing: upstream.clone(),
            vault: vault.clone(),
            catalog: catalog.clone(),
            declared: declared.clone(),
            rows: rows.clone(),
            config: config.clone(),
        })
        .with_media_rules(media_rules.clone())
        .with_engine_sets(sets)
        .with_budget(budget.clone())
        .with_adapters(stream_engines),
    );
    let routing = Arc::new(Routing::new(
        store.clone(),
        clock.clone(),
        upstream.clone(),
        config.renewal_retry_ms,
    ));
    let runner = Arc::new(
        AttemptRunner::new(
            RunnerServices {
                clock: clock.clone(),
                objects: objects.clone(),
                routing: routing.clone(),
                usage: usage.clone(),
                vault,
                inventory,
            },
            engines,
            rows,
            catalog.clone(),
            config.clone(),
        )
        .with_media_rules(media_rules.clone()),
    );
    let lane = super::image_tool::Lane {
        jobs: Arc::new(
            Jobs::with_shared_engines(
                store,
                clock.clone(),
                declared.clone(),
                LaneOptions {
                    transcribe_concurrency: config.transcribe_concurrency,
                    queue_depth: config.queue_depth,
                    queue_full_retry_ms: config.queue_full_retry_ms,
                    interactive_max_s: config.interactive_max_s,
                    provider_rate_per_min: config.provider_rate_per_min,
                    privacy: media_rules,
                },
                objects.clone(),
                routing.clone(),
                Some(runner.clone()),
            )
            .with_budget(budget, catalog),
        ),
        bindings: declared,
    };
    let jobs = Arc::new(ManagedJobs {
        jobs: (*lane.jobs).clone(),
        runner,
        routing: routing.clone(),
        settle_gate: AsyncMutex::new(()),
    });
    let work: Arc<dyn AdmissionWork> = jobs.clone();
    routing.bind_work(Arc::downgrade(&work))?;
    Ok((
        Services {
            calls: Some(calls),
            streams: Some(streams),
            objects,
            jobs,
            usage,
            context,
            routing: Arc::new(CoordinatedPeer { upstream, routing }),
            clock,
        },
        lane,
    ))
}

struct ManagedJobs {
    jobs: Jobs,
    runner: Arc<AttemptRunner>,
    routing: Arc<Routing>,
    settle_gate: AsyncMutex<()>,
}

#[async_trait]
impl JobService for ManagedJobs {
    fn check_privacy(&self, kind: &Kind, local: bool) -> Result<(), Refusal> {
        self.jobs.check_privacy(kind, local)
    }
    fn allows_names(&self, kind: &Kind) -> bool {
        self.jobs.allows_names(kind)
    }
    fn health(&self) -> colliculus_core::jobs::LaneHealth {
        self.jobs.health()
    }
    async fn submit_evaluation(
        &self,
        principal: &str,
        submission: colliculus_core::jobs::EvaluationSubmission,
    ) -> Result<SubmitAnswer, Refusal> {
        self.jobs.submit_evaluation(principal, submission).await
    }
    async fn submit(
        &self,
        principal: &str,
        request: SubmitRequest,
    ) -> Result<SubmitAnswer, Refusal> {
        self.jobs.submit(principal, request).await
    }
    async fn submit_from_device(
        &self,
        principal: &str,
        request: SubmitRequest,
        device: cortexkit_role_media::usage::UsageDevice,
    ) -> Result<SubmitAnswer, Refusal> {
        self.jobs
            .submit_from_device(principal, request, device)
            .await
    }
    async fn submit_from_route(
        &self,
        principal: &str,
        request: SubmitRequest,
        caller: Option<cortexkit_role_media::usage::UsageCaller>,
        budget: Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        self.jobs
            .submit_from_route(principal, request, caller, budget)
            .await
    }
    async fn status(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<StatusAnswer, Refusal> {
        self.jobs.status(principal, request).await
    }
    async fn status_with_context(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<colliculus_core::jobs::StatusWithContext, Refusal> {
        self.jobs.status_with_context(principal, request).await
    }
    async fn result(&self, principal: &str, request: ResultRequest) -> Result<JobOutput, Refusal> {
        self.jobs.result(principal, request).await
    }
    async fn cancel(
        &self,
        principal: &str,
        request: CancelRequest,
    ) -> Result<CancelAnswer, Refusal> {
        let job_id = request.job_id.clone();
        let slot = self.runner.vendor_cancel_slot(&job_id);
        let answer = self.jobs.cancel(principal, request).await?;
        if answer.status == JobStatus::Cancelled {
            self.runner.cancel_vendor(&job_id, &slot);
        }
        self.runner.reap().await?;
        // Never-started cancellations have no runner to release their admission.
        // Reconcile after draining any started attempt's accounting, not on a
        // later clock tick that could still extend the cancelled job's admission.
        self.routing.settle().await?;
        Ok(answer)
    }
    async fn startup(&self) -> Result<(), Refusal> {
        self.jobs.startup().await
    }
    async fn settle(&self) -> Result<(), Refusal> {
        // Two settles can wait for the same attempt, but only one of them joins
        // its task. The other would return before the task's last writes.
        let _gate = self.settle_gate.lock().await;
        self.jobs.settle().await?;
        self.runner.reap().await
    }
    async fn set_model_available(&self, model: &str, available: bool) -> Result<(), Refusal> {
        self.jobs.set_model_available(model, available).await
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok([
            self.jobs.next_timer_ms().await?,
            self.runner.next_timer_ms(),
        ]
        .into_iter()
        .flatten()
        .min())
    }
    async fn fire_timer(&self, now: u64) -> Result<(), Refusal> {
        self.runner.fire_timer(now);
        self.jobs.fire_timer(now).await?;
        self.runner.reap().await
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        // Aborted shutdown work belongs to startup recovery, not cancellation.
        self.runner.stop();
        let result = self.jobs.shutdown().await;
        self.runner.shutdown_work().await;
        result
    }
}

#[async_trait]
impl AdmissionWork for ManagedJobs {
    async fn admission_state(&self, job: &str) -> Result<AdmissionState, Refusal> {
        // Atomic accounting can expose terminal status while its failure
        // observation is still pending. Keep the job's routing admission until
        // that observation ends.
        let attempted = self.runner.attempt(job).is_some();
        Ok(match self.jobs.admission_state(job).await? {
            AdmissionState::Accepted => AdmissionState::Accepted,
            _ if attempted => AdmissionState::Running,
            state => state,
        })
    }
    async fn fail_admission(&self, job: &str, failure: Failure) -> Result<(), Refusal> {
        self.jobs.fail_admission(job, failure).await?;
        if self.jobs.admission_state(job).await? == AdmissionState::Accepted {
            // It goes on, and routing still wants to hear about it.
            return Ok(());
        }
        // A job can already be terminal from atomic accounting while its
        // observation retries still run. Stop and drain them before lapse releases.
        self.runner.interrupt_observations(job);
        self.runner.reap().await?;
        if let Some(attempt) = self.runner.attempt(job) {
            self.runner.settle(&[attempt]).await;
        }
        Ok(())
    }
}

struct CoordinatedPeer {
    upstream: Arc<dyn RoutingPeer>,
    routing: Arc<Routing>,
}

#[async_trait]
impl RoutingPeer for CoordinatedPeer {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        self.upstream.role_describe().await
    }
}

#[async_trait]
impl RoutingService for CoordinatedPeer {
    fn supports_account_observe_success(&self) -> bool {
        self.routing.supports_account_observe_success()
    }
    async fn capability_groups(&self) -> Option<Vec<String>> {
        self.routing.capability_groups().await
    }
    async fn mark_served(&self, admission_id: &str) -> Result<(), Refusal> {
        self.routing.mark_served(admission_id).await
    }
    async fn engine_eval(
        &self,
        request: cortexkit_role_routing::engine_measurements::EngineEvalRequest,
    ) -> Result<cortexkit_role_routing::engine_measurements::EngineMeasurementAnswer, Refusal> {
        self.routing.engine_eval(request).await
    }
    async fn engine_report(
        &self,
        request: cortexkit_role_routing::engine_measurements::EngineReportRequest,
    ) -> Result<cortexkit_role_routing::engine_measurements::EngineMeasurementAnswer, Refusal> {
        self.routing.engine_report(request).await
    }
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.routing.account_for(request).await
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<colliculus_core::routing::ObserveDelivery, Refusal> {
        self.routing.account_observe(request).await
    }
    async fn live_admission(&self, job: &str) -> Result<AccountForAnswer, Refusal> {
        self.routing.live_admission(job).await
    }
    async fn startup(&self) -> Result<(), Refusal> {
        self.routing.startup().await
    }
    async fn settle(&self) -> Result<(), Refusal> {
        self.routing.settle().await
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        self.routing.next_timer_ms().await
    }
    async fn fire_timer(&self, now: u64) -> Result<(), Refusal> {
        self.routing.fire_timer(now).await
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        self.routing.shutdown().await
    }
}
