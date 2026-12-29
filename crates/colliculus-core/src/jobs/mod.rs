//! Job admission, polling and restart transitions.

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::Refusal,
    jobs::*,
    usage::{UsageCaller, UsageDevice},
};

/// An eligible compiled engine and the provider identity routing admits it under.
#[derive(Clone, Debug, PartialEq)]
pub struct EngineBinding {
    pub engine: Engine,
    pub account_provider: String,
    /// An internal adapter requirement that is not part of the declared engine.
    pub video_reference_count: Option<usize>,
}

impl EngineBinding {
    pub fn declaration(&self) -> Engine {
        let mut engine = self.engine.clone();
        engine.provider.clone_from(&self.account_provider);
        engine
    }
}

impl From<Engine> for EngineBinding {
    fn from(engine: Engine) -> Self {
        Self {
            account_provider: engine.provider.clone(),
            engine,
            video_reference_count: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum JobOrigin {
    OperatorEval,
}

/// Internal submission only: the wire media contract never accepts this origin
/// or bypasses the requirement for a routing selection decision.
pub struct EvaluationSubmission {
    pub input: TranscribeInput,
    pub provider: String,
    pub model: String,
    pub origin: JobOrigin,
}

/// A polling answer and facts from the same job row, for management readers.
/// The extra fields never become part of the stored failure or the media wire type.
pub struct StatusWithContext {
    pub answer: StatusAnswer,
    pub kind: Option<Kind>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub attempt_started: bool,
}

impl From<StatusAnswer> for StatusWithContext {
    fn from(answer: StatusAnswer) -> Self {
        Self {
            answer,
            kind: None,
            provider: None,
            model: None,
            attempt_started: false,
        }
    }
}

mod accounting;
mod attempt;
mod audio;
mod key_check;
mod pending_budget;
mod result;
mod sqlite;
mod tool;
mod tool_image;
mod validate;
mod vendor;
pub use accounting::deadline_exceeded;
pub(crate) use accounting::{
    accounting_snapshot_in_transaction, mark_budget_sent, start_in_transaction,
    terminal_in_transaction, AccountingSnapshot,
};
pub use attempt::{Attempt, Cleanup, Progress};
pub use audio::duration_ms as audio_duration_ms;
pub use key_check::KeyCheck;
pub use pending_budget::PendingKey;
pub use result::read_result;
pub use sqlite::{JobReaders, JobRunner, Jobs, LaneHealth, LaneOptions, RunJob};
pub use tool::{
    is_not_started, is_unsent, mark_unsent, SendCheck, ToolCall, ToolJobReply, ToolJobSnapshot,
    ToolJobTask, ToolSubmission, TOOL_PRINCIPAL,
};
pub use tool_image::normalize_tool_image;
pub(crate) use vendor::save as save_vendor_work;
pub use vendor::VendorWork;

pub(crate) fn log_failure(
    job_id: &str,
    principal: &str,
    request: &SubmitRequest,
    engine: &cortexkit_role_media::describe::Engine,
    failure: &cortexkit_role_media::errors::Failure,
) {
    let reason = failure
        .detail
        .as_ref()
        .and_then(|detail| detail.get("reason"))
        .map_or("", String::as_str);
    macro_rules! emit {
        ($level:expr) => {
            tracing::event!($level, operation = "media.job_terminal", principal, job_id,
                code = %failure.code, reason, decision_id = request.decision_id.as_deref().unwrap_or_default(),
                provider = %engine.provider, model = %engine.model,
                requested_kind = request.kind.as_str(), engine_kind = engine.kind.as_str(),
                "job failed");
        };
    }
    if matches!(
        failure.code.as_str(),
        "invalid_params"
            | "input_too_large"
            | "language_not_supported"
            | "deadline_exceeded"
            | "admission_lapsed"
            | "credential_missing"
            | "credential_invalid"
            | "privacy_local_only"
            | "vendor_refused"
            | "vendor_rate_limited"
            | "vendor_billing"
    ) {
        emit!(tracing::Level::INFO);
    } else {
        emit!(tracing::Level::WARN);
    }
}

pub fn migrations() -> &'static [Migration] {
    sqlite::MIGRATIONS
}

#[async_trait]
pub trait JobService: Send + Sync {
    /// Refuses media that the person keeps on their devices, unless a local engine
    /// would run it. Every submission checks this itself. A caller asks before work
    /// that would be in vain.
    fn check_privacy(&self, _kind: &Kind, _local: bool) -> Result<(), Refusal> {
        Err(not_implemented("jobs.check_privacy"))
    }
    /// Whether the person lets spelling hints go to a cloud engine with this kind of
    /// media. A job leaves them out by itself where they aren't allowed. A caller asks
    /// if its work means nothing without them.
    fn allows_names(&self, _kind: &Kind) -> bool {
        false
    }
    /// How many jobs wait and run. This never waits for the store, the admission gate
    /// or a lane, because the daemon takes a late answer for a module that hangs.
    fn health(&self) -> LaneHealth {
        LaneHealth::default()
    }
    async fn submit_evaluation(
        &self,
        _principal: &str,
        _submission: EvaluationSubmission,
    ) -> Result<SubmitAnswer, Refusal> {
        Err(not_implemented("jobs.submit_evaluation"))
    }
    async fn submit(
        &self,
        _principal: &str,
        _request: SubmitRequest,
    ) -> Result<SubmitAnswer, Refusal> {
        Err(not_implemented("media.submit"))
    }
    async fn submit_from_device(
        &self,
        _principal: &str,
        _request: SubmitRequest,
        _device: UsageDevice,
    ) -> Result<SubmitAnswer, Refusal> {
        Err(not_implemented("media.submit"))
    }
    async fn submit_from_route(
        &self,
        principal: &str,
        request: SubmitRequest,
        caller: Option<UsageCaller>,
        _budget: crate::budget::Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        match caller.and_then(|caller| caller.device) {
            Some(device) => self.submit_from_device(principal, request, device).await,
            None => self.submit(principal, request).await,
        }
    }
    async fn status(
        &self,
        _principal: &str,
        _request: StatusRequest,
    ) -> Result<StatusAnswer, Refusal> {
        Err(not_implemented("media.status"))
    }
    async fn status_with_context(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<StatusWithContext, Refusal> {
        self.status(principal, request).await.map(Into::into)
    }
    async fn result(
        &self,
        _principal: &str,
        _request: ResultRequest,
    ) -> Result<JobOutput, Refusal> {
        Err(not_implemented("media.result"))
    }
    async fn cancel(
        &self,
        _principal: &str,
        _request: CancelRequest,
    ) -> Result<CancelAnswer, Refusal> {
        Err(not_implemented("media.cancel"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("jobs.startup"))
    }
    /// Return only after every startable job has started and each attempt has paused or ended.
    async fn settle(&self) -> Result<(), Refusal> {
        Err(not_implemented("jobs.settle"))
    }
    /// Unavailable models retain queued admissions but cannot reserve a lane or start an attempt.
    async fn set_model_available(&self, _model: &str, _available: bool) -> Result<(), Refusal> {
        Err(not_implemented("jobs.set_model_available"))
    }
    /// Report the earliest armed deadline on the injected Clock, without firing it.
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Err(not_implemented("jobs.next_timer_ms"))
    }
    /// Fire one earliest timer due at or before now_ms, consuming or rearming it.
    async fn fire_timer(&self, _now_ms: u64) -> Result<(), Refusal> {
        Err(not_implemented("jobs.fire_timer"))
    }
    /// Abort and join every owned task so no old attempt can write after this returns.
    async fn shutdown(&self) -> Result<(), Refusal> {
        Err(not_implemented("jobs.shutdown"))
    }
}

#[derive(Default)]
pub struct StubJobs;
impl JobService for StubJobs {}
