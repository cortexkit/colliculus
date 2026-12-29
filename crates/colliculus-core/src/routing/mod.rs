//! Admission, renewal and observation delivery boundary.

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    account_release::AccountReleaseRequest,
    engine_measurements::{EngineEvalRequest, EngineMeasurementAnswer, EngineReportRequest},
    observe::AccountObserveRequest,
    refusals::{retry_class, RetryClass},
};
use std::time::Duration;
use tokio::sync::oneshot;

/// How long routing may take to admit a job or to renew its admission. The
/// setting is only the wait before a refused renewal is tried again, so a
/// short wait can't refuse a job whose answer is merely slow.
pub const ADMISSION_ANSWER: Duration = Duration::from_secs(5);

/// How long routing may take to answer a report, and how long after an
/// unanswered try the report is sent again.
pub const REPORT_WAIT_MS: u64 = 5_000;

/// Routing takes reports about an admission for seven days after it gave it, also when
/// the permission has long run out.
pub const LATE_REPORTS_MS: u64 = 7 * 24 * 60 * 60 * 1000;

pub fn migrations() -> &'static [Migration] {
    service::MIGRATIONS
}

pub mod other_key;
mod service;
pub(crate) use service::{forget_job, forget_jobless, job_finish_owed};
pub use service::{AdmissionState, AdmissionWork, Routing};

#[cfg(test)]
mod tests;

#[async_trait]
pub trait RoutingService: Send + Sync {
    fn supports_account_observe_success(&self) -> bool {
        false
    }
    /// Routing's capability groups from its `role.describe`, asking routing
    /// for a describe when none is held yet. This module starts serving before
    /// routing has answered one, so `None` means the groups are unknown, which
    /// is not the same as routing lacking a group. A caller about to decide
    /// which reports to send calls this first, so the decision reads routing's
    /// answer rather than its absence.
    async fn capability_groups(&self) -> Option<Vec<String>> {
        None
    }
    /// Idempotently remember a served admission before releasing it. Call only
    /// after the job's terminal state and usage have committed, so recovery can
    /// lose a success report but can never credit work that was not served.
    async fn mark_served(&self, _admission_id: &str) -> Result<(), Refusal> {
        Err(not_implemented("routing.mark_served"))
    }
    async fn engine_report(
        &self,
        _request: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        Err(not_implemented("route.engine_report"))
    }
    async fn engine_eval(
        &self,
        _request: EngineEvalRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        Err(not_implemented("route.engine_eval"))
    }
    async fn account_for(&self, _request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        Err(not_implemented("route.account_for"))
    }
    /// Return an unused admission without reporting that any work ran on it.
    async fn account_release(&self, _request: AccountReleaseRequest) -> Result<(), Refusal> {
        Err(not_implemented("route.account_release"))
    }
    /// Replace the durable admission of an unstarted job.
    async fn replace_job_key(
        &self,
        _replacement: other_key::Replacement,
    ) -> Option<AccountForAnswer> {
        None
    }
    async fn job_key_search(&self, _admission_id: &str) -> Option<other_key::JobSearch> {
        None
    }
    async fn account_observe(
        &self,
        _request: AccountObserveRequest,
    ) -> Result<ObserveDelivery, Refusal> {
        Err(not_implemented("route.account_observe"))
    }
    /// Save which admissions of the last process routing has to be told about,
    /// without telling it yet: `settle` does that.
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("routing.startup"))
    }
    /// The attempt path must call this before the vault read and again before vendor send.
    /// Use the returned account and latest pin; a lapse must never obtain a fresh admission.
    async fn live_admission(&self, _job_id: &str) -> Result<AccountForAnswer, Refusal> {
        Err(not_implemented("routing.live_admission"))
    }
    /// Finish immediately runnable admission work and arm its renewal and lapse timers.
    async fn settle(&self) -> Result<(), Refusal> {
        Err(not_implemented("routing.settle"))
    }
    /// Report the earliest armed renewal, lapse or delivery timer on the injected Clock.
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Err(not_implemented("routing.next_timer_ms"))
    }
    /// Fire one earliest timer due at or before now_ms, consuming or rearming it.
    async fn fire_timer(&self, _now_ms: u64) -> Result<(), Refusal> {
        Err(not_implemented("routing.fire_timer"))
    }
    /// Abort and join every owned task before a replacement instance can run recovery.
    async fn shutdown(&self) -> Result<(), Refusal> {
        Err(not_implemented("routing.shutdown"))
    }
}

/// A call-owned routing service with nonblocking handoff at lane commit points.
/// Dropping a completion receiver must not cancel work already handed off.
#[async_trait]
pub trait ScopedRouting: RoutingService {
    /// Install the grant only if the job can still take ownership of it.
    async fn replace_scoped_key(
        &self,
        _replacement: other_key::Replacement,
        _keep: other_key::KeepGrant,
    ) -> Option<AccountForAnswer> {
        None
    }
    /// The handle enforces the admission timeout and owns any late grant.
    fn enqueue_account_for(
        &self,
        request: AccountForRequest,
    ) -> Result<oneshot::Receiver<Result<AccountForAnswer, Refusal>>, Refusal>;

    /// Completes when the release is answered or retired at pin validity.
    fn enqueue_release(
        &self,
        request: AccountObserveRequest,
    ) -> Result<oneshot::Receiver<()>, Refusal>;
}

/// Takes a renewal only if it extends the hold on the account chosen at
/// admission. The cost is recorded for that account and its key is what the
/// job reads, so an answer that names another account or key counts as a
/// refusal without a reason. The pin itself may be a new one.
pub fn check_renewal(
    held: &AccountForAnswer,
    renewed: AccountForAnswer,
) -> Result<AccountForAnswer, Refusal> {
    if renewed.account == held.account {
        return Ok(renewed);
    }
    Err(Refusal::new(
        "routing_refused".into(),
        "routing renewed another account".into(),
        RefusalDetail::new(RefusalClass::Transient),
    ))
}

#[derive(Default)]
pub struct StubRouting;
impl RoutingService for StubRouting {}

pub fn served_observation(
    admission: &AccountForAnswer,
    observed_at_ms: u64,
) -> AccountObserveRequest {
    use cortexkit_role_routing::{
        attempt::{AttemptOutcome, AttemptStatus},
        observe::ObserveKind,
    };
    let mut request = AccountObserveRequest::new(
        format!("{}/served", admission.admission.id),
        ObserveKind::Attempt,
    )
    .with_admission_id(&admission.admission.id)
    .with_served_account_id(&admission.account.account_id)
    .with_credential_id(&admission.account.credential_id)
    .with_observed_at_ms(observed_at_ms);
    request.attempt_outcome = Some(AttemptOutcome::new(AttemptStatus::Served));
    request
}
/// What routing's refusal of a report says about sending that report again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReportRefusal {
    /// Routing can't tell yet whether the caller may report. The caller keeps the
    /// report and sends it again under the same event id, after this many
    /// milliseconds if routing named a time.
    Later(Option<u64>),
    /// Routing will not take the report, however often it is sent.
    Final,
    /// Routing gave no answer, or a passing refusal of another kind.
    Unclear,
}

pub fn report_refusal(refusal: &Refusal) -> ReportRefusal {
    let members = &refusal.detail.members;
    let Some(code) = members.get("routing_code").and_then(|code| code.as_str()) else {
        return ReportRefusal::Unclear;
    };
    if code == "account_selection_unavailable" {
        let seconds = members
            .get("retry_after_s")
            .and_then(|seconds| seconds.as_u64());
        return ReportRefusal::Later(
            seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| seconds.saturating_mul(1_000)),
        );
    }
    let detail = members.clone().into_iter().collect();
    match retry_class(code, &detail) {
        RetryClass::Permanent => ReportRefusal::Final,
        _ => ReportRefusal::Unclear,
    }
}

/// A durable handoff is not a claim that routing has already applied the fact.
/// The untagged applied variant preserves answers persisted by older versions.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum ObserveDelivery {
    Applied(cortexkit_role_routing::observe::AccountObserveAnswer),
    Published { duplicate: bool },
}
