//! Spend-limit requests and hold lifecycles shared by batch and live media.

use async_trait::async_trait;
use cortexkit_role_budget::{
    Kind, ReleaseReply, ReleaseRequest, SpendLimitReached, Verdict, VerdictReply, VerdictRequest,
    WithdrawReply,
};
use cortexkit_role_media::errors::{
    spend_limit_failure_detail, Failure, Refusal, RefusalClass, RefusalDetail, SPEND_LIMIT_REACHED,
};
use cortexkit_role_media::{describe::Engine, jobs::SubmitRequest};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

pub const BOUND: Duration = Duration::from_millis(300);
/// A Fonso's media request can't go ahead without a verdict, and the owner
/// answers only once the approval card it needs is filed. Waiting is therefore
/// better than [`BOUND`], which suits requests that proceed unchecked.
pub const MEDIA_BOUND: Duration = Duration::from_secs(5);
pub const MINUTE_MS: u64 = 60_000;
pub const LIMIT_SENTENCE: &str = "The spending limit was reached.";

#[derive(Debug)]
pub enum CheckRefusal {
    Limit(Box<SpendLimitReached>),
    UnexpectedMediaVerdict,
}

const UNEXPECTED_VERDICT: &str = "budget_unexpected_media_verdict";
const UNEXPECTED_VERDICT_MESSAGE: &str =
    "The Spending Tracker returned a verdict for a different kind of request.";

/// Why the owner gave no verdict; logged once per outage so an operator can
/// tell a missing owner from a refusal or an unreadable answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unanswered {
    /// The catalog confirmed there is no installed owner.
    NotInstalled,
    /// No owner reachable, or the call failed in transport.
    Unavailable,
    /// The owner answered with an error frame; carries its `code`.
    Refused(String),
    /// The owner answered, but not with a verdict this build can read.
    Unreadable,
    /// No answer within [`BOUND`] or [`MEDIA_BOUND`].
    TimedOut,
}

impl Unanswered {
    pub fn reason(&self) -> &str {
        match self {
            Self::NotInstalled => "not_installed",
            Self::Unavailable => "unavailable",
            Self::Refused(code) => code,
            Self::Unreadable => "unreadable_answer",
            Self::TimedOut => "timed_out",
        }
    }
}

#[async_trait]
pub trait Owner: Send + Sync {
    async fn installed(&self) -> Result<bool, Unanswered> {
        Ok(true)
    }

    /// Finds the owner and opens its route, bounded by [`WARM_BOUND`] rather
    /// than the verdict's [`BOUND`], so route setup isn't charged to a verdict.
    async fn warm(&self) {}
    async fn verdict(&self, request: VerdictRequest) -> Result<Verdict, Unanswered>;
    /// Do not send an Alfonso media request to an owner that only serves stack verdicts.
    async fn media_verdict(&self, _request: VerdictRequest) -> Result<VerdictReply, Unanswered> {
        Err(Unanswered::Unavailable)
    }
    async fn release(&self, request: ReleaseRequest) -> Result<ReleaseReply, Unanswered>;
    /// Takes back the open approval card filed for a request that has ended.
    async fn withdraw(&self, _request_id: &str) -> Result<WithdrawReply, Unanswered> {
        Err(Unanswered::Unavailable)
    }
}

/// How long the first check after a start or an outage may spend finding the
/// owner and opening its route before asking for the verdict.
pub const WARM_BOUND: Duration = Duration::from_secs(2);

pub trait BatchEstimator: Send + Sync {
    /// Refuses when the price data may not be used, so that a job which can't
    /// be sent asks for no spending.
    fn estimate(
        &self,
        engine: &Engine,
        request: &SubmitRequest,
        duration_ms: Option<u64>,
    ) -> Result<u64, Refusal>;
}

#[derive(Clone, Default)]
pub struct Budget(Option<Arc<Client>>);

struct Client {
    owner: Arc<dyn Owner>,
    unavailable: AtomicBool,
    absent: AtomicBool,
    /// Set once the owner's route is known to be open; cleared when a verdict
    /// goes unanswered, so the next check opens it again first.
    warmed: AtomicBool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Approval {
    Allowed(Option<String>),
    Unavailable,
}

impl Budget {
    pub fn new(owner: Arc<dyn Owner>) -> Self {
        Self(Some(Arc::new(Client {
            owner,
            unavailable: AtomicBool::new(false),
            absent: AtomicBool::new(false),
            warmed: AtomicBool::new(false),
        })))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub async fn check(&self, request: VerdictRequest) -> Result<Approval, CheckRefusal> {
        let Some(client) = &self.0 else {
            return Ok(Approval::Unavailable);
        };
        // Opening the route can take longer than a verdict may, right after a
        // start; without this the first paid job would always go unchecked.
        if !client.warmed.swap(true, Ordering::AcqRel) {
            let _ = tokio::time::timeout(WARM_BOUND, client.owner.warm()).await;
        }
        let request_id = request.request_id.clone();
        let verdict = tokio::time::timeout(BOUND, client.owner.verdict(request))
            .await
            .unwrap_or(Err(Unanswered::TimedOut));
        let result = match verdict {
            Ok(Verdict::Allow { hold_id, .. }) => Ok(Approval::Allowed(hold_id)),
            Ok(Verdict::Refuse { limit }) => {
                Err(CheckRefusal::Limit(Box::new(SpendLimitReached::new(limit))))
            }
            Ok(Verdict::Pending { limit, card_id }) => Err(CheckRefusal::Limit(Box::new(
                SpendLimitReached::new(limit).with_card_id(card_id),
            ))),
            Ok(Verdict::Ask { .. } | Verdict::Declined { .. }) => {
                tracing::warn!(
                    request_id,
                    code = UNEXPECTED_VERDICT,
                    "stack budget check refused"
                );
                Err(CheckRefusal::UnexpectedMediaVerdict)
            }
            other => {
                let unanswered = other.err().unwrap_or(Unanswered::Unreadable);
                if !client.unavailable.swap(true, Ordering::AcqRel) {
                    tracing::warn!(
                        reason = unanswered.reason(),
                        "spending tracker unavailable; paid media is proceeding without a spend-limit check"
                    );
                }
                // An owner that restarted, or whose route went stale, gets its
                // route opened again before the next verdict.
                if matches!(unanswered, Unanswered::Unavailable | Unanswered::TimedOut) {
                    client.warmed.store(false, Ordering::Release);
                }
                return Ok(Approval::Unavailable);
            }
        };
        if client.unavailable.swap(false, Ordering::AcqRel) {
            tracing::info!("spending tracker answering again; spend-limit checks resumed");
        }
        result
    }

    pub async fn media_verdict(&self, request: VerdictRequest) -> Result<VerdictReply, Unanswered> {
        let client = self.0.as_ref().ok_or(Unanswered::Unavailable)?;
        if request.validate().is_err()
            || !request
                .media
                .as_ref()
                .is_some_and(|media| media.media_use == cortexkit_role_budget::MediaUse::Alfonso)
        {
            return Err(Unanswered::Unreadable);
        }
        let installed = tokio::time::timeout(MEDIA_BOUND, client.owner.installed())
            .await
            .unwrap_or(Err(Unanswered::TimedOut))?;
        let was_absent = client.absent.swap(!installed, Ordering::AcqRel);
        if !installed {
            if !was_absent {
                tracing::info!(
                    "spending tracker not installed; media tools have no spending limit"
                );
            }
            client.warmed.store(false, Ordering::Release);
            return Err(Unanswered::NotInstalled);
        }
        if was_absent {
            tracing::info!(
                "spending tracker is installed; media tools require a spending decision"
            );
        }
        tokio::time::timeout(MEDIA_BOUND, client.owner.media_verdict(request))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub async fn withdraw(&self, request_id: &str) -> Result<WithdrawReply, Unanswered> {
        let client = self.0.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(MEDIA_BOUND, client.owner.withdraw(request_id))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub async fn release(&self, hold_id: &str) -> Result<ReleaseReply, Unanswered> {
        let client = self.0.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(BOUND, client.owner.release(ReleaseRequest::new(hold_id)))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub(crate) fn reservation(&self, id: Option<String>) -> Reservation {
        Reservation {
            budget: self.clone(),
            id,
        }
    }
}

/// A hold stays owned by the submit future until the job row owns it.
pub(crate) struct Reservation {
    budget: Budget,
    id: Option<String>,
}

impl Reservation {
    pub(crate) fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    pub(crate) fn commit(mut self) {
        self.id.take();
    }

    pub(crate) async fn release(mut self) {
        if let Some(id) = self.id.take() {
            let _ = self.budget.release(&id).await;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let (Some(id), Ok(runtime)) = (self.id.take(), tokio::runtime::Handle::try_current()) {
            let budget = self.budget.clone();
            runtime.spawn(async move {
                let _ = budget.release(&id).await;
            });
        }
    }
}

#[derive(Clone, Default)]
pub struct Attribution {
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
}

impl Attribution {
    pub fn request(&self, id: String, estimate: u64, decision: Option<String>) -> VerdictRequest {
        let mut request = VerdictRequest::new(id, Kind::Media, estimate);
        request.agent_id.clone_from(&self.agent_id);
        request.project_id.clone_from(&self.project_id);
        request.decision_id = decision;
        request
    }
}

pub fn mint_request_id() -> String {
    format!("colliculus-{}", uuid::Uuid::new_v4())
}

pub fn refusal(error: &CheckRefusal, now_ms: u64) -> Refusal {
    let CheckRefusal::Limit(limit) = error else {
        return Refusal::new(
            UNEXPECTED_VERDICT.into(),
            UNEXPECTED_VERDICT_MESSAGE.into(),
            RefusalDetail::new(RefusalClass::Permanent),
        );
    };
    let retry = limit.limit.resets_at_ms.saturating_sub(now_ms);
    let mut detail = RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(retry);
    detail
        .members
        .insert("limit".into(), serde_json::json!(limit.limit));
    if let Some(card_id) = &limit.card_id {
        detail
            .members
            .insert("card_id".into(), card_id.clone().into());
    }
    Refusal::new(SPEND_LIMIT_REACHED.into(), LIMIT_SENTENCE.into(), detail)
}

pub fn failure(error: &CheckRefusal, now_ms: u64) -> Failure {
    let CheckRefusal::Limit(limit) = error else {
        return Failure::new(
            UNEXPECTED_VERDICT.into(),
            RefusalClass::Permanent,
            UNEXPECTED_VERDICT_MESSAGE.into(),
        );
    };
    Failure::new(
        SPEND_LIMIT_REACHED.into(),
        RefusalClass::Transient,
        LIMIT_SENTENCE.into(),
    )
    .with_retry_after_ms(limit.limit.resets_at_ms.saturating_sub(now_ms))
    .with_detail(spend_limit_failure_detail(
        &limit.limit,
        limit.card_id.as_deref(),
    ))
}

pub struct LiveHold {
    request: VerdictRequest,
    reservation: Reservation,
    approved: bool,
    minute: u64,
    next_at_ms: u64,
}

impl LiveHold {
    pub async fn start(budget: &Budget, request: VerdictRequest) -> Result<Self, CheckRefusal> {
        let (approved, hold_id) = match budget.check(request.clone()).await? {
            Approval::Allowed(hold) => (true, hold),
            Approval::Unavailable => (false, None),
        };
        Ok(Self {
            request,
            reservation: budget.reservation(hold_id),
            approved,
            minute: 0,
            next_at_ms: u64::MAX,
        })
    }

    pub fn usage_id(&self) -> Option<&str> {
        self.approved.then_some(self.request.request_id.as_str())
    }

    /// Hand off release to a durable duty. The recipient must release the hold
    /// itself if writing that duty fails; dropping this guard no longer does it.
    pub fn take_hold_id(&mut self) -> Option<String> {
        let hold_id = self.reservation.id.take()?;
        // Extensions still name the same hold, even when release belongs to the store.
        self.request.hold_id = Some(hold_id.clone());
        Some(hold_id)
    }

    pub fn admitted(&mut self, credential_id: &str, now_ms: u64) {
        self.request.credential_id = Some(credential_id.to_owned());
        self.next_at_ms = now_ms.saturating_add(MINUTE_MS);
    }

    pub fn due(&self, now_ms: u64) -> bool {
        now_ms >= self.next_at_ms
    }

    /// When the next minute is due, so a waiter can sleep until then.
    pub fn next_at_ms(&self) -> u64 {
        self.next_at_ms
    }

    /// Return the match key only when recovering the first explicit allowance.
    pub async fn extend(&mut self, now_ms: u64) -> Result<Option<&str>, CheckRefusal> {
        self.minute += 1;
        self.next_at_ms = now_ms.saturating_add(MINUTE_MS);
        let mut request = self.request.clone();
        if let Some(hold) = self
            .reservation
            .id
            .as_ref()
            .or(self.request.hold_id.as_ref())
        {
            request.request_id = format!("{}:minute-{}", request.request_id, self.minute);
            request.hold_id = Some(hold.clone());
        }
        // Without a hold, retry the base id so new limits can reserve under
        // the same match key as usage. Retain any hold across owner outages.
        if let Approval::Allowed(hold) = self.reservation.budget.check(request).await? {
            if hold.is_some() && self.request.hold_id.is_none() {
                self.reservation.id = hold;
            }
            if !self.approved {
                self.approved = true;
                return Ok(self.usage_id());
            }
        }
        Ok(None)
    }

    pub async fn release(self) {
        self.reservation.release().await;
    }
}
