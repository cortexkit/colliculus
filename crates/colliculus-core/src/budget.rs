//! Spend-limit requests and hold lifecycles shared by batch and live media.

use async_trait::async_trait;
use cortexkit_role_budget::{
    Kind, ReleaseReply, ReleaseRequest, SpendLimitReached, UnpricedVerdictRequest, Verdict,
    VerdictReply, VerdictRequest, WithdrawReply, BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY,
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
    /// The owner is running but doesn't list this capability, which the request
    /// needs, so nothing was sent.
    Unsupported(&'static str),
}

impl Unanswered {
    pub fn reason(&self) -> &str {
        match self {
            Self::NotInstalled => "not_installed",
            Self::Unavailable => "unavailable",
            Self::Refused(code) => code,
            Self::Unreadable => "unreadable_answer",
            Self::TimedOut => "timed_out",
            Self::Unsupported(capability) => capability,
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
    /// Asks about work whose price isn't known. Sent only to an owner that lists
    /// the capability [`unpriced_capability`] names for the request.
    async fn unpriced_verdict(
        &self,
        request: UnpricedVerdictRequest,
    ) -> Result<Verdict, Unanswered> {
        Err(Unanswered::Unsupported(unpriced_capability(&request)))
    }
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

/// What an owner must list before it is sent this request.
pub fn unpriced_capability(request: &UnpricedVerdictRequest) -> &'static str {
    if request.hold_id.is_some() {
        BUDGET_UNPRICED_EXTEND_CAPABILITY
    } else {
        BUDGET_UNPRICED_CAPABILITY
    }
}

/// How long the first check after a start or an outage may spend finding the
/// owner and opening its route before asking for the verdict.
pub const WARM_BOUND: Duration = Duration::from_secs(2);

pub trait BatchEstimator: Send + Sync {
    /// `None` when the price can't be worked out, which is not a price of zero.
    /// Refuses when the price data may not be used, so that a job which can't
    /// be sent asks for no spending.
    fn estimate(
        &self,
        engine: &Engine,
        request: &SubmitRequest,
        duration_ms: Option<u64>,
    ) -> Result<Option<u64>, Refusal>;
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
    unpriced_missing: AtomicBool,
    unpriced_extend_missing: AtomicBool,
}

impl Client {
    async fn ask(&self, check: SpendCheck) -> Result<Verdict, Unanswered> {
        let SpendCheck {
            request_id,
            estimate,
            agent_id,
            project_id,
            credential_id,
            decision_id,
            hold_id,
        } = check;
        if let Some(estimate) = estimate {
            let mut request = VerdictRequest::new(request_id, Kind::Media, estimate);
            request.agent_id = agent_id;
            request.project_id = project_id;
            request.credential_id = credential_id;
            request.decision_id = decision_id;
            request.hold_id = hold_id;
            self.owner.verdict(request).await
        } else {
            let mut request = UnpricedVerdictRequest::new(request_id, Kind::Media);
            request.agent_id = agent_id;
            request.project_id = project_id;
            request.credential_id = credential_id;
            request.decision_id = decision_id;
            request.hold_id = hold_id;
            self.owner.unpriced_verdict(request).await
        }
    }

    /// Says once per process what the owner lacks. An owner that is running but
    /// older isn't an outage, so nothing else about it changes.
    fn log_missing(&self, capability: &'static str) {
        if capability == BUDGET_UNPRICED_EXTEND_CAPABILITY {
            if !self.unpriced_extend_missing.swap(true, Ordering::AcqRel) {
                tracing::info!(
                    missing = capability,
                    "spending tracker can't extend a hold without a price; such a minute is checked with a hold of its own"
                );
            }
        } else if !self.unpriced_missing.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                missing = capability,
                "spending tracker can't check a request without a price; paid media with no known price is proceeding without a spend-limit check"
            );
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Approval {
    Allowed(Option<String>),
    Unavailable,
    /// The owner is running but can't be asked this without a price.
    Unsupported,
}

impl Budget {
    pub fn new(owner: Arc<dyn Owner>) -> Self {
        Self(Some(Arc::new(Client {
            owner,
            unavailable: AtomicBool::new(false),
            absent: AtomicBool::new(false),
            warmed: AtomicBool::new(false),
            unpriced_missing: AtomicBool::new(false),
            unpriced_extend_missing: AtomicBool::new(false),
        })))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub async fn check(&self, check: SpendCheck) -> Result<Approval, CheckRefusal> {
        let Some(client) = &self.0 else {
            return Ok(Approval::Unavailable);
        };
        // Opening the route can take longer than a verdict may, right after a
        // start; without this the first paid job would always go unchecked.
        if !client.warmed.swap(true, Ordering::AcqRel) {
            let _ = tokio::time::timeout(WARM_BOUND, client.owner.warm()).await;
        }
        let request_id = check.request_id.clone();
        let verdict = tokio::time::timeout(BOUND, client.ask(check))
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
            Err(Unanswered::Unsupported(capability)) => {
                client.log_missing(capability);
                return Ok(Approval::Unsupported);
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
    pub fn request(
        &self,
        id: String,
        estimate: Option<u64>,
        decision: Option<String>,
    ) -> SpendCheck {
        SpendCheck {
            request_id: id,
            estimate,
            agent_id: self.agent_id.clone(),
            project_id: self.project_id.clone(),
            credential_id: None,
            decision_id: decision,
            hold_id: None,
        }
    }
}

/// A question about the stack's own media spend, before it takes one of the
/// contract's two request shapes. It has no field that only one shape allows,
/// so it can't describe a request the owner would refuse as malformed.
#[derive(Clone, Debug)]
pub struct SpendCheck {
    pub(crate) request_id: String,
    /// `None` when the price isn't known; `Some(0)` is a real price of zero.
    pub(crate) estimate: Option<u64>,
    agent_id: Option<String>,
    project_id: Option<String>,
    credential_id: Option<String>,
    decision_id: Option<String>,
    hold_id: Option<String>,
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
    /// The first check. Its estimate stays as first asked, because the owner
    /// refuses a repeat of the same id with another one.
    request: SpendCheck,
    /// What each further minute costs. It differs from the first check's
    /// estimate when that repeats a question asked before the price changed.
    minute_estimate: Option<u64>,
    reservation: Reservation,
    /// The current minute's own hold, for a minute without a price that the
    /// owner can't add to `reservation`. It is never written to the store: it
    /// reserves nothing, and after a crash the owner lets it expire.
    minute_reservation: Option<Reservation>,
    approved: bool,
    minute: u64,
    next_at_ms: u64,
}

impl LiveHold {
    pub async fn start(budget: &Budget, request: SpendCheck) -> Result<Self, CheckRefusal> {
        let (approved, hold_id) = match budget.check(request.clone()).await? {
            Approval::Allowed(hold) => (true, hold),
            Approval::Unavailable | Approval::Unsupported => (false, None),
        };
        Ok(Self {
            minute_estimate: request.estimate,
            request,
            reservation: budget.reservation(hold_id),
            minute_reservation: None,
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
        // The minute this was for is over; dropping it releases it.
        self.minute_reservation = None;
        let hold = self.reservation.id.as_ref();
        let Some(hold) = hold.or(self.request.hold_id.as_ref()).cloned() else {
            // Without a hold, retry the base id so new limits can reserve under
            // the same match key as usage.
            if let Approval::Allowed(hold) =
                self.reservation.budget.check(self.request.clone()).await?
            {
                self.reservation.id = hold;
                if !self.approved {
                    self.approved = true;
                    return Ok(self.usage_id());
                }
            }
            return Ok(None);
        };
        // Retain the hold when the owner is out, or can't extend it.
        let budget = &self.reservation.budget;
        let mut request = self.request.clone();
        request.request_id = format!("{}:minute-{}", request.request_id, self.minute);
        request.estimate = self.minute_estimate;
        request.hold_id = Some(hold);
        if budget.check(request.clone()).await? == Approval::Unsupported {
            // Nothing was sent under this id, so the minute can use it to ask
            // for a hold of its own. A reached limit then still ends the work.
            request.hold_id = None;
            if let Approval::Allowed(hold) = budget.check(request).await? {
                self.minute_reservation = Some(budget.reservation(hold));
            }
        }
        Ok(None)
    }

    pub async fn release(self) {
        if let Some(minute) = self.minute_reservation {
            minute.release().await;
        }
        self.reservation.release().await;
    }

    /// Later minutes ask with this estimate; the first check keeps its own.
    pub(crate) fn with_minute_estimate(mut self, estimate: Option<u64>) -> Self {
        self.minute_estimate = estimate;
        self
    }
}
