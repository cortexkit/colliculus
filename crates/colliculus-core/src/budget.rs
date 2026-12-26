//! Spend-limit requests and hold lifecycles shared by batch and live media.

use async_trait::async_trait;
use cortexkit_role_budget::{
    Kind, RefuseReason, ReleaseReply, ReleaseRequest, Scope, SpendLimit, SpendLimitReached,
    UnpricedVerdictRequest, Verdict, VerdictReply, VerdictRequest, WithdrawReply,
    BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use cortexkit_role_media::errors::{
    spend_limit_failure_detail, Failure, Refusal, RefusalClass, RefusalDetail, SPEND_LIMIT_REACHED,
};
use cortexkit_role_media::{describe::Engine, jobs::SubmitRequest};
use serde::{Deserialize, Serialize};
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
/// Says that it is one key's limit, so that the person knows what to raise.
pub const KEY_LIMIT_SENTENCE: &str =
    "The spending limit for the provider key that would pay for this was reached.";
pub const UNSYNCED_SENTENCE: &str =
    "Spending on your other computers can't be checked right now, so this wasn't started.";
const UNSYNCED_END_SENTENCE: &str =
    "Spending on your other computers can't be checked right now, so this was stopped.";
/// For a reason that this version doesn't know.
pub const REFUSED_SENTENCE: &str = "Spending Tracker refused this.";
/// When to try again if the other computers' totals couldn't be read. That can
/// pass at any moment and has nothing to do with the end of the limit's period.
const UNSYNCED_RETRY_MS: u64 = 60_000;

#[derive(Debug)]
pub enum CheckRefusal {
    Limit(Box<SpendLimitReached>),
    /// The owner said earlier that this waits for a person's approval, and now it
    /// doesn't answer.
    CardUnanswered,
    UnexpectedMediaVerdict,
}

const CARD_UNANSWERED: &str = "spend_check_unavailable";
const CARD_UNANSWERED_MESSAGE: &str =
    "This waits for your approval, and Spending Tracker isn't answering right now. Try again in a moment.";
const CARD_RETRY_MS: u64 = 5_000;
const UNEXPECTED_VERDICT: &str = "budget_unexpected_media_verdict";
const UNEXPECTED_VERDICT_MESSAGE: &str =
    "The Spending Tracker returned a verdict for a different kind of request.";

/// Why the owner gave no verdict; logged once per outage so an operator can
/// tell a missing owner from a refusal or an unreadable answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unanswered {
    /// Every list of modules was read, and none has an installed owner.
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
    /// `Ok(false)` lets a Fonso's order go ahead without an approval, so an owner that
    /// may only be stopped or still starting has to count as installed, or as an error.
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

/// Which keys can pay, as far as that is known before routing chooses one.
pub trait KeyList: Send + Sync {
    /// The one usable key of this provider account. `None` if it has several or
    /// none, or if the keys aren't known yet.
    fn only_key(&self, provider: &str, account_provider: &str) -> Option<String>;
}

#[derive(Clone, Default)]
pub struct Budget {
    client: Option<Arc<Client>>,
    keys: Option<Arc<dyn KeyList>>,
}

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
        Self {
            client: Some(Arc::new(Client {
                owner,
                unavailable: AtomicBool::new(false),
                absent: AtomicBool::new(false),
                warmed: AtomicBool::new(false),
                unpriced_missing: AtomicBool::new(false),
                unpriced_extend_missing: AtomicBool::new(false),
            })),
            keys: None,
        }
    }

    pub fn with_keys(mut self, keys: Arc<dyn KeyList>) -> Self {
        self.keys = Some(keys);
        self
    }

    pub fn enabled(&self) -> bool {
        self.client.is_some()
    }

    /// The key that the first question about a spend can name: the owner checks a
    /// key's limit only if the question names the key. With several keys only
    /// routing decides which one pays, and the question is repeated then.
    pub fn only_key(&self, provider: &str, account_provider: &str) -> Option<String> {
        self.keys.as_ref()?.only_key(provider, account_provider)
    }

    pub async fn check(&self, check: SpendCheck) -> Result<Approval, CheckRefusal> {
        let Some(client) = &self.client else {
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

    /// `check` for a question that may have been asked before. Work goes on without an
    /// answer to a first question. But if the last answer was an open approval card,
    /// silence doesn't approve it.
    pub(crate) async fn check_again(
        &self,
        check: SpendCheck,
        card_open: bool,
    ) -> Result<Approval, CheckRefusal> {
        match self.check(check).await? {
            Approval::Unavailable if card_open => Err(CheckRefusal::CardUnanswered),
            approval => Ok(approval),
        }
    }

    pub async fn media_verdict(&self, request: VerdictRequest) -> Result<VerdictReply, Unanswered> {
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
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
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(MEDIA_BOUND, client.owner.withdraw(request_id))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub async fn release(&self, hold_id: &str) -> Result<ReleaseReply, Unanswered> {
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(BOUND, client.owner.release(ReleaseRequest::new(hold_id)))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub fn reservation(&self, id: Option<String>) -> Reservation {
        Reservation {
            budget: self.clone(),
            id,
        }
    }
}

/// A hold that is released unless it is committed: it belongs to whoever placed it
/// until a stored row owns it.
pub struct Reservation {
    budget: Budget,
    id: Option<String>,
}

impl Reservation {
    pub(crate) fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    pub fn commit(mut self) {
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
///
/// It is stored with a job, which repeats it when the paying key is known.
#[derive(Clone, Debug, Serialize, Deserialize)]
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

impl SpendCheck {
    /// Names the key that will pay, if that is certain already.
    pub fn with_key(mut self, credential_id: Option<String>) -> Self {
        self.credential_id = credential_id;
        self
    }

    /// The same question about the key that routing has chosen, or `None` if it
    /// named that key already. It keeps its id: the owner then checks only the
    /// key's limits. Under a new id it would place a second hold.
    ///
    /// The owner never answers this question with an approval card. As it names a key,
    /// the owner only allows it or refuses it, so no card has to be remembered here for
    /// a later attempt.
    pub(crate) fn for_key(&self, credential_id: &str) -> Option<Self> {
        (self.credential_id.as_deref() != Some(credential_id))
            .then(|| self.clone().with_key(Some(credential_id.to_owned())))
    }
}

pub fn mint_request_id() -> String {
    format!("colliculus-{}", uuid::Uuid::new_v4())
}

/// What a person is told. "Limit reached" is said only if it is true: the owner
/// also refuses when it can't tell how much was spent.
fn sentence(limit: &SpendLimit, running: bool) -> &'static str {
    match limit.effective_reason() {
        RefuseReason::LimitReached if limit.scope == Scope::SignIn => KEY_LIMIT_SENTENCE,
        RefuseReason::LimitReached => LIMIT_SENTENCE,
        RefuseReason::TotalsUnsynced if running => UNSYNCED_END_SENTENCE,
        RefuseReason::TotalsUnsynced => UNSYNCED_SENTENCE,
        _ => REFUSED_SENTENCE,
    }
}

fn retry_after_ms(limit: &SpendLimit, now_ms: u64) -> u64 {
    let until_reset = limit.resets_at_ms.saturating_sub(now_ms);
    match limit.effective_reason() {
        RefuseReason::TotalsUnsynced => until_reset.min(UNSYNCED_RETRY_MS),
        _ => until_reset,
    }
}

/// The answer to a request that was not started.
pub fn refusal(error: &CheckRefusal, now_ms: u64) -> Refusal {
    let limit = match error {
        CheckRefusal::Limit(limit) => limit,
        CheckRefusal::CardUnanswered => {
            return Refusal::new(
                CARD_UNANSWERED.into(),
                CARD_UNANSWERED_MESSAGE.into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(CARD_RETRY_MS),
            );
        }
        CheckRefusal::UnexpectedMediaVerdict => {
            return Refusal::new(
                UNEXPECTED_VERDICT.into(),
                UNEXPECTED_VERDICT_MESSAGE.into(),
                RefusalDetail::new(RefusalClass::Permanent),
            );
        }
    };
    let mut detail = RefusalDetail::new(RefusalClass::Transient)
        .with_retry_after_ms(retry_after_ms(&limit.limit, now_ms));
    detail
        .members
        .insert("limit".into(), serde_json::json!(limit.limit));
    if let Some(card_id) = &limit.card_id {
        detail
            .members
            .insert("card_id".into(), card_id.clone().into());
    }
    let sentence = sentence(&limit.limit, false);
    Refusal::new(SPEND_LIMIT_REACHED.into(), sentence.into(), detail)
}

/// The end of a call or a dictation that was already running.
pub fn failure(error: &CheckRefusal, now_ms: u64) -> Failure {
    failure_saying(error, now_ms, true)
}

/// The end of an accepted job of which nothing was sent.
pub fn unstarted_failure(error: &CheckRefusal, now_ms: u64) -> Failure {
    failure_saying(error, now_ms, false)
}

fn failure_saying(error: &CheckRefusal, now_ms: u64, running: bool) -> Failure {
    let limit = match error {
        CheckRefusal::Limit(limit) => limit,
        CheckRefusal::CardUnanswered => {
            return Failure::new(
                CARD_UNANSWERED.into(),
                RefusalClass::Transient,
                CARD_UNANSWERED_MESSAGE.into(),
            );
        }
        CheckRefusal::UnexpectedMediaVerdict => {
            return Failure::new(
                UNEXPECTED_VERDICT.into(),
                RefusalClass::Permanent,
                UNEXPECTED_VERDICT_MESSAGE.into(),
            );
        }
    };
    let SpendLimitReached { limit, card_id, .. } = &**limit;
    let mut detail = spend_limit_failure_detail(limit, card_id.as_deref());
    // The media contract's helper leaves the reason out. Without it, whoever reads
    // the detail would take every refusal for a reached limit.
    detail.insert("reason".into(), limit.effective_reason().as_str().into());
    Failure::new(
        SPEND_LIMIT_REACHED.into(),
        RefusalClass::Transient,
        sentence(limit, running).into(),
    )
    .with_retry_after_ms(retry_after_ms(limit, now_ms))
    .with_detail(detail)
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
    /// `card_open` if the last answer to this question was an open approval card.
    pub async fn start(
        budget: &Budget,
        request: SpendCheck,
        card_open: bool,
    ) -> Result<Self, CheckRefusal> {
        let (approved, hold_id) = match budget.check_again(request.clone(), card_open).await? {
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

    /// Asks the first question again about the key that routing has chosen, unless
    /// it named that key already. Call this after the admission and before
    /// anything is opened at the provider. If it refuses, the hold is still open.
    pub async fn check_key(&mut self, credential_id: &str) -> Result<(), CheckRefusal> {
        let Some(request) = self.request.for_key(credential_id) else {
            return Ok(());
        };
        self.request = request.clone();
        if let Approval::Allowed(hold) = self.reservation.budget.check(request).await? {
            self.approved = true;
            // If no other limit applies, the owner places the hold only now.
            if hold.is_some() {
                self.reservation.id = hold;
            }
        }
        Ok(())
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

    /// The first minute starts now.
    pub fn admitted(&mut self, now_ms: u64) {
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
