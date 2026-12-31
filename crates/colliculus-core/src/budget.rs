//! Spend-limit requests and hold lifecycles shared by batch and live media.

mod allowance;

use allowance::{Allowance, Question};
use async_trait::async_trait;
use atomicwrites::{AllowOverwrite, AtomicFile};
use cortexkit_role_budget::{
    spend_check_action, spending_unsettled_action, spending_unsettled_deadline_ms,
    spending_unsettled_retry_pause, verdict_retry_pause, CatalogAnswer, Kind, LastLimits, Limits,
    OwnerCatalog, RefuseReason, ReleaseReply, Scope, SpendCheck as OwnerCheck, SpendCheckAction,
    SpendLimit, SpendLimitReached, UnpricedVerdictRequest, Verdict, VerdictReply, VerdictRequest,
    WithdrawReply, BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
    LIVE_SPEND_CHECK_GRACE, NEW_SPEND_CHECK_WAIT, SPENDING_UNSETTLED_WAIT,
};
use cortexkit_role_media::errors::{
    spend_limit_failure_detail, Failure, Refusal, RefusalClass, RefusalDetail, SPENDING_UNSETTLED,
    SPEND_LIMIT_REACHED,
};
use cortexkit_role_media::{describe::Engine, jobs::SubmitRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

pub const BOUND: Duration = Duration::from_millis(300);
pub const MEDIA_BOUND: Duration = Duration::from_secs(5);
pub const LIVE_START_WAIT: Duration = Duration::from_secs(10);
const LIVE_KEY_CHECK_WAIT: Duration = Duration::from_secs(3);
/// How long a submit waits for its first answer. The contract allows a minute, but an
/// app gives a submit 20 to 30 seconds. If it gave up first, the person would read that
/// the computer doesn't answer, and not why.
pub const SUBMIT_WAIT: Duration = Duration::from_secs(15);
pub const MINUTE_MS: u64 = 60_000;
pub const LEGACY_OWNER: &str = "astrocyte";
const LIVE_RENEW_AHEAD_MS: u64 = 30_000;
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

/// A reservation or approval request id is meaningful only to the module that answered it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedId {
    pub owner: String,
    pub id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StoredId<T> {
    owner: T,
    id: T,
}

pub type Hold = OwnedId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseUse {
    /// No request covered by this hold went to a provider.
    NothingSent,
    /// A request may have reached a provider and could still be billed.
    MayHaveBeenSent,
}

impl OwnedId {
    pub fn legacy(id: impl Into<String>) -> Self {
        Self {
            owner: LEGACY_OWNER.into(),
            id: id.into(),
        }
    }

    pub fn to_stored(&self) -> String {
        if self.owner == LEGACY_OWNER {
            self.id.clone()
        } else {
            serde_json::to_string(&StoredId {
                owner: &self.owner,
                id: &self.id,
            })
            .expect("a pair of strings always serializes")
        }
    }

    pub fn from_stored(text: String) -> Self {
        // Old ids were opaque strings. A JSON-like id remains one unless it
        // unambiguously has the stored shape for an id with an owner.
        match serde_json::from_str::<StoredId<String>>(&text) {
            Ok(StoredId { owner, id }) if !owner.is_empty() && !id.is_empty() => Self { owner, id },
            _ => Self::legacy(text),
        }
    }
}

impl Serialize for OwnedId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_stored())
    }
}

impl<'de> Deserialize<'de> for OwnedId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from_stored)
    }
}

#[derive(Debug)]
pub enum CheckRefusal {
    Limit(Box<SpendLimitReached>),
    Pending {
        limit: Box<SpendLimitReached>,
        owner: String,
    },
    /// The owner said earlier that this waits for a person's approval, and now it
    /// doesn't answer. May carry causes from its error response.
    CardUnanswered(Option<Value>),
    Unavailable(Option<Value>),
    OtherOwner,
    SpendingUnsettled,
    UnexpectedMediaVerdict,
}

impl CheckRefusal {
    pub fn is_own_key_limit(&self, credential_id: &str) -> bool {
        matches!(self, Self::Limit(reached)
            if Verdict::Refuse { limit: reached.limit.clone() }.is_own_key_limit(credential_id))
    }
}

pub const CHECK_UNAVAILABLE: &str = "spend_check_unavailable";
pub const CHECK_UNAVAILABLE_MESSAGE: &str = "Your spending limits can't be checked right now, because Spending Tracker isn't answering. Try again in a moment.";
const CARD_UNANSWERED_MESSAGE: &str =
    "This waits for your approval, and Spending Tracker isn't answering right now. Try again in a moment.";
pub const CHECK_RETRY_MS: u64 = 5_000;
pub const SPENDING_UNSETTLED_MESSAGE: &str = "Your earlier spending is still being added up, so this couldn't be checked. Try again in a moment.";
const UNEXPECTED_VERDICT: &str = "budget_unexpected_media_verdict";
const UNEXPECTED_VERDICT_MESSAGE: &str =
    "The Spending Tracker returned a verdict for a different kind of request.";

/// Why the owner gave no verdict; logged once per outage so an operator can
/// tell a missing owner from a refusal or an unreadable answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unanswered {
    /// Every list of modules was read, and none has an installed owner.
    NotInstalled,
    Disabled,
    /// No owner reachable, or the call failed in transport.
    Unavailable,
    /// The owner returned an error rather than a verdict.
    Refused {
        code: String,
        /// Causes the owner adapter accepted and bounded before passing them on.
        causes: Option<Value>,
    },
    /// The owner answered, but not with a verdict this build can read.
    Unreadable,
    /// No answer within [`BOUND`] or [`MEDIA_BOUND`].
    TimedOut,
    /// An earlier verdict said to wait, and no new verdict arrived in time.
    SpendingUnsettled,
    /// The owner is running but doesn't list this capability, which the request
    /// needs, so nothing was sent.
    Unsupported(&'static str),
    /// There is a provider, but the hold or approval belongs to a different module.
    OtherOwner,
}

impl Unanswered {
    pub fn reason(&self) -> &str {
        match self {
            Self::NotInstalled => "not_installed",
            Self::Disabled => "disabled",
            Self::Unavailable => "unavailable",
            Self::Refused { code, .. } => code,
            Self::Unreadable => "unreadable_answer",
            Self::TimedOut => "timed_out",
            Self::SpendingUnsettled => SPENDING_UNSETTLED,
            Self::Unsupported(capability) => capability,
            Self::OtherOwner => "other_owner",
        }
    }
}

/// A verdict and what its owner reported about limits.
#[derive(Debug)]
pub struct LimitVerdict<T> {
    pub reply: T,
    pub owner: String,
    /// Outer `None` means the owner doesn't advertise `budget-limits-known/v1`.
    /// `Some(None)` means it advertises the capability but omitted `limits`,
    /// which the contract takes to mean that limits are set.
    pub word: Option<Option<Limits>>,
}

impl<T> LimitVerdict<T> {
    pub fn legacy(reply: T) -> Self {
        Self {
            reply,
            owner: LEGACY_OWNER.into(),
            word: None,
        }
    }
}

#[derive(Clone, Copy)]
pub struct CatalogStatus {
    pub has_provider: bool,
    pub complete: Option<bool>,
    pub running: bool,
    /// A complete catalog confirms there is no installed, enabled budget owner.
    pub no_enabled_owner: bool,
}

#[async_trait]
pub trait Owner: Send + Sync {
    /// `Ok(false)` lets a Fonso's order go ahead without an approval, so an owner that
    /// may only be stopped or still starting has to count as installed, or as an error.
    async fn installed(&self) -> Result<bool, Unanswered> {
        Ok(true)
    }

    async fn limits_catalog(&self) -> Option<CatalogStatus> {
        // Owners without catalog discovery use the legacy behavior.
        Some(CatalogStatus {
            has_provider: false,
            complete: None,
            running: false,
            no_enabled_owner: false,
        })
    }

    fn catalog_changed(&self) {}

    /// Finds the owner and opens its route, bounded by [`WARM_BOUND`] rather
    /// than the verdict's [`BOUND`], so route setup isn't charged to a verdict.
    async fn warm(&self) {}
    async fn verdict(
        &self,
        request: VerdictRequest,
        hold: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered>;
    /// Single-owner implementations use the legacy identity. Resolved routes check
    /// the expected owner before sending, including after a route-open retry.
    async fn verdict_for(
        &self,
        request: VerdictRequest,
        hold: Option<&Hold>,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        if expected_owner.is_some_and(|owner| owner != LEGACY_OWNER) {
            return Err(Unanswered::OtherOwner);
        }
        self.verdict(request, hold).await
    }
    /// Asks about work whose price isn't known. Sent only to an owner that lists
    /// the capability [`unpriced_capability`] names for the request.
    async fn unpriced_verdict(
        &self,
        _request: UnpricedVerdictRequest,
        hold: Option<&Hold>,
        _expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        Err(Unanswered::Unsupported(unpriced_capability(hold)))
    }
    /// Do not send an Alfonso media request to an owner that only serves stack verdicts.
    async fn media_verdict(
        &self,
        _request: VerdictRequest,
        _expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        Err(Unanswered::Unavailable)
    }
    async fn release(&self, hold: &Hold, usage: ReleaseUse) -> Result<ReleaseReply, Unanswered>;
    /// Takes back the open approval card filed for a request that has ended.
    async fn withdraw(&self, _request: &OwnedId) -> Result<WithdrawReply, Unanswered> {
        Err(Unanswered::Unavailable)
    }
}

/// What an owner must list before it is sent this request.
pub fn unpriced_capability(hold: Option<&Hold>) -> &'static str {
    if hold.is_some() {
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
    questions: Arc<Mutex<Questions>>,
}

type Questions = HashMap<String, Weak<tokio::sync::Mutex<()>>>;

struct Client {
    owner: Arc<dyn Owner>,
    outage: Mutex<Outage>,
    absent: AtomicBool,
    /// Set once the owner's route is known to be open; cleared when a verdict
    /// goes unanswered, so the next check opens it again first.
    warmed: AtomicBool,
    unpriced_missing: AtomicBool,
    unpriced_extend_missing: AtomicBool,
    limits: Mutex<LimitsFile>,
    catalog_read: tokio::sync::Mutex<()>,
    owner_running: watch::Sender<u64>,
    catalog_changes: watch::Sender<()>,
    stopped: watch::Sender<bool>,
}

#[derive(Default)]
struct Outage {
    warned: bool,
    waiting_since: Option<Instant>,
}

#[derive(Default, Deserialize, Serialize)]
struct StoredLimits {
    position: u64,
    words: Vec<(Kind, LastLimits)>,
    catalog: Option<CatalogAnswer>,
    #[serde(default)]
    outage_allowance: Allowance,
}

#[derive(Default)]
struct LimitsFile {
    path: Option<PathBuf>,
    state: StoredLimits,
    warned: bool,
    #[cfg(test)]
    fail_writes: bool,
}

impl LimitsFile {
    fn beside(database: &Path) -> Self {
        let mut path = database.as_os_str().to_owned();
        path.push(".limits");
        let path = PathBuf::from(path);
        let read = || -> Option<StoredLimits> {
            let mut bytes = Vec::new();
            // Only a few kinds are known. Don't read an arbitrarily large damaged file.
            File::open(&path)
                .ok()?
                .take(4097)
                .read_to_end(&mut bytes)
                .ok()?;
            if bytes.len() > 4096 {
                return None;
            }
            let state: StoredLimits = serde_json::from_slice(&bytes).ok()?;
            (state.position < u64::MAX / 2).then_some(state)
        };
        let state = read().unwrap_or_default();
        Self {
            path: Some(path),
            state,
            ..Self::default()
        }
    }

    fn tick(&mut self) -> u64 {
        self.state.position += 1;
        self.state.position
    }

    fn observe<T>(
        &mut self,
        kind: Kind,
        asked_at: u64,
        answer: &LimitVerdict<T>,
        verdict: &Verdict,
    ) {
        if self.observe_word(kind, asked_at, answer, verdict) {
            self.write();
        }
    }

    fn observe_stack(&mut self, asked_at: u64, answer: &LimitVerdict<Verdict>) {
        let word_changed = self.observe_word(Kind::Media, asked_at, answer, &answer.reply);
        if self.state.outage_allowance.observe(&answer.reply) || word_changed {
            self.write();
        }
    }

    fn grant(&mut self, question: Question<'_>) -> bool {
        let grant = self.state.outage_allowance.grant(question);
        if grant.changed {
            self.write();
        }
        grant.permitted
    }

    fn observe_word<T>(
        &mut self,
        kind: Kind,
        asked_at: u64,
        answer: &LimitVerdict<T>,
        verdict: &Verdict,
    ) -> bool {
        // A wait itself proves that a limit or rule could apply, even if the
        // owner doesn't also advertise the capability for reporting limits.
        let word = match &answer.word {
            Some(word) => word.clone(),
            None if matches!(verdict, Verdict::Wait { .. }) => None,
            None => return false,
        };
        let answered_at = self.tick();
        let words = &mut self.state.words;
        let i = words
            .iter()
            .position(|(stored, _)| *stored == kind)
            .unwrap_or(words.len());
        if i == words.len() {
            words.push((kind, LastLimits::default()));
        }
        let last = &mut words[i].1;
        let previous = last.word().cloned();
        last.observe(asked_at, answered_at, verdict, word);
        // A readable verdict with a limits word also proves there is an owner,
        // even if the last catalog lookup said nobody was installed.
        let catalog_changed =
            answer.word.is_some() && self.state.catalog != Some(CatalogAnswer::LimitsKnown);
        if catalog_changed {
            self.state.catalog = Some(CatalogAnswer::LimitsKnown);
        }
        catalog_changed || last.word() != previous.as_ref()
    }

    fn catalog(&mut self, status: Option<CatalogStatus>) -> OwnerCatalog {
        let last = self.state.catalog;
        let catalog = status.map_or(OwnerCatalog::IncompleteOrUnreachable { last }, |status| {
            OwnerCatalog::from_response(status.has_provider, status.complete, last)
        });
        if let OwnerCatalog::Definite(answer) = catalog {
            if last != Some(answer) {
                self.state.catalog = Some(answer);
                self.write();
            }
        }
        catalog
    }

    fn word(&self, kind: Kind) -> Option<&Limits> {
        self.state
            .words
            .iter()
            .find(|(stored, _)| *stored == kind)?
            .1
            .word()
    }

    fn write(&mut self) {
        let Some(path) = &self.path else { return };
        let result = self.replace(path);
        if result.is_err() {
            // Don't let the next process skip checks on the strength of stale limits.
            let removed = fs::remove_file(path).or_else(|error| {
                if error.kind() == io::ErrorKind::NotFound {
                    Ok(())
                } else {
                    Err(error)
                }
            });
            if !self.warned {
                self.warned = true;
                tracing::warn!(
                    removed = removed.is_ok(),
                    "could not persist the last spending limits; keeping them in memory"
                );
            }
        }
    }

    fn replace(&self, path: &Path) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_writes {
            return Err(io::Error::from(io::ErrorKind::PermissionDenied));
        }
        AtomicFile::new(path, AllowOverwrite)
            .write(|file| serde_json::to_writer(file, &self.state).map_err(io::Error::from))
            .map_err(io::Error::from)
    }
}

impl Client {
    async fn ask(
        &self,
        check: SpendCheck,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        let SpendCheck {
            request_id,
            estimate,
            agent_id,
            project_id,
            credential_id,
            decision_id,
            hold,
            outage_eligible: _,
        } = check;
        if let Some(estimate) = estimate {
            let mut request = VerdictRequest::new(request_id, Kind::Media, estimate);
            request.agent_id = agent_id;
            request.project_id = project_id;
            request.credential_id = credential_id;
            request.decision_id = decision_id;
            self.owner
                .verdict_for(request, hold.as_ref(), expected_owner)
                .await
        } else {
            let mut request = UnpricedVerdictRequest::new(request_id, Kind::Media);
            request.agent_id = agent_id;
            request.project_id = project_id;
            request.credential_id = credential_id;
            request.decision_id = decision_id;
            self.owner
                .unpriced_verdict(request, hold.as_ref(), expected_owner)
                .await
        }
    }

    async fn catalog(&self) -> (OwnerCatalog, bool, bool) {
        let _read = self.catalog_read.lock().await;
        let status = tokio::time::timeout(BOUND, self.owner.limits_catalog())
            .await
            .ok()
            .flatten();
        let running = status.as_ref().is_some_and(|status| status.running);
        let no_enabled_owner = status.is_some_and(|status| status.no_enabled_owner);
        (
            self.limits.lock().unwrap().catalog(status),
            running,
            no_enabled_owner,
        )
    }

    fn waiting(&self, unanswered: &Unanswered) {
        let mut outage = self.outage.lock().unwrap();
        if outage.waiting_since.is_none() {
            outage.waiting_since = Some(Instant::now());
            tracing::info!(
                reason = unanswered.reason(),
                "waiting for spending tracker to check spending limits"
            );
        }
    }

    fn recovered(&self) {
        let outage = std::mem::take(&mut *self.outage.lock().unwrap());
        if outage.warned || outage.waiting_since.is_some() {
            let waited_ms = outage
                .waiting_since
                .map(|since| since.elapsed().as_millis() as u64);
            tracing::info!(
                waited_ms,
                "spending tracker answering again; spend-limit checks resumed"
            );
        }
    }

    async fn while_running<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        let mut stopped = self.stopped.subscribe();
        tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => None,
            result = work => Some(result),
        }
    }

    async fn retry(&self, catalog: &mut watch::Receiver<u64>, retries: &mut u32) {
        tokio::select! {
            _ = catalog.changed() => {},
            _ = tokio::time::sleep(verdict_retry_pause(*retries)) => {},
        }
        *retries = retries.saturating_add(1);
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
    Allowed(Option<Hold>),
    Unavailable,
    /// The owner is running but can't be asked this without a price.
    Unsupported,
}

enum CheckOutcome {
    Approved(Approval),
    OutageGrant,
    Wait(Duration),
    OtherOwner,
}

fn unsettled_pause(check: OwnerCheck<'_>) -> Option<Duration> {
    if !matches!(spending_unsettled_action(check), SpendCheckAction::Wait) {
        return None;
    }
    let retry_after_ms = match check {
        OwnerCheck::Readable(Verdict::Wait { retry_after_ms, .. }) => *retry_after_ms,
        _ => None,
    };
    Some(spending_unsettled_retry_pause(retry_after_ms))
}

async fn retry_unsettled(catalog: &mut watch::Receiver<()>, pause: Duration, until: Instant) {
    tokio::select! {
        _ = catalog.changed() => {},
        _ = tokio::time::sleep_until(until.min(Instant::now() + pause)) => {},
    }
}

impl Budget {
    pub fn new(owner: Arc<dyn Owner>) -> Self {
        Self {
            client: Some(Arc::new(Client {
                owner,
                outage: Mutex::default(),
                absent: AtomicBool::new(false),
                warmed: AtomicBool::new(false),
                unpriced_missing: AtomicBool::new(false),
                unpriced_extend_missing: AtomicBool::new(false),
                limits: Mutex::default(),
                catalog_read: tokio::sync::Mutex::new(()),
                owner_running: watch::channel(0).0,
                catalog_changes: watch::channel(()).0,
                stopped: watch::channel(false).0,
            })),
            keys: None,
            questions: Arc::default(),
        }
    }

    pub fn with_limits_file(self, database: &Path) -> Self {
        if let Some(client) = &self.client {
            *client.limits.lock().unwrap() = LimitsFile::beside(database);
        }
        self
    }

    pub fn stop_waits(&self) {
        if let Some(client) = &self.client {
            client.stopped.send_replace(true);
        }
    }

    /// An unsettled check retries on any change; an outage check wakes only
    /// when the catalog shows an owner running again.
    pub async fn catalog_changed(&self) {
        if let Some(client) = &self.client {
            client.owner.catalog_changed();
            client.catalog_changes.send_replace(());
            if client.owner_running.receiver_count() > 0 && client.catalog().await.1 {
                client
                    .owner_running
                    .send_modify(|generation| *generation += 1);
            }
        }
    }

    pub(crate) async fn serialize(&self, key: String) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut active = self.questions.lock().unwrap();
            active.retain(|_, entry| entry.strong_count() > 0);
            let entry = active.entry(key).or_default();
            entry.upgrade().unwrap_or_else(|| {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                *entry = Arc::downgrade(&lock);
                lock
            })
        };
        lock.lock_owned().await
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
        self.check_until(check, None, Instant::now() + NEW_SPEND_CHECK_WAIT)
            .await
    }

    pub async fn check_until(
        &self,
        check: SpendCheck,
        approval_owner: Option<&str>,
        until: Instant,
    ) -> Result<Approval, CheckRefusal> {
        self.check_until_for(check, approval_owner.is_some(), approval_owner, until)
            .await
    }

    pub(crate) async fn check_until_for(
        &self,
        check: SpendCheck,
        card_open: bool,
        expected_owner: Option<&str>,
        until: Instant,
    ) -> Result<Approval, CheckRefusal> {
        let Some(client) = &self.client else {
            return Ok(Approval::Unavailable);
        };
        let unmet = |causes| {
            if card_open {
                CheckRefusal::CardUnanswered(causes)
            } else {
                CheckRefusal::Unavailable(causes)
            }
        };
        let mut unsettled_until = None;
        let mut last_causes = None;
        let run = async {
            let _question = self
                .serialize(format!("verdict:{}", check.request_id))
                .await;
            let mut catalog = client.owner_running.subscribe();
            let mut catalog_changes = client.catalog_changes.subscribe();
            let mut retries = 0;
            let mut first = true;
            loop {
                let retry_until = unsettled_until.unwrap_or(until);
                let unsettled = unsettled_until.is_some();
                if !first && Instant::now() >= retry_until {
                    return Err(if unsettled {
                        CheckRefusal::SpendingUnsettled
                    } else {
                        unmet(last_causes.take())
                    });
                }
                let ask = async {
                    // Open a cold route before a new verdict's short deadline.
                    // Renewals don't do this: a live stream must not wait for setup.
                    // When time is short, spend it asking rather than warming.
                    if retry_until > Instant::now() + WARM_BOUND + BOUND
                        && !client.warmed.swap(true, Ordering::AcqRel)
                    {
                        let _ = tokio::time::timeout(WARM_BOUND, client.owner.warm()).await;
                    }
                    self.check_once(
                        &check,
                        card_open,
                        false,
                        unsettled,
                        expected_owner,
                        check.outage_question(),
                    )
                    .await
                };
                first = false;
                // Keep the last refusal during backoff, but a new try may time
                // out without an error frame of its own.
                last_causes = None;
                let verdict = tokio::time::timeout_at(retry_until, ask).await;
                let Ok(verdict) = verdict else {
                    return Err(if unsettled {
                        CheckRefusal::SpendingUnsettled
                    } else {
                        unmet(None)
                    });
                };
                match verdict {
                    Ok(CheckOutcome::Wait(pause)) => {
                        let end = *unsettled_until.get_or_insert_with(|| {
                            until.min(Instant::now() + SPENDING_UNSETTLED_WAIT)
                        });
                        retry_unsettled(&mut catalog_changes, pause, end).await;
                    }
                    Ok(CheckOutcome::Approved(approval)) => return Ok(approval),
                    Ok(CheckOutcome::OutageGrant) => return Ok(Approval::Unavailable),
                    Ok(CheckOutcome::OtherOwner) => return Err(CheckRefusal::OtherOwner),
                    Err(
                        CheckRefusal::CardUnanswered(causes) | CheckRefusal::Unavailable(causes),
                    ) => {
                        last_causes = causes;
                        client.retry(&mut catalog, &mut retries).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        client
            .while_running(tokio::time::timeout_at(until, run))
            .await
            .and_then(Result::ok)
            .unwrap_or_else(|| {
                Err(if unsettled_until.is_some() {
                    CheckRefusal::SpendingUnsettled
                } else {
                    unmet(last_causes)
                })
            })
    }

    async fn check_once(
        &self,
        check: &SpendCheck,
        card_open: bool,
        allow_unpriced_fallback: bool,
        unsettled: bool,
        expected_owner: Option<&str>,
        outage_question: Option<Question<'_>>,
    ) -> Result<CheckOutcome, CheckRefusal> {
        let Some(client) = &self.client else {
            return Ok(CheckOutcome::Approved(Approval::Unavailable));
        };
        let asked_at = client.limits.lock().unwrap().tick();
        let verdict = tokio::time::timeout(BOUND, client.ask(check.clone(), expected_owner))
            .await
            .unwrap_or(Err(Unanswered::TimedOut));
        let answer = match verdict {
            Ok(answer) => answer,
            Err(Unanswered::OtherOwner) => return Ok(CheckOutcome::OtherOwner),
            Err(unanswered) => {
                if matches!(unanswered, Unanswered::Unavailable | Unanswered::TimedOut) {
                    client.warmed.store(false, Ordering::Release);
                }
                if let Some(pause) = unsettled
                    .then(|| unsettled_pause(OwnerCheck::NoReadableVerdict))
                    .flatten()
                {
                    return Ok(CheckOutcome::Wait(pause));
                }
                if allow_unpriced_fallback
                    && matches!(
                        unanswered,
                        Unanswered::Unsupported(BUDGET_UNPRICED_EXTEND_CAPABILITY)
                    )
                {
                    client.log_missing(BUDGET_UNPRICED_EXTEND_CAPABILITY);
                    return Ok(CheckOutcome::Approved(Approval::Unsupported));
                }
                let (catalog, _, no_enabled_owner) = client.catalog().await;
                // A card still counts while its owner is only away. Removing or
                // switching off the owner leaves nobody to answer it.
                if card_open && no_enabled_owner {
                    return Ok(CheckOutcome::Approved(Approval::Unavailable));
                }
                let mut limits = client.limits.lock().unwrap();
                let should_wait = !matches!(
                    spend_check_action(
                        OwnerCheck::NoReadableVerdict,
                        catalog,
                        limits.word(Kind::Media),
                    ),
                    SpendCheckAction::GoOn
                );
                if should_wait
                    && !card_open
                    && !unsettled
                    && outage_question.is_some_and(|question| limits.grant(question))
                {
                    return Ok(CheckOutcome::OutageGrant);
                }
                if card_open || should_wait {
                    client.waiting(&unanswered);
                    let causes = match unanswered {
                        Unanswered::Refused { causes, .. } => causes,
                        _ => None,
                    };
                    return Err(if card_open {
                        CheckRefusal::CardUnanswered(causes)
                    } else {
                        CheckRefusal::Unavailable(causes)
                    });
                }
                if let Unanswered::Unsupported(capability) = unanswered {
                    client.log_missing(capability);
                    return Ok(CheckOutcome::Approved(Approval::Unsupported));
                }
                let mut outage = client.outage.lock().unwrap();
                if !outage.warned {
                    outage.warned = true;
                    tracing::warn!(
                        reason = unanswered.reason(),
                        "spending tracker unavailable; paid media is proceeding without a spend-limit check"
                    );
                }
                return Ok(CheckOutcome::Approved(Approval::Unavailable));
            }
        };
        client
            .limits
            .lock()
            .unwrap()
            .observe_stack(asked_at, &answer);
        client.recovered();
        if let Some(pause) = unsettled_pause(OwnerCheck::Readable(&answer.reply)) {
            return Ok(CheckOutcome::Wait(pause));
        }
        match answer.reply {
            Verdict::Allow { hold_id, .. } => Ok(CheckOutcome::Approved(Approval::Allowed(
                hold_id.map(|id| Hold {
                    owner: answer.owner,
                    id,
                }),
            ))),
            Verdict::Refuse { limit } => {
                Err(CheckRefusal::Limit(Box::new(SpendLimitReached::new(limit))))
            }
            Verdict::Pending { limit, card_id } => Err(CheckRefusal::Pending {
                limit: Box::new(SpendLimitReached::new(limit).with_card_id(card_id)),
                owner: answer.owner,
            }),
            _ => {
                tracing::warn!(
                    request_id = check.request_id,
                    code = UNEXPECTED_VERDICT,
                    "stack budget check refused"
                );
                Err(CheckRefusal::UnexpectedMediaVerdict)
            }
        }
    }

    pub async fn media_verdict(
        &self,
        request: VerdictRequest,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        self.media_verdict_until(request, None, Instant::now() + NEW_SPEND_CHECK_WAIT)
            .await
    }

    pub async fn media_verdict_until(
        &self,
        request: VerdictRequest,
        expected_owner: Option<&str>,
        until: Instant,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        self.strict_media_verdict(
            request,
            expected_owner,
            true,
            until.min(Instant::now() + NEW_SPEND_CHECK_WAIT),
        )
        .await
    }

    /// Once the order has an owner, its durable timers already schedule repeats.
    pub async fn poll_media_verdict(
        &self,
        request: VerdictRequest,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        self.strict_media_verdict(
            request,
            expected_owner,
            false,
            Instant::now() + NEW_SPEND_CHECK_WAIT,
        )
        .await
    }

    async fn strict_media_verdict(
        &self,
        request: VerdictRequest,
        expected_owner: Option<&str>,
        wait: bool,
        until: Instant,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
        if request.validate().is_err()
            || !request
                .media
                .as_ref()
                .is_some_and(|media| media.media_use == cortexkit_role_budget::MediaUse::Alfonso)
        {
            return Err(Unanswered::Unreadable);
        }
        let mut unsettled_until = None;
        let run = async {
            let _question = self
                .serialize(format!("verdict:{}", request.request_id))
                .await;
            let mut catalog = client.owner_running.subscribe();
            let mut catalog_changes = client.catalog_changes.subscribe();
            let mut retries = 0;
            loop {
                let retry_until = unsettled_until.unwrap_or(until);
                let unmet = || {
                    if unsettled_until.is_some() {
                        Unanswered::SpendingUnsettled
                    } else {
                        Unanswered::TimedOut
                    }
                };
                if Instant::now() >= retry_until {
                    return Err(unmet());
                }
                let installed = tokio::time::timeout_at(
                    retry_until.min(Instant::now() + BOUND),
                    client.owner.installed(),
                )
                .await;
                if Instant::now() >= retry_until {
                    return Err(unmet());
                }
                match installed {
                    Ok(Ok(false) | Err(Unanswered::Disabled)) if unsettled_until.is_some() => {
                        if let Some(pause) = unsettled_pause(OwnerCheck::NoReadableVerdict) {
                            retry_unsettled(&mut catalog_changes, pause, retry_until).await;
                            continue;
                        }
                    }
                    Ok(Ok(false)) => {
                        if !client.absent.swap(true, Ordering::AcqRel) {
                            tracing::info!("spending tracker not installed; media tools have no spending limit");
                        }
                        client.warmed.store(false, Ordering::Release);
                        return Err(Unanswered::NotInstalled);
                    }
                    Ok(Err(Unanswered::Disabled)) => return Err(Unanswered::Disabled),
                    _ => {}
                }
                if client.absent.swap(false, Ordering::AcqRel) {
                    tracing::info!(
                        "spending tracker is installed; media tools require a spending decision"
                    );
                }
                let asked_at = client.limits.lock().unwrap().tick();
                let answer = tokio::time::timeout_at(
                    retry_until.min(Instant::now() + MEDIA_BOUND),
                    client.owner.media_verdict(request.clone(), expected_owner),
                )
                .await
                .unwrap_or(Err(Unanswered::TimedOut));
                match answer {
                    Ok(answer) => {
                        client.limits.lock().unwrap().observe(
                            request.kind,
                            asked_at,
                            &answer,
                            &answer.reply.verdict,
                        );
                        client.recovered();
                        if let Some(pause) = wait
                            .then(|| unsettled_pause(OwnerCheck::Readable(&answer.reply.verdict)))
                            .flatten()
                        {
                            let end = *unsettled_until.get_or_insert_with(|| {
                                until.min(Instant::now() + SPENDING_UNSETTLED_WAIT)
                            });
                            retry_unsettled(&mut catalog_changes, pause, end).await;
                            continue;
                        }
                        return Ok(answer);
                    }
                    Err(Unanswered::OtherOwner) => return Err(Unanswered::OtherOwner),
                    Err(_) if unsettled_until.is_some() => {
                        if let Some(pause) = unsettled_pause(OwnerCheck::NoReadableVerdict) {
                            retry_unsettled(&mut catalog_changes, pause, retry_until).await;
                            continue;
                        }
                    }
                    Err(unanswered) if wait => client.waiting(&unanswered),
                    Err(unanswered) => return Err(unanswered),
                }
                client.retry(&mut catalog, &mut retries).await;
            }
        };
        client
            .while_running(tokio::time::timeout_at(until, run))
            .await
            .and_then(Result::ok)
            .unwrap_or_else(|| {
                Err(if unsettled_until.is_some() {
                    Unanswered::SpendingUnsettled
                } else {
                    Unanswered::TimedOut
                })
            })
    }

    pub async fn withdraw(&self, request: &OwnedId) -> Result<WithdrawReply, Unanswered> {
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(MEDIA_BOUND, client.owner.withdraw(request))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub async fn release(
        &self,
        hold: &Hold,
        usage: ReleaseUse,
    ) -> Result<ReleaseReply, Unanswered> {
        let client = self.client.as_ref().ok_or(Unanswered::Unavailable)?;
        tokio::time::timeout(BOUND, client.owner.release(hold, usage))
            .await
            .unwrap_or(Err(Unanswered::TimedOut))
    }

    pub fn reservation(&self, hold: Option<Hold>, usage: ReleaseUse) -> Reservation {
        Reservation {
            budget: self.clone(),
            hold,
            usage,
        }
    }
}

/// A hold that is released unless it is committed: it belongs to whoever placed it
/// until a stored row owns it.
pub struct Reservation {
    budget: Budget,
    hold: Option<Hold>,
    usage: ReleaseUse,
}

impl Reservation {
    pub(crate) fn hold(&self) -> Option<&Hold> {
        self.hold.as_ref()
    }

    pub fn commit(mut self) {
        self.hold.take();
    }

    pub(crate) async fn release(mut self) {
        if let Some(hold) = self.hold.take() {
            let _ = self.budget.release(&hold, self.usage).await;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let (Some(hold), Ok(runtime)) = (self.hold.take(), tokio::runtime::Handle::try_current())
        {
            let budget = self.budget.clone();
            let usage = self.usage;
            runtime.spawn(async move {
                let _ = budget.release(&hold, usage).await;
            });
        }
    }
}

#[derive(Clone, Default)]
pub struct Attribution {
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    /// Closes when the caller stops waiting for the initial spending check.
    pub caller: Option<watch::Receiver<()>>,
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
            hold: None,
            outage_eligible: false,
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
    #[serde(rename = "hold_id")]
    hold: Option<Hold>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    outage_eligible: bool,
}

impl SpendCheck {
    /// Makes this question eligible for the small allowance when the owner is away.
    pub fn with_outage_allowance(mut self, eligible: bool) -> Self {
        self.outage_eligible = eligible;
        self
    }

    fn outage_question(&self) -> Option<Question<'_>> {
        self.outage_eligible.then_some(Question {
            request_id: &self.request_id,
            minute: None,
            estimate: self.estimate,
        })
    }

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
        (self.credential_id.as_deref() != Some(credential_id)).then(|| {
            let mut check = self.clone().with_key(Some(credential_id.to_owned()));
            check.hold = None;
            check
        })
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
        CheckRefusal::Limit(limit) | CheckRefusal::Pending { limit, .. } => limit,
        CheckRefusal::SpendingUnsettled => {
            return Refusal::new(
                SPENDING_UNSETTLED.into(),
                SPENDING_UNSETTLED_MESSAGE.into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(CHECK_RETRY_MS),
            );
        }
        CheckRefusal::CardUnanswered(_)
        | CheckRefusal::Unavailable(_)
        | CheckRefusal::OtherOwner => {
            let mut detail =
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(CHECK_RETRY_MS);
            if let CheckRefusal::CardUnanswered(Some(causes))
            | CheckRefusal::Unavailable(Some(causes)) = error
            {
                detail.members.insert("causes".into(), causes.clone());
            }
            return Refusal::new(
                CHECK_UNAVAILABLE.into(),
                check_unavailable_sentence(error).into(),
                detail,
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
        CheckRefusal::Limit(limit) | CheckRefusal::Pending { limit, .. } => limit,
        CheckRefusal::SpendingUnsettled => {
            return Failure::new(
                SPENDING_UNSETTLED.into(),
                RefusalClass::Transient,
                SPENDING_UNSETTLED_MESSAGE.into(),
            )
            .with_retry_after_ms(CHECK_RETRY_MS);
        }
        CheckRefusal::CardUnanswered(_) | CheckRefusal::Unavailable(_) => {
            return Failure::new(
                CHECK_UNAVAILABLE.into(),
                RefusalClass::Transient,
                check_unavailable_sentence(error).into(),
            )
            .with_retry_after_ms(CHECK_RETRY_MS);
        }
        CheckRefusal::OtherOwner => {
            return Failure::new(
                CHECK_UNAVAILABLE.into(),
                RefusalClass::Permanent,
                CHECK_UNAVAILABLE_MESSAGE.into(),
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
    Failure::new(
        SPEND_LIMIT_REACHED.into(),
        RefusalClass::Transient,
        sentence(limit, running).into(),
    )
    .with_retry_after_ms(retry_after_ms(limit, now_ms))
    .with_detail(spend_limit_failure_detail(limit, card_id.as_deref()))
}

fn check_unavailable_sentence(error: &CheckRefusal) -> &'static str {
    if matches!(error, CheckRefusal::CardUnanswered(_)) {
        CARD_UNANSWERED_MESSAGE
    } else {
        CHECK_UNAVAILABLE_MESSAGE
    }
}

pub struct LiveHold {
    /// The first check. Its estimate stays as first asked, because the owner
    /// refuses a repeat of the same id with another one.
    request: SpendCheck,
    /// What each further minute costs. It differs from the first check's
    /// estimate when that repeats a question asked before the price changed.
    minute_estimate: Option<u64>,
    reservation: Reservation,
    owner_changed: bool,
    /// Minutes without a price that the owner can't add to `reservation`.
    /// A minute may be approved before the preceding one's hold can be released.
    minute_reservations: Vec<(u64, Reservation)>,
    approved: bool,
    minute: u64,
    next_at_ms: u64,
    allowed_until_ms: u64,
    start_until: Instant,
    last_start_answer: Option<Instant>,
    last_answered_ms: u64,
    outage_granted_until_ms: u64,
    waiting_for_answer: bool,
    outage_retries: u32,
    unsettled_until_ms: Option<u64>,
    renewal: Option<SpendCheck>,
    renewal_refusal: Option<CheckRefusal>,
}

impl LiveHold {
    /// Name the owner if the last answer to this question opened an approval card.
    pub async fn start(
        budget: &Budget,
        request: SpendCheck,
        approval_owner: Option<&str>,
    ) -> Result<Self, CheckRefusal> {
        Self::start_until(
            budget,
            request,
            approval_owner,
            Instant::now() + LIVE_START_WAIT,
        )
        .await
    }

    pub(crate) async fn start_until(
        budget: &Budget,
        request: SpendCheck,
        approval_owner: Option<&str>,
        until: Instant,
    ) -> Result<Self, CheckRefusal> {
        let (approved, hold_id) = match budget
            .check_until(request.clone(), approval_owner, until)
            .await?
        {
            Approval::Allowed(hold) => (true, hold),
            Approval::Unavailable | Approval::Unsupported => (false, None),
        };
        Ok(Self {
            minute_estimate: request.estimate,
            request,
            reservation: budget.reservation(hold_id, ReleaseUse::NothingSent),
            owner_changed: false,
            minute_reservations: Vec::new(),
            approved,
            minute: 0,
            next_at_ms: u64::MAX,
            allowed_until_ms: 0,
            start_until: until,
            last_start_answer: approved.then(Instant::now),
            last_answered_ms: 0,
            outage_granted_until_ms: 0,
            waiting_for_answer: false,
            outage_retries: 0,
            unsettled_until_ms: None,
            renewal: None,
            renewal_refusal: None,
        })
    }

    /// Asks the first question again about the key that routing has chosen, unless
    /// it named that key already. Call this after the admission and before
    /// anything is opened at the provider. If it refuses, the hold is still open.
    pub async fn check_key(&mut self, credential_id: &str) -> Result<(), CheckRefusal> {
        self.check_key_until(credential_id, self.key_check_deadline())
            .await
    }

    pub fn key_check_deadline(&self) -> Instant {
        // Routing and context preparation may have used up the original wait.
        self.start_until.max(Instant::now() + LIVE_KEY_CHECK_WAIT)
    }

    pub async fn check_key_until(
        &mut self,
        credential_id: &str,
        until: Instant,
    ) -> Result<(), CheckRefusal> {
        let Some(request) = self.request.for_key(credential_id) else {
            return Ok(());
        };
        self.request = request.clone();
        let expected_owner = self.reservation.hold().map(|hold| hold.owner.as_str());
        if let Approval::Allowed(hold) = self
            .reservation
            .budget
            .check_until_for(
                request,
                false,
                expected_owner,
                self.key_check_deadline().min(until),
            )
            .await?
        {
            self.approved = true;
            self.last_start_answer = Some(Instant::now());
            // If no other limit applies, the owner places the hold only now.
            if hold.is_some() {
                self.reservation.hold = hold;
            }
        }
        Ok(())
    }

    pub fn usage_id(&self) -> Option<&str> {
        self.approved.then_some(self.request.request_id.as_str())
    }

    /// Hand off release to a durable duty. The recipient must release the hold
    /// itself if writing that duty fails; dropping this guard no longer does it.
    pub fn take_hold(&mut self) -> Option<Hold> {
        let hold = self.reservation.hold.take()?;
        // Extensions still name the same hold, even when release belongs to the store.
        self.request.hold = Some(hold.clone());
        Some(hold)
    }

    /// An interrupted provider connection can still incur spend, even if it
    /// never answers. Record the attempt before opening it.
    pub fn mark_provider_send(&mut self) {
        self.reservation.usage = ReleaseUse::MayHaveBeenSent;
        for (_, minute) in &mut self.minute_reservations {
            minute.usage = ReleaseUse::MayHaveBeenSent;
        }
    }

    /// The first minute starts now.
    pub fn admitted(&mut self, now_ms: u64) {
        self.mark_provider_send();
        self.last_answered_ms = self.last_start_answer.take().map_or(now_ms, |answer| {
            now_ms.saturating_sub(answer.elapsed().as_millis() as u64)
        });
        self.allowed_until_ms = now_ms.saturating_add(MINUTE_MS);
        self.next_at_ms = self.allowed_until_ms.saturating_sub(LIVE_RENEW_AHEAD_MS);
    }

    pub fn due(&self, now_ms: u64) -> bool {
        now_ms >= self.next_at_ms()
    }

    /// The next check or the end of a minute with a hold of its own.
    pub fn next_at_ms(&self) -> u64 {
        self.minute_reservations
            .first()
            .map_or(self.next_at_ms, |(expires, _)| {
                self.next_at_ms.min(*expires)
            })
    }

    /// Return the match key only when recovering the first explicit allowance.
    pub async fn extend(&mut self, now_ms: u64) -> Result<Option<&str>, CheckRefusal> {
        self.minute_reservations
            .retain(|(expires, _)| now_ms < *expires);
        if self.unsettled_until_ms.is_some_and(|until| now_ms >= until) {
            return Err(CheckRefusal::SpendingUnsettled);
        }
        if now_ms < self.next_at_ms {
            return Ok(None);
        }
        if self.owner_changed {
            return Err(CheckRefusal::Unavailable(None));
        }
        let grace_until = self
            .last_answered_ms
            .saturating_add(LIVE_SPEND_CHECK_GRACE.as_millis() as u64)
            .max(self.outage_granted_until_ms);
        if self.waiting_for_answer && now_ms >= grace_until {
            return Err(CheckRefusal::Unavailable(None));
        }
        let budget = &self.reservation.budget;
        let base_hold = self
            .reservation
            .hold
            .as_ref()
            .or(self.request.hold.as_ref());
        let mut request = self.renewal.take().unwrap_or_else(|| {
            let mut request = self.request.clone();
            self.minute += 1;
            // Until the first hold, keep the match key already used for usage.
            if let Some(hold) = base_hold {
                request.request_id = format!("{}:minute-{}", request.request_id, self.minute);
                request.estimate = self.minute_estimate;
                request.hold = Some(hold.clone());
            }
            request
        });
        let started = Instant::now();
        let prior_refusal = self.renewal_refusal.take();
        let needs_verdict = self.unsettled_until_ms.is_some() || prior_refusal.is_some();
        let approval_owner = match &prior_refusal {
            Some(CheckRefusal::Pending { owner, .. }) => Some(owner.as_str()),
            _ => None,
        };
        let expected_owner = base_hold.map(|hold| hold.owner.as_str()).or(approval_owner);
        // Without a hold the wire question still has its original id and terms.
        // The allowance counts each new minute, not each wire question.
        let outage_question = self.request.outage_question().map(|question| Question {
            minute: Some(self.minute),
            estimate: self.minute_estimate,
            ..question
        });
        let ask = async {
            let verdict = budget
                .check_once(
                    &request,
                    false,
                    true,
                    needs_verdict,
                    expected_owner,
                    outage_question,
                )
                .await;
            if request.hold.is_some()
                && matches!(verdict, Ok(CheckOutcome::Approved(Approval::Unsupported)))
            {
                // Nothing was sent under this id, so the same owner can be
                // asked for a separate hold for this unpriced minute.
                request.hold = None;
                budget
                    .check_once(
                        &request,
                        false,
                        false,
                        needs_verdict,
                        expected_owner,
                        outage_question,
                    )
                    .await
            } else {
                verdict
            }
        };
        let verdict = if let Some(until) = self.unsettled_until_ms {
            let end = started + Duration::from_millis(until.saturating_sub(now_ms));
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(end) => return Err(CheckRefusal::SpendingUnsettled),
                verdict = ask => verdict,
            }
        } else if prior_refusal.is_some() {
            // This is the last check at the paid minute's end. It cannot turn
            // into a wait or spend time looking up the owner again.
            tokio::time::timeout_at(started + BOUND, ask)
                .await
                .unwrap_or(Err(CheckRefusal::Unavailable(None)))
        } else if self.waiting_for_answer {
            let end = started + Duration::from_millis(grace_until.saturating_sub(now_ms));
            tokio::time::timeout_at(end, ask)
                .await
                .unwrap_or(Err(CheckRefusal::Unavailable(None)))
        } else {
            ask.await
        };
        let answered_at = now_ms.saturating_add(started.elapsed().as_millis() as u64);
        if matches!(verdict, Ok(CheckOutcome::OtherOwner)) {
            // A replacement cannot extend this call. Let the paid minute
            // finish, but do not grant the grace period for a silent owner.
            self.owner_changed = true;
            self.unsettled_until_ms = None;
            self.next_at_ms = self.allowed_until_ms;
            return if answered_at < self.allowed_until_ms {
                Ok(None)
            } else {
                Err(CheckRefusal::Unavailable(None))
            };
        }
        if let Some(refused) = prior_refusal {
            if !matches!(
                verdict,
                Ok(CheckOutcome::Approved(Approval::Allowed(_)))
                    | Err(CheckRefusal::Limit(_)
                        | CheckRefusal::Pending { .. }
                        | CheckRefusal::UnexpectedMediaVerdict)
            ) {
                return Err(refused);
            }
        }
        match verdict {
            Ok(CheckOutcome::Wait(pause)) => {
                // Spending Tracker's return must not cut off work that was
                // already allowed to continue through the outage.
                let allowed_until = if self.waiting_for_answer {
                    grace_until
                } else {
                    self.allowed_until_ms
                };
                let end = *self.unsettled_until_ms.get_or_insert_with(|| {
                    spending_unsettled_deadline_ms(answered_at, Some(allowed_until), None)
                });
                if answered_at >= end {
                    return Err(CheckRefusal::SpendingUnsettled);
                }
                self.waiting_for_answer = false;
                self.outage_retries = 0;
                self.next_at_ms = answered_at
                    .saturating_add(pause.as_millis() as u64)
                    .min(end);
                self.renewal = Some(request);
            }
            Ok(outcome @ (CheckOutcome::Approved(_) | CheckOutcome::OutageGrant)) => {
                self.waiting_for_answer = false;
                self.outage_retries = 0;
                self.unsettled_until_ms = None;
                self.allowed_until_ms = self
                    .allowed_until_ms
                    .max(answered_at)
                    .saturating_add(MINUTE_MS);
                self.next_at_ms = self.allowed_until_ms.saturating_sub(LIVE_RENEW_AHEAD_MS);
                let CheckOutcome::Approved(approval) = outcome else {
                    self.outage_granted_until_ms = self.allowed_until_ms;
                    return Ok(None);
                };
                // Also where nobody had to be asked. Otherwise a Tracker that is
                // installed during a long call would end it with its first silence.
                self.last_answered_ms = answered_at;
                let Approval::Allowed(hold) = approval else {
                    return Ok(None);
                };
                if base_hold.is_none() {
                    self.reservation.hold = hold;
                    if !self.approved {
                        self.approved = true;
                        return Ok(self.usage_id());
                    }
                } else if request.hold.is_none() && hold.is_some() {
                    let minute = budget.reservation(hold, self.reservation.usage);
                    self.minute_reservations
                        .push((self.allowed_until_ms, minute));
                }
            }
            Err(CheckRefusal::Unavailable(_)) if now_ms < grace_until => {
                self.waiting_for_answer = true;
                let pause = verdict_retry_pause(self.outage_retries);
                self.outage_retries = self.outage_retries.saturating_add(1);
                // Leave time for a final verdict, but do not delay the end if
                // the owner still doesn't answer.
                let last_try = grace_until.saturating_sub(BOUND.as_millis() as u64);
                self.next_at_ms = if now_ms < last_try && answered_at < last_try {
                    answered_at
                        .saturating_add(pause.as_millis() as u64)
                        .min(last_try)
                } else {
                    grace_until
                };
                // The owner may have extended the hold before the answer was lost.
                // Repeating the id avoids reserving that minute a second time.
                self.renewal = Some(request);
            }
            Err(error @ (CheckRefusal::Limit(_) | CheckRefusal::Pending { .. }))
                if answered_at < self.allowed_until_ms =>
            {
                // This refusal is for the next minute, not the one already paid
                // for. Ask once more at the boundary in case approval came in.
                self.waiting_for_answer = false;
                self.outage_retries = 0;
                self.unsettled_until_ms = None;
                self.next_at_ms = self.allowed_until_ms;
                self.renewal = Some(request);
                self.renewal_refusal = Some(error);
            }
            Err(error) => return Err(error),
            Ok(CheckOutcome::OtherOwner) => unreachable!("handled before applying the verdict"),
        }
        Ok(None)
    }

    pub async fn release(self) {
        for (_, minute) in self.minute_reservations {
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

/// Turn a live refusal into its wire answer when it arrives. In particular,
/// searching must not change the first refusal's relative retry time.
pub struct LiveKeyCheck<'a>(pub &'a mut LiveHold, pub &'a dyn crate::clock::Clock);

#[async_trait]
impl crate::routing::other_key::PayingKeyCheck for LiveKeyCheck<'_> {
    type Allowed = ();
    type Error = Refusal;

    async fn paying_key_check(
        &mut self,
        credential_id: &str,
        until: Instant,
    ) -> Result<(), crate::routing::other_key::KeyRefusal<Refusal>> {
        self.0
            .check_key_until(credential_id, until)
            .await
            .map_err(|error| crate::routing::other_key::KeyRefusal {
                own_limit: error.is_own_key_limit(credential_id),
                error: refusal(&error, self.1.now_ms()),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn budget_hold_owner_storage_only_recognizes_exact_nonempty_pairs() {
        for id in [
            "plain-id",
            "{}",
            "{broken",
            r#"{"owner":"other","id":"id","extra":0}"#,
            r#"{"owner":"other","id":""}"#,
            r#"{"owner":"","id":"id"}"#,
            r#"{"owner":"other","id":"id","id":"other-id"}"#,
        ] {
            let hold = Hold::from_stored(id.into());
            assert_eq!(hold, Hold::legacy(id));
            assert_eq!(hold.to_stored(), id);
            let bytes = serde_json::to_string(id).unwrap();
            assert_eq!(serde_json::from_str::<Hold>(&bytes).unwrap(), hold);
            assert_eq!(serde_json::to_string(&hold).unwrap(), bytes);
        }
        let text = r#"{"owner":"other","id":"id"}"#;
        let hold = Hold::from_stored(text.into());
        assert_eq!(
            hold,
            Hold {
                owner: "other".into(),
                id: "id".into()
            }
        );
        assert_eq!(hold.to_stored(), text);
    }

    #[derive(Default)]
    struct StartingOwner(std::sync::atomic::AtomicU8);

    #[async_trait]
    impl Owner for StartingOwner {
        async fn verdict(
            &self,
            _: VerdictRequest,
            _: Option<&Hold>,
        ) -> Result<LimitVerdict<Verdict>, Unanswered> {
            match self.0.load(Ordering::SeqCst) {
                1 => Ok(LimitVerdict {
                    word: Some(Some(Limits::Set)),
                    ..LimitVerdict::legacy(Verdict::allow())
                }),
                3 => Ok(LimitVerdict::legacy(Verdict::wait(250))),
                _ => Err(Unanswered::Unavailable),
            }
        }

        async fn limits_catalog(&self) -> Option<CatalogStatus> {
            match self.0.load(Ordering::SeqCst) {
                0 => Some(CatalogStatus {
                    has_provider: false,
                    complete: Some(true),
                    running: false,
                    no_enabled_owner: true,
                }),
                1 => panic!("a readable verdict needs no catalog lookup"),
                _ => None,
            }
        }

        async fn release(&self, _: &Hold, _: ReleaseUse) -> Result<ReleaseReply, Unanswered> {
            panic!("the owner granted no hold")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spend_outage_readable_verdict_replaces_catalog_absence_even_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let owner = Arc::new(StartingOwner::default());
        let client = || Budget::new(owner.clone()).with_limits_file(&path);
        let mut budget = client();
        let request = |id: &str| Attribution::default().request(id.into(), Some(10), None);

        assert_eq!(
            budget.check(request("absent")).await.unwrap(),
            Approval::Unavailable
        );
        owner.0.store(1, Ordering::SeqCst);
        assert_eq!(
            budget.check(request("installed")).await.unwrap(),
            Approval::Allowed(None)
        );
        owner.0.store(2, Ordering::SeqCst);

        for restart in [false, true] {
            if restart {
                budget = client();
            }
            let started = Instant::now();
            assert!(matches!(
                budget
                    .check_until(request("silent"), None, started + Duration::from_secs(3))
                    .await,
                Err(CheckRefusal::Unavailable(None))
            ));
            assert_eq!(started.elapsed(), Duration::from_secs(3));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spend_limit_first_try_at_the_deadline_asks_before_refusing() {
        let owner = Arc::new(StartingOwner(1.into()));
        let budget = Budget::new(owner);
        let request = Attribution::default().request("first-try".into(), Some(10), None);
        assert_eq!(
            budget
                .check_until(request, None, Instant::now())
                .await
                .unwrap(),
            Approval::Allowed(None)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn allowance_count_and_stack_wait_block_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let owner = Arc::new(StartingOwner(1.into()));
        let client = || Budget::new(owner.clone()).with_limits_file(&path);
        let question = |id: &str, price| {
            Attribution::default()
                .request(id.into(), Some(price), None)
                .with_outage_allowance(true)
        };
        let budget = client();
        budget.check(question("learn-set", 1)).await.unwrap();
        owner.0.store(2, Ordering::SeqCst);
        assert_eq!(
            budget
                .check(question("before-restart", 350_000_000))
                .await
                .unwrap(),
            Approval::Unavailable
        );
        drop(budget);

        let budget = client();
        let now = Instant::now();
        assert!(matches!(
            budget
                .check_until(
                    question("over-remaining", 150_000_001),
                    None,
                    now + Duration::from_secs(2)
                )
                .await,
            Err(CheckRefusal::Unavailable(None))
        ));
        assert_eq!(now.elapsed(), Duration::from_secs(2));
        assert_eq!(
            budget.check(question("fits", 150_000_000)).await.unwrap(),
            Approval::Unavailable
        );

        owner.0.store(3, Ordering::SeqCst);
        assert!(matches!(
            budget
                .check_until(
                    question("unsettled", 1),
                    None,
                    Instant::now() + Duration::from_millis(250)
                )
                .await,
            Err(CheckRefusal::SpendingUnsettled)
        ));
        drop(budget);
        owner.0.store(2, Ordering::SeqCst);
        let budget = client();
        // Even a free question cannot use the allowance when blocked.
        assert!(matches!(
            budget
                .check_until(
                    question("zero", 0),
                    None,
                    Instant::now() + Duration::from_secs(2)
                )
                .await,
            Err(CheckRefusal::Unavailable(None))
        ));
        owner.0.store(1, Ordering::SeqCst);
        budget.check(question("clear", 1)).await.unwrap();
        owner.0.store(2, Ordering::SeqCst);
        assert_eq!(
            budget
                .check(question("new-outage", 500_000_000))
                .await
                .unwrap(),
            Approval::Unavailable
        );
    }

    #[tokio::test(start_paused = true)]
    async fn allowance_live_renewal_uses_current_price_even_when_the_wire_price_cannot_change() {
        let owner = Arc::new(StartingOwner(1.into()));
        let budget = Budget::new(owner.clone());
        let check = |id: &str, price| {
            Attribution::default()
                .request(id.into(), Some(price), None)
                .with_outage_allowance(true)
        };
        budget.check(check("learn-limits", 1)).await.unwrap();
        owner.0.store(2, Ordering::SeqCst);
        let mut live = LiveHold::start(&budget, check("live", 400_000_000), None)
            .await
            .unwrap()
            .with_minute_estimate(Some(100_000_000));
        live.admitted(0);
        live.extend(30_000).await.unwrap();
        assert_eq!(live.next_at_ms(), 90_000);
        live.extend(90_000).await.unwrap();
        assert_eq!(live.next_at_ms(), 91_000);
    }

    #[test]
    fn allowance_limits_file_is_readable_in_both_versions() {
        #[derive(Deserialize)]
        struct PreviousLimits {
            position: u64,
            words: Vec<(Kind, LastLimits)>,
            catalog: Option<CatalogAnswer>,
        }

        let old = r#"{"position":7,"words":[],"catalog":null}"#;
        let mut state: StoredLimits = serde_json::from_str(old).unwrap();
        assert_eq!(state.position, 7);
        assert!(
            state
                .outage_allowance
                .grant(Question {
                    request_id: "old-file",
                    minute: None,
                    estimate: Some(500_000_000),
                })
                .permitted
        );
        let mut file = LimitsFile {
            state,
            ..LimitsFile::default()
        };
        let asked = file.tick();
        answer(&mut file, asked, Limits::Set);
        let old_reader: PreviousLimits =
            serde_json::from_value(serde_json::to_value(&file.state).unwrap()).unwrap();
        assert_eq!(old_reader.position, 9);
        assert_eq!(old_reader.words[0].0, Kind::Media);
        assert_eq!(old_reader.words[0].1.word(), Some(&Limits::Set));
        assert_eq!(old_reader.catalog, Some(CatalogAnswer::LimitsKnown));
    }

    fn answer(file: &mut LimitsFile, asked: u64, limits: Limits) {
        let reply = LimitVerdict {
            word: Some(Some(limits)),
            ..LimitVerdict::legacy(Verdict::allow())
        };
        file.observe(Kind::Media, asked, &reply, &reply.reply);
    }

    #[test]
    fn spend_unsettled_wait_replaces_none_even_without_a_limits_capability() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let mut file = LimitsFile::beside(&path);
        let asked = file.tick();
        answer(&mut file, asked, Limits::None);
        let earlier = file.tick();
        let asked = file.tick();
        let reply = LimitVerdict::legacy(Verdict::wait(250));
        file.observe(Kind::Media, asked, &reply, &reply.reply);
        answer(&mut file, earlier, Limits::None);
        assert_eq!(file.word(Kind::Media), Some(&Limits::Set));
        assert_eq!(
            LimitsFile::beside(&path).word(Kind::Media),
            Some(&Limits::Set)
        );
    }

    #[test]
    fn spend_outage_unwritten_changes_override_stale_words_only_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        for (old, next) in [(Limits::None, Limits::Set), (Limits::Set, Limits::None)] {
            let mut file = LimitsFile::beside(&path);
            let asked = file.tick();
            answer(&mut file, asked, old.clone());
            assert_eq!(LimitsFile::beside(&path).word(Kind::Media), Some(&old));

            file.fail_writes = true;
            let asked = file.tick();
            answer(&mut file, asked, old.clone());
            assert_eq!(LimitsFile::beside(&path).word(Kind::Media), Some(&old));
            assert!(!file.warned, "an unchanged word must not be written again");

            let asked = file.tick();
            answer(&mut file, asked, next.clone());
            assert_eq!(file.word(Kind::Media), Some(&next));
            assert_eq!(LimitsFile::beside(&path).word(Kind::Media), None);
            assert!(file.warned);
        }
    }

    #[test]
    fn spend_outage_an_in_flight_none_cannot_clear_set_but_a_new_question_can_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let mut file = LimitsFile::beside(&path);
        let early = file.tick();
        let later = file.tick();
        answer(&mut file, later, Limits::Set);
        answer(&mut file, early, Limits::None);
        assert_eq!(file.word(Kind::Media), Some(&Limits::Set));
        assert!(matches!(
            file.catalog(Some(CatalogStatus {
                has_provider: true,
                complete: Some(true),
                running: false,
                no_enabled_owner: false,
            })),
            OwnerCatalog::Definite(CatalogAnswer::LimitsKnown)
        ));
        drop(file);

        let mut file = LimitsFile::beside(&path);
        assert_eq!(
            file.catalog(None),
            OwnerCatalog::IncompleteOrUnreachable {
                last: Some(CatalogAnswer::LimitsKnown)
            }
        );
        let next = file.tick();
        answer(&mut file, next, Limits::None);
        assert_eq!(file.word(Kind::Media), Some(&Limits::None));
    }
}
