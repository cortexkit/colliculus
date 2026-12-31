use super::*;
use crate::{
    peers::PeerTransport,
    service::routing_transport::{management_request, CapabilityDirectory, ResolvedProvider},
};
use colliculus_core::budget::{Approval, CheckRefusal, KeyList, SpendCheck};
use cortexkit_role_budget::{
    decode_verdict_ask, Period, RefuseReason, ReleaseReply, Scope, SpendLimit, SpendLimitReached,
    VerdictAsk, BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use cortexkit_role_media::usage::{check_usage_record, UsageRecord};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
};
use tracing_subscriber::{layer::Context, prelude::*, Layer};

mod media;
mod outage;
mod unpriced;
mod unsettled;
pub(crate) use outage::none as limits_none;
pub(crate) use outage::{fill_outage_allowance, set as limits_set};

fn sample_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/spend-limit-v1.3")
}

pub(crate) fn sample(name: &str, value: serde_json::Value) {
    sample_bytes(
        name,
        &(serde_json::to_string_pretty(&value).unwrap() + "\n"),
    );
}

fn sample_bytes(name: &str, served: &str) {
    let path = sample_dir().join(name);
    if std::env::var_os("UPDATE_SPEND_LIMIT_SAMPLES").is_some() {
        std::fs::write(path, served).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            served,
            "{name} drifted"
        );
    }
}

pub(crate) fn contract_sample(name: &str) -> serde_json::Value {
    let (_, bytes) = cortexkit_role_media::vectors::FILES
        .iter()
        .find(|(file, _)| *file == name)
        .unwrap();
    serde_json::from_str(bytes).unwrap()
}

pub(crate) fn astro_sample(
    name: &str,
    requests: &[Vec<u8>],
    budget_id: &str,
    fixture: u32,
    usage: Option<UsageRecord>,
) {
    let fixture_id = format!("colliculus-00000000-0000-4000-8000-{fixture:012}");
    let lines: String = requests
        .iter()
        .map(|request| {
            // Keep the emitted management request bytes; substitute only the
            // minted occurrence shared by the first check and its extensions.
            String::from_utf8(request.clone())
                .unwrap()
                .replace(budget_id, &fixture_id)
                + "\n"
        })
        .collect();
    sample_bytes(&format!("astro/{name}.requests.jsonl"), &lines);
    if let Some(mut usage) = usage {
        assert_eq!(usage.budget_request_id.as_deref(), Some(budget_id));
        if usage.job_id.is_some() {
            usage.job_id = Some("example-job".into());
            usage.record_id = "example-job/1".into();
        } else if usage.stream_id.is_some() {
            usage.record_id = "example-stream-usage".into();
        }
        usage.budget_request_id = Some(fixture_id);
        check_usage_record(&usage).unwrap();
        let value = serde_json::to_value(usage).unwrap();
        let contract = contract_sample("budget-usage.json");
        let published: UsageRecord = serde_json::from_value(contract.clone()).unwrap();
        check_usage_record(&published).unwrap();
        assert_eq!(
            value["budget_request_id"].is_string(),
            contract["budget_request_id"].is_string()
        );
        sample(&format!("astro/{name}.usage.json"), value);
    }
}

pub(crate) fn error_frame(outcome: subc_client_rs::HandlerOutcome) -> serde_json::Value {
    let subc_client_rs::HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = outcome
    else {
        panic!("expected a request refusal");
    };
    serde_json::json!({"code":code,"message":message,"detail":detail})
}

#[test]
fn spend_limit_sample_inventory_and_checksums() {
    use sha2::{Digest, Sha256};
    if std::env::var_os("UPDATE_SPEND_LIMIT_SAMPLES").is_some() {
        return;
    }
    let names = [
        "README.md",
        "astro/README.md",
        "astro/call.requests.jsonl",
        "astro/call.usage.json",
        "astro/job.requests.jsonl",
        "astro/job.usage.json",
        "astro/stream.requests.jsonl",
        "astro/stream.usage.json",
        "astro/two-keys-no-room.requests.jsonl",
        "astro/two-keys-room.requests.jsonl",
        "astro/unsent-job.requests.jsonl",
        "call-ended-not-checked.json",
        "call-ended-unsettled.json",
        "call-ended.json",
        "call-key-not-checked.json",
        "call-key-refused.json",
        "call-key-unsettled.json",
        "dictation-ended-unsynced.json",
        "dictation-ended.json",
        "voice-message-card.json",
        "voice-message-key-limit.json",
        "voice-message-not-checked.json",
        "voice-message-refused-unsynced.json",
        "voice-message-refused.json",
        "voice-message-unsettled.json",
    ];
    let dir = sample_dir();
    let inventory = |directory: &std::path::Path| {
        std::fs::read_dir(directory)
            .unwrap()
            .map(|file| file.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>()
    };
    let mut files = inventory(&dir);
    files.retain(|name| name != "astro");
    files.extend(
        inventory(&dir.join("astro"))
            .into_iter()
            .map(|name| format!("astro/{name}")),
    );
    files.sort();
    let mut expected = names.to_vec();
    expected.push("SHA256SUMS");
    expected.sort();
    assert_eq!(files, expected);
    let checksum: String = names
        .iter()
        .map(|name| {
            format!(
                "{:x}  {name}\n",
                Sha256::digest(std::fs::read(dir.join(name)).unwrap())
            )
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        checksum
    );
}

pub(crate) fn limit() -> SpendLimit {
    SpendLimit::new(
        Scope::Overall,
        Period::Day,
        5_000_000_000,
        4_999_900_000,
        2_000_000_000_000,
    )
}

/// The limit a person set for one key. It names the key.
pub(crate) fn key_limit(credential_id: &str) -> SpendLimit {
    let limit = limit();
    SpendLimit::new(
        Scope::SignIn,
        limit.period,
        limit.limit_nanos,
        limit.spent_nanos,
        limit.resets_at_ms,
    )
    .with_id(credential_id)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OtherKeyDenial {
    Exhausted,
    Wider,
    Pending,
}

impl OtherKeyDenial {
    pub(crate) const CASES: [(bool, Self); 4] = [
        (false, Self::Exhausted),
        (true, Self::Exhausted),
        (true, Self::Wider),
        (true, Self::Pending),
    ];

    pub(crate) fn verdicts(self, first: &str) -> Vec<Verdict> {
        let first = key_limit(first);
        match self {
            Self::Exhausted => vec![
                Verdict::Refuse { limit: first },
                Verdict::Refuse {
                    limit: key_limit("second-reference"),
                },
            ],
            Self::Wider => vec![
                Verdict::Refuse { limit: first },
                Verdict::Refuse { limit: limit() },
            ],
            Self::Pending => vec![Verdict::Pending {
                limit: first,
                card_id: "fixture-card".into(),
            }],
        }
    }

    pub(crate) fn questions(self, offered: bool) -> (usize, usize) {
        match (self, offered) {
            (_, false) | (Self::Pending, true) => (1, 1),
            (Self::Exhausted, true) => (3, 2),
            (Self::Wider, true) => (2, 2),
        }
    }
}

/// The other computers' totals couldn't be read, so nobody knows whether the
/// limit is reached.
pub(crate) fn unsynced() -> SpendLimit {
    limit().with_reason(RefuseReason::TotalsUnsynced)
}

pub(crate) fn audio_pricing() -> colliculus_core::catalog::Pricing {
    use colliculus_core::catalog::{Pricing, Rate};
    Pricing {
        usd: [(
            "rate.input_audio.per_second".into(),
            Rate {
                units: 6,
                exponent: 3,
                per: 60,
            },
        )]
        .into(),
        ..Default::default()
    }
}

/// Takes the rates out of a stored catalog entry that still says it is priced,
/// so the model stays usable but what it costs isn't known.
pub(crate) fn forget_price(store: &colliculus_core::store::Store, provider: &str, model: &str) {
    use colliculus_core::catalog::{apply, record, CatalogAnswer};
    let stored = record(store, provider, model).unwrap().unwrap();
    let CatalogValue::Entry(mut entry) = stored.value else {
        panic!("expected a catalog entry");
    };
    entry.pricing = Default::default();
    let answer = CatalogAnswer {
        trust_id: stored.trust_id,
        resolved_at_ms: Some(stored.resolved_at_ms),
        value: CatalogValue::Entry(entry),
    };
    apply(store, provider, model, &answer).unwrap();
}

/// Checks that every question sent so far left the estimate out.
pub(crate) fn assert_unpriced(fake: &Fake, count: usize) {
    let asked = fake.asked();
    assert_eq!(asked.len(), count);
    for question in asked {
        assert!(question.get("est_cost_nanos").is_none(), "{question}");
    }
}

pub(crate) enum Answer {
    Verdict(Verdict),
    /// Exact reply bytes, for owner answers this build's types don't produce.
    Raw(serde_json::Value),
    Absent,
    Slow,
}

impl From<Verdict> for Answer {
    fn from(verdict: Verdict) -> Self {
        Self::Verdict(verdict)
    }
}

/// A check of work that costs 10 nanos.
fn priced(id: &str) -> SpendCheck {
    Attribution::default().request(id.into(), Some(10), None)
}

/// A Spending Tracker behind the production client and transport. It answers
/// with the scripted verdicts in order, lists the capabilities it is given, and
/// like the real one refuses a repeat of a pending question whose estimate was
/// added, removed or changed.
#[derive(Default)]
pub(crate) struct Fake {
    responses: Mutex<VecDeque<Answer>>,
    pub requests: Mutex<Vec<VerdictRequest>>,
    pub unpriced: Mutex<Vec<UnpricedVerdictRequest>>,
    pub releases: Mutex<Vec<String>>,
    release_unavailable: AtomicBool,
    pub wire: Mutex<Vec<Vec<u8>>>,
    /// Listed beside `budget/v1`.
    pub capabilities: Mutex<Vec<&'static str>>,
    /// The estimate each open card was asked with, by request id.
    cards: Mutex<BTreeMap<String, Option<u64>>>,
    several_keys: AtomicBool,
    not_installed: AtomicBool,
    replacement: Mutex<Option<String>>,
    stays_away: AtomicBool,
    requested: tokio::sync::Notify,
}

struct Listing(Arc<Fake>);

#[async_trait]
impl CapabilityDirectory for Listing {
    async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
        if self.0.not_installed.load(Ordering::Relaxed) {
            return Ok(vec![]);
        }
        let listed =
            capability == CONTRACT || self.0.capabilities.lock().unwrap().contains(&capability);
        Ok(listed.then(|| self.0.owner()).into_iter().collect())
    }

    async fn provider(&self, _: &str) -> Result<ResolvedProvider, PeerError> {
        if self.0.not_installed.load(Ordering::Relaxed) {
            return Err(PeerError::Unavailable);
        }
        Ok(ResolvedProvider {
            id: self.0.owner(),
            limits_known: self
                .0
                .capabilities
                .lock()
                .unwrap()
                .contains(&LIMITS_KNOWN_CAPABILITY),
        })
    }
}

impl Fake {
    pub fn new(answers: impl IntoIterator<Item = impl Into<Answer>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(answers.into_iter().map(Into::into).collect()),
            ..Self::default()
        })
    }

    /// Lists what the owner needs for requests without an estimate.
    pub fn taking_unpriced(self: Arc<Self>) -> Arc<Self> {
        *self.capabilities.lock().unwrap() = vec![
            BUDGET_UNPRICED_CAPABILITY,
            BUDGET_UNPRICED_EXTEND_CAPABILITY,
        ];
        self
    }

    /// The provider account has more keys than the one that routing chooses.
    pub fn with_several_keys(self: Arc<Self>) -> Arc<Self> {
        self.several_keys.store(true, Ordering::Relaxed);
        self
    }

    pub fn with_limits(self: Arc<Self>) -> Arc<Self> {
        self.capabilities
            .lock()
            .unwrap()
            .push(LIMITS_KNOWN_CAPABILITY);
        self
    }

    pub fn with_unused_release(self: Arc<Self>) -> Arc<Self> {
        self.capabilities
            .lock()
            .unwrap()
            .push(BUDGET_RELEASE_UNUSED_CAPABILITY);
        self
    }

    pub fn release_params(&self) -> Vec<Value> {
        self.wire
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
            .filter(|request| request["method"] == RELEASE)
            .map(|mut request| request["params"].take())
            .collect()
    }

    pub fn stays_away(self: Arc<Self>) -> Arc<Self> {
        self.stays_away.store(true, Ordering::Relaxed);
        self
    }

    pub fn not_installed(self: Arc<Self>) -> Arc<Self> {
        self.not_installed.store(true, Ordering::Relaxed);
        self
    }

    pub fn reply(&self, answer: impl Into<Answer>) {
        self.responses.lock().unwrap().push_back(answer.into());
    }

    fn owner(&self) -> String {
        self.replacement
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| SPENDING_TRACKER.into())
    }

    pub fn replace_owner(&self) {
        *self.replacement.lock().unwrap() = Some("replacement-tracker".into());
    }

    pub fn client(self: &Arc<Self>) -> Budget {
        over(CapabilityTransport::over_peer(
            CONTRACT,
            Arc::new(Listing(self.clone())),
            self.clone(),
            // Longer than a verdict's bound, so that the client's bound decides.
            MEDIA_BOUND,
        ))
        .with_keys(self.clone())
    }

    /// Verdict params in the order they were sent, with and without estimates.
    pub fn asked(&self) -> Vec<serde_json::Value> {
        self.wire
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).unwrap())
            .filter(|request| request["method"] == VERDICT)
            .map(|mut request| request["params"].take())
            .collect()
    }

    pub async fn wait_for_calls(&self, count: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let changed = self.requested.notified();
                if self.asked().len() >= count {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("budget check never ran");
    }
}

/// The key that the conformance kit's routing chooses.
impl KeyList for Fake {
    fn only_key(&self, _: &str, _: &str) -> Option<String> {
        (!self.several_keys.load(Ordering::Relaxed)).then(|| "fixture-credential".into())
    }
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_live_key_check_never_replaces_the_hold() {
    let fake = Fake::new([
        Verdict::allow_with_hold("old-hold", 60_000),
        Verdict::allow_with_hold("new-hold", 60_000),
    ]);
    let budget = fake.client();
    let mut live = colliculus_core::budget::LiveHold::start(&budget, priced("paying-key"), None)
        .await
        .unwrap();
    fake.replace_owner();
    budget.catalog_changed().await;
    assert!(matches!(
        live.check_key("fixture-credential").await,
        Err(CheckRefusal::OtherOwner)
    ));
    live.release().await;
    assert_eq!(fake.asked().len(), 1);
    assert!(fake.releases.lock().unwrap().is_empty());
}

#[async_trait]
impl PeerTransport for Fake {
    async fn call(&self, method: &str, params: serde_json::Value) -> Result<Vec<u8>, PeerError> {
        self.wire
            .lock()
            .unwrap()
            .push(management_request(method, params.clone()).unwrap());
        match method {
            VERDICT => {
                let (id, estimate) = match decode_verdict_ask(&params).unwrap() {
                    VerdictAsk::Priced(request) => {
                        let asked = (request.request_id.clone(), Some(request.est_cost_nanos));
                        self.requests.lock().unwrap().push(request);
                        asked
                    }
                    VerdictAsk::Unpriced(request) => {
                        let asked = (request.request_id.clone(), None);
                        self.unpriced.lock().unwrap().push(request);
                        asked
                    }
                    _ => panic!("unexpected kind of verdict request"),
                };
                self.requested.notify_one();
                let first = self.cards.lock().unwrap().get(&id).copied();
                if first.is_some_and(|first| first != estimate) {
                    return Err(PeerError::Refused(serde_json::json!({
                        "code": "malformed",
                        "message": "Malformed budget request",
                        "detail": {"field": "est_cost_nanos"},
                    })));
                }
                let next = self
                    .responses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .or_else(|| {
                        self.stays_away
                            .load(Ordering::Relaxed)
                            .then_some(Answer::Absent)
                    })
                    .expect("unexpected verdict call");
                match next {
                    // The real owner wraps every answer under `result`.
                    Answer::Verdict(verdict) => {
                        if matches!(verdict, Verdict::Pending { .. }) {
                            self.cards.lock().unwrap().insert(id, estimate);
                        } else {
                            self.cards.lock().unwrap().remove(&id);
                        }
                        Ok(serde_json::to_vec(&serde_json::json!({"result": verdict})).unwrap())
                    }
                    Answer::Raw(value) => Ok(serde_json::to_vec(&value).unwrap()),
                    Answer::Absent => Err(PeerError::Unavailable),
                    Answer::Slow => std::future::pending().await,
                }
            }
            RELEASE => {
                let request: ReleaseRequest = serde_json::from_value(params).unwrap();
                assert!(
                    !request.nothing_sent
                        || self
                            .capabilities
                            .lock()
                            .unwrap()
                            .contains(&BUDGET_RELEASE_UNUSED_CAPABILITY)
                );
                self.releases.lock().unwrap().push(request.hold_id);
                if self.release_unavailable.swap(false, Ordering::Relaxed) {
                    return Err(PeerError::Unavailable);
                }
                Ok(
                    serde_json::to_vec(&serde_json::json!({"result": ReleaseReply::new(true)}))
                        .unwrap(),
                )
            }
            _ => panic!("unexpected budget method {method}"),
        }
    }
}

#[derive(Clone, Default)]
struct WarnCount(Arc<std::sync::atomic::AtomicUsize>, Arc<Mutex<Vec<String>>>);

struct Reason<'a>(&'a Mutex<Vec<String>>);

impl tracing::field::Visit for Reason<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "reason" {
            self.0.lock().unwrap().push(value.to_owned());
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}

impl<S: tracing::Subscriber> Layer<S> for WarnCount {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN
            && event.metadata().target() == "colliculus_core::budget"
        {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            event.record(&mut Reason(&self.1));
        }
    }
}

/// Records the order of warm-ups and verdict calls.
struct Ordered {
    log: Mutex<Vec<&'static str>>,
    answers: Mutex<VecDeque<Result<Verdict, Unanswered>>>,
}

#[async_trait]
impl colliculus_core::budget::Owner for Ordered {
    async fn warm(&self) {
        self.log.lock().unwrap().push("warm");
    }

    async fn verdict(
        &self,
        _: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        self.log.lock().unwrap().push("verdict");
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .map(LimitVerdict::legacy)
    }

    async fn release(
        &self,
        _: &Hold,
        _: colliculus_core::budget::ReleaseUse,
    ) -> Result<ReleaseReply, Unanswered> {
        Ok(ReleaseReply::new(true))
    }
}

fn reached(error: CheckRefusal) -> Box<SpendLimitReached> {
    match error {
        CheckRefusal::Limit(limit) | CheckRefusal::Pending { limit, .. } => limit,
        _ => panic!("expected a spend limit"),
    }
}

#[tokio::test]
async fn stack_checks_refuse_media_only_verdicts_without_a_fake_limit() {
    use cortexkit_role_budget::{Covers, MediaRule, MediaScope};
    let rule = MediaRule::new_ask(MediaScope::Overall, Covers::Media);
    let fake = Fake::new([
        Verdict::Ask {
            rule: rule.clone(),
            card_id: "example-ask".into(),
        },
        Verdict::Declined {
            rule,
            card_id: "example-declined".into(),
        },
    ]);
    let client = fake.client();
    for id in ["stack-ask", "stack-declined"] {
        let error = client.check(priced(id)).await.unwrap_err();
        assert!(matches!(error, CheckRefusal::UnexpectedMediaVerdict));
        let refusal = colliculus_core::budget::refusal(&error, 0);
        assert_eq!(refusal.code, "budget_unexpected_media_verdict");
        assert!(refusal.detail.members.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn the_route_is_opened_before_the_first_verdict_and_again_after_an_outage() {
    let owner = Arc::new(Ordered {
        log: Mutex::default(),
        answers: Mutex::new(
            [
                Ok(Verdict::allow()),
                Ok(Verdict::allow()),
                Err(Unanswered::Unavailable),
                Ok(Verdict::allow()),
                Err(Unanswered::Refused {
                    code: "malformed".into(),
                    causes: None,
                }),
                Ok(Verdict::allow()),
            ]
            .into(),
        ),
    });
    let client = Budget::new(owner.clone());
    for _ in 0..6 {
        client.check(priced("test-request")).await.unwrap();
    }
    // A refusal is the owner's answer, not a lost route, so it opens nothing.
    assert_eq!(
        *owner.log.lock().unwrap(),
        ["warm", "verdict", "verdict", "verdict", "warm", "verdict", "verdict", "verdict"]
    );
}

#[tokio::test(start_paused = true)]
async fn the_spending_trackers_own_replies_read_as_verdicts() {
    // Bytes as Astrocyte serves them; a reader that skipped the `result`
    // envelope would treat every one as no answer and let spend through.
    let reply = |name: &str| -> serde_json::Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test-vectors/astrocyte-budget-owner-v1")
            .join(format!("{name}.reply.json"));
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    };
    let fake = Fake::new([
        Answer::Raw(reply("allow-no-hold")),
        Answer::Raw(reply("extend")),
        Answer::Raw(reply("zero-estimate")),
        Answer::Raw(reply("refuse")),
        Answer::Raw(reply("pending")),
    ]);
    let client = fake.client();
    let check = || client.check(priced("test-request"));
    assert_eq!(check().await.unwrap(), Approval::Allowed(None));
    assert_eq!(
        check().await.unwrap(),
        Approval::Allowed(Some(Hold::legacy("example-hold")))
    );
    assert!(matches!(check().await.unwrap(), Approval::Allowed(_)));
    assert_eq!(reached(check().await.unwrap_err()).card_id, None);
    assert_eq!(
        reached(check().await.unwrap_err()).card_id.as_deref(),
        Some("example-card")
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_naming_an_unknown_scope_still_refuses() {
    // A decode failure would count as no answer and let the spend through.
    let fake = Fake::new([Answer::Raw(serde_json::json!({"result": {
        "decision": "refuse",
        "limit": {"scope": "team", "id": "example-team", "period": "fortnight",
            "limit_nanos": 1000, "spent_nanos": 1000, "resets_at_ms": 2_000_000_000_000_u64},
    }}))]);
    let refusal = reached(
        fake.client()
            .check(priced("test-request"))
            .await
            .unwrap_err(),
    );
    assert_eq!(
        serde_json::to_value(&refusal.limit).unwrap()["scope"],
        "team",
        "the unknown scope is kept for the caller's refusal detail"
    );
    assert_eq!(refusal.card_id, None);
}

#[tokio::test(start_paused = true)]
async fn unavailable_owner_fails_open_with_one_warning_until_recovery() {
    if !crate::logging::tests::in_fresh_process(
        "budget::tests::unavailable_owner_fails_open_with_one_warning_until_recovery",
    ) {
        return;
    }
    let fake = Fake::new([
        Answer::Absent,
        Answer::Slow,
        Answer::Absent,
        Verdict::allow().into(),
        Answer::Slow,
        Answer::Absent,
    ]);
    let client = fake.client();
    let warnings = WarnCount::default();
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let request = || priced("test-request");
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Unavailable
    );
    let before = tokio::time::Instant::now();
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(before.elapsed(), std::time::Duration::from_millis(300));
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(warnings.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Allowed(None)
    );
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(
        client.check(request()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(warnings.0.load(Ordering::Relaxed), 2);
    // Each outage names why the owner gave no verdict.
    assert_eq!(*warnings.1.lock().unwrap(), ["unavailable", "timed_out"]);
}

#[tokio::test(start_paused = true)]
async fn live_checks_match_under_the_base_id_and_keep_known_holds_during_outages() {
    use colliculus_core::budget::LiveHold;
    let fake = Fake::new([
        Verdict::allow().into(),
        Verdict::allow().into(),
        Verdict::allow_with_hold("fixture-hold", 500_000).into(),
        Answer::Slow,
        Verdict::Refuse { limit: limit() }.into(),
        Answer::Absent,
    ]);
    let client = fake.client();
    let mut hold = LiveHold::start(&client, priced("base"), None)
        .await
        .unwrap();
    hold.check_key("fixture-credential-id").await.unwrap();
    hold.admitted(0);
    assert!(!hold.due(29_999));
    assert!(hold.due(30_000));
    hold.extend(30_000).await.unwrap();
    hold.extend(90_000).await.unwrap();
    hold.extend(150_000).await.unwrap();
    assert_eq!(
        reached(hold.extend(180_000).await.unwrap_err()).limit,
        limit()
    );
    hold.release().await;
    let requests = fake.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.request_id.as_str())
            .collect::<Vec<_>>(),
        [
            "base",
            "base",
            "base",
            "base:minute-2",
            "base:minute-3",
            "base:minute-3"
        ]
    );
    assert!(requests[1..]
        .iter()
        .all(|r| r.credential_id.as_deref() == Some("fixture-credential-id")));
    assert!(requests[..3].iter().all(|r| r.hold_id.is_none()));
    assert!(requests[3..]
        .iter()
        .all(|r| r.hold_id.as_deref() == Some("fixture-hold")));
    assert_eq!(*fake.releases.lock().unwrap(), ["fixture-hold"]);
}

#[tokio::test]
async fn the_first_question_is_repeated_only_for_a_key_that_it_did_not_name() {
    use colliculus_core::budget::LiveHold;
    let fake = Fake::new([
        // No other limit applies, so only the repeat brings a hold.
        Verdict::allow(),
        Verdict::allow_with_hold("key-hold", 500_000),
        Verdict::Refuse {
            limit: key_limit("other-key"),
        },
    ])
    .with_unused_release();
    let client = fake.client();
    let first = priced("base").with_key(Some("named-key".into()));
    let mut hold = LiveHold::start(&client, first, None).await.unwrap();
    hold.check_key("named-key").await.unwrap();
    assert_eq!(fake.asked().len(), 1);
    hold.check_key("chosen-key").await.unwrap();
    hold.check_key("chosen-key").await.unwrap();
    let refused = reached(hold.check_key("other-key").await.unwrap_err());
    assert_eq!(refused.limit, key_limit("other-key"));

    let asked = fake.asked();
    let mut expected = asked[0].clone();
    for (question, key) in asked.iter().zip(["named-key", "chosen-key", "other-key"]) {
        expected["credential_id"] = key.into();
        assert_eq!(*question, expected);
    }
    assert_eq!(asked.len(), 3);
    // A refusal leaves the hold open until it is released here.
    assert!(fake.releases.lock().unwrap().is_empty());
    hold.release().await;
    assert_eq!(*fake.releases.lock().unwrap(), ["key-hold"]);
    assert_eq!(
        fake.release_params(),
        [json!({"hold_id":"key-hold","nothing_sent":true})]
    );
}

#[tokio::test]
async fn unused_release_rechecks_owner_support_before_repeating_the_request() {
    let fake = Arc::new(Fake::default()).with_unused_release();
    let budget = fake.client();
    let hold = Hold::legacy("fixture-hold");
    fake.release_unavailable.store(true, Ordering::Relaxed);
    assert!(matches!(
        budget.release(&hold, ReleaseUse::NothingSent).await,
        Err(Unanswered::Unavailable)
    ));

    // The restarted owner can use the same module id without the capability.
    // A repeat must not remember the previous installation's capability.
    fake.capabilities.lock().unwrap().clear();
    assert!(
        budget
            .release(&hold, ReleaseUse::NothingSent)
            .await
            .unwrap()
            .released
    );
    assert_eq!(
        *fake.wire.lock().unwrap(),
        [
            management_request(
                RELEASE,
                json!({"hold_id":"fixture-hold","nothing_sent":true})
            )
            .unwrap(),
            management_request(RELEASE, json!({"hold_id":"fixture-hold"})).unwrap(),
        ]
    );
}

#[test]
fn a_limit_is_called_reached_only_if_it_was_and_the_reason_is_always_told() {
    use colliculus_core::budget::{failure, refusal, unstarted_failure};
    let unknown = limit().with_reason(RefuseReason::Other("tracker_paused".into()));
    const RESETS: u64 = 2_000_000_000_000;
    const WAIT: &str = "Spending on your other computers can't be checked right now, so this";
    let key = "The spending limit for the provider key that would pay for this was reached.";
    let refused = "Spending Tracker refused this.";
    for (limit, reason, not_started, stopped, retry_after_ms) in [
        (
            limit(),
            "limit_reached",
            "The spending limit was reached.".to_owned(),
            "The spending limit was reached.".to_owned(),
            RESETS - 5,
        ),
        (
            key_limit("example-key"),
            "limit_reached",
            key.to_owned(),
            key.to_owned(),
            RESETS - 5,
        ),
        (
            unsynced(),
            "totals_unsynced",
            format!("{WAIT} wasn't started."),
            format!("{WAIT} was stopped."),
            60_000,
        ),
        (
            unknown,
            "tracker_paused",
            refused.to_owned(),
            refused.to_owned(),
            RESETS - 5,
        ),
    ] {
        let error = CheckRefusal::Limit(Box::new(SpendLimitReached::new(limit.clone())));
        let answer = refusal(&error, 5);
        assert_eq!(answer.code, "spend_limit_reached");
        assert_eq!(answer.message, not_started);
        assert_eq!(answer.detail.retry_after_ms, Some(retry_after_ms));
        assert_eq!(answer.detail.members["limit"], serde_json::json!(limit));
        for (ending, message) in [
            (failure(&error, 5), stopped),
            (unstarted_failure(&error, 5), not_started),
        ] {
            assert_eq!(ending.code, "spend_limit_reached");
            assert_eq!(ending.message, message);
            assert_eq!(ending.retry_after_ms, Some(retry_after_ms));
            assert_eq!(ending.detail.unwrap()["reason"], reason);
        }
    }
}

#[test]
fn estimates_use_catalog_units_without_rounding_down_fractional_nanos() {
    use colliculus_core::catalog::{Pricing, Rate};
    use colliculus_engines::rows::compiled_rows;
    use serde_json::json;

    let rows = compiled_rows().unwrap();
    let price = |units, exponent, per| Rate {
        units,
        exponent,
        per,
    };
    let entry = CatalogEntry {
        decommissioned: false,
        wire_api: None,
        price_states: Default::default(),
        pricing: Pricing {
            usd: [
                ("rate.input_audio.per_second".into(), price(60, 6, 60)),
                ("rate.input.per_character".into(), price(3, 5, 1)),
                ("rate.output_image".into(), price(4, 0, 1_000_000)),
                ("rate.output_video".into(), price(5, 0, 1_000_000)),
            ]
            .into(),
            video_tokens_per_second: [("720p".into(), 280)].into(),
        },
    };
    let estimate = |model, kind, input, ms| {
        let engine = &rows
            .iter()
            .find(|row| row.engine.model == model && row.engine.kind.as_str() == kind)
            .unwrap()
            .engine;
        let request: SubmitRequest = serde_json::from_value(
            json!({"client_job_id":"fixture","kind":kind,"model":model,"input":input}),
        )
        .unwrap_or_else(|error| panic!("{model} estimate fixture: {error}"));
        estimate_job(&entry, engine, &request, ms).unwrap()
    };
    assert_eq!(
        estimate(
            "gpt-transcribe",
            "transcribe",
            json!({"audio":{"mime":"audio/wav","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}}),
            Some(1234)
        ),
        1234
    );
    assert_eq!(
        estimate(
            "eleven_flash_v2_5",
            "synthesize",
            json!({"text":"éx","voice":"fixture","format":"audio/mpeg"}),
            None
        ),
        60_000
    );
    assert_eq!(
        estimate(
            "gpt-image-2.6-flare",
            "image",
            json!({"prompt":"a fox","size":"1536x1024"}),
            None
        ),
        9_984_000
    );
    assert_eq!(
        estimate(
            "gemini-nano-banana-3",
            "image",
            json!({"prompt":"a fox","size":"1:1","quality":"4K"}),
            None
        ),
        17_920_000
    );
    assert_eq!(
        estimate(
            "gemini-nano-banana-3",
            "image",
            json!({"prompt":"a fox","aspect_ratio":"1:1","resolution":"4K"}),
            None
        ),
        17_920_000
    );
    assert_eq!(
        estimate(
            "gemini-omni-1.2-flash",
            "video",
            json!({"prompt":"a fox","duration_s":4}),
            None
        ),
        5_600_000
    );
    assert_eq!(dictation_minute(&entry), Some(60_000));
    assert_eq!(price(3, 10, 2).estimate(1, 1), 1);
}
