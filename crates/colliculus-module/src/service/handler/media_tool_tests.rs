use super::*;
use crate::{
    catalog::{CatalogClient, CatalogService},
    config::Config,
    peers::{PeerError, PeerTransport},
};
use colliculus_core::{
    budget::{Approval, Budget, Owner, Unanswered},
    catalog::{self, CatalogAnswer, CatalogEntry as PriceEntry, CatalogValue, Pricing, Rate},
    jobs::EngineBinding,
    store::Store,
};
use cortexkit_role_budget::{
    Covers, MediaRule, MediaScope, Period, ReleaseRequest, Scope, SpendLimit, Verdict,
    VerdictRequest,
};
use cortexkit_role_media::describe::{Engine, Kind, LatencyClass};
use cortexkit_role_routing::media_choices::{MediaBilling, MediaChoicesAnswer, MediaEngineChoice};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, AtomicU8, Ordering},
        RwLock,
    },
    time::Duration,
};
use subc_client_rs::CatalogEntry;
use subc_protocol::{
    manifest::CapabilityDeclarations,
    scope::{ScopeAttributes, ScopeSelector},
};
use tokio::sync::Notify;

const PROVIDER: &str = "fixture-provider";
const MODEL: &str = "fixture-model";
const PROMPT: &str = "A painted fox";

#[derive(Default)]
struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

enum Reply {
    Wire(Value),
    Absent,
    Withheld,
    Blocked(Verdict),
}

impl From<Verdict> for Reply {
    fn from(verdict: Verdict) -> Self {
        Self::Wire(json!({"result":verdict}))
    }
}

struct Fake {
    store: Arc<Mutex<Store>>,
    local: bool,
    replies: Mutex<VecDeque<Reply>>,
    events: Mutex<Vec<String>>,
    requests: Mutex<Vec<VerdictRequest>>,
    progress: Mutex<Vec<Value>>,
    open_failure: AtomicU8,
    without_card_tag: AtomicBool,
    block_open: AtomicBool,
    entered: Notify,
    resume: Notify,
}

impl Fake {
    fn event(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    async fn verdict(&self, request: VerdictRequest, media: bool) -> Result<Verdict, Unanswered> {
        self.event(if media {
            "media.verdict"
        } else {
            "stack.verdict"
        });
        if media {
            request.validate().unwrap();
            let task =
                record(&self.store, &request.request_id).expect("verdict before task insert");
            assert!(matches!(
                task["status"].as_str(),
                Some("checking" | "waiting_approval")
            ));
            assert_eq!(request.agent_id.as_deref(), Some("fixture-alfonso"));
            assert_eq!(request.project_id.as_deref(), Some("fixture-project"));
            assert_eq!(request.hold_id, None);
            assert_eq!(request.max_cost_nanos, Some(250));
            assert_eq!(request.est_cost_nanos, 250);
            let media = request.media.as_ref().unwrap();
            assert_eq!(media.provider, PROVIDER);
            assert_eq!(media.model, MODEL);
            assert_eq!(media.output, "2 images, 512x512");
            assert_eq!(task["input"]["prompt"], PROMPT);
            assert_eq!(task["input"]["size"], "512x512");
        }
        self.requests.lock().unwrap().push(request);
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected verdict call");
        match reply {
            Reply::Wire(value) => {
                cortexkit_role_budget::decode_verdict_reply(&serde_json::to_vec(&value).unwrap())
                    .map_err(|error| match error {
                        cortexkit_role_budget::ReplyDecodeError::Refused { code, .. } => {
                            Unanswered::Refused(code)
                        }
                        _ => Unanswered::Unreadable,
                    })
            }
            Reply::Absent => Err(Unanswered::Unavailable),
            Reply::Withheld => std::future::pending().await,
            Reply::Blocked(verdict) => {
                self.entered.notify_one();
                self.resume.notified().await;
                Ok(verdict)
            }
        }
    }
}

#[async_trait]
impl Owner for Fake {
    async fn verdict(&self, request: VerdictRequest) -> Result<Verdict, Unanswered> {
        self.verdict(request, false).await
    }
    async fn media_verdict(&self, request: VerdictRequest) -> Result<Verdict, Unanswered> {
        self.verdict(request, true).await
    }
    async fn release(&self, request: ReleaseRequest) {
        self.event(format!("release:{}", request.hold_id));
    }
}

fn catalog_module(name: &str, capabilities: Vec<&str>) -> CatalogEntry {
    let mut entry =
        CatalogEntry::new(name, vec![], vec![]).with_capabilities(Some(CapabilityDeclarations {
            provides: capabilities.into_iter().map(str::to_owned).collect(),
            requires: vec![],
            must_never_reach: vec![],
        }));
    entry.nonce_verified = true;
    entry
}

#[async_trait]
impl image_tool::Peers for Arc<Fake> {
    async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError> {
        self.event("catalog");
        let mut capabilities = vec!["artifact-module-maker/v1", "awaited-work/v1"];
        if !self.without_card_tag.load(Ordering::SeqCst) {
            capabilities.push("awaited-work-card/v1");
        }
        Ok(vec![
            catalog_module("prefrontal", capabilities),
            catalog_module("striatum", vec!["scope-on-behalf-of/v1", "media_choices"]),
        ])
    }

    async fn open(
        &self,
        module: &str,
        scope: ScopeSelector,
        _: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError> {
        assert_eq!(scope.owner, stamp("fixture-alfonso", false).owner);
        assert_eq!(scope.scope_ref, "fixture-scope");
        assert_eq!(scope.scope_epoch, Some(7));
        self.event(format!("bind:{module}"));
        Ok(self.clone())
    }
}

#[async_trait]
impl PeerTransport for Fake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.event(method);
        let reply = match method {
            "route.media_choices" => {
                assert_eq!(
                    params,
                    json!({"consumer":"colliculus.agent.image","kind":"image"})
                );
                let mut answer =
                    MediaChoicesAnswer::new("fixture", "colliculus.agent.image", "image");
                answer.engines.push(MediaEngineChoice::new(
                    PROVIDER,
                    MODEL,
                    self.local,
                    MediaBilling::PerUse,
                ));
                json!(answer)
            }
            "awaited_work.sync" => json!({"lost":[], "unknown":[]}),
            "awaited_work.open" => {
                let id = params["key"].as_str().unwrap();
                let row = record(&self.store, id).expect("open before task insert");
                assert_eq!(row["status"], "checking");
                assert_eq!(row["open_attempted"], true);
                if self.open_failure.load(Ordering::SeqCst) != 0 {
                    if row["card_id"] == "handoff-card" {
                        assert!(row["hold_id"].is_null());
                    } else {
                        assert_eq!(row["hold_id"], "handoff-hold");
                    }
                }
                assert_eq!(
                    row["card_id"],
                    if self.without_card_tag.load(Ordering::SeqCst) {
                        row["card_id"].clone()
                    } else {
                        params["card_id"].clone()
                    }
                );
                if self.without_card_tag.load(Ordering::SeqCst) {
                    assert!(params.get("card_id").is_none());
                }
                if self.block_open.load(Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.resume.notified().await;
                }
                match self.open_failure.load(Ordering::SeqCst) {
                    1 => return Err(PeerError::Refused(json!({"code":"too_many_open"}))),
                    2 => return std::future::pending().await,
                    _ => {}
                }
                json!({"item":{"key":id,"label":params["label"],"state":"open","opened_at_ms":0}})
            }
            "awaited_work.cancel" => {
                let id = params["key"].as_str().unwrap();
                let row = record(&self.store, id).expect("cancel did not name the task");
                assert!(matches!(
                    row["status"].as_str(),
                    Some("aborted" | "cancelled")
                ));
                json!({"item":{"key":id,"label":"fixture","state":"cancelled","opened_at_ms":0}})
            }
            "awaited_work.progress" => {
                self.progress.lock().unwrap().push(params.clone());
                json!({"item":{"key":params["key"],"label":"fixture","state":"open","opened_at_ms":0}})
            }
            _ => panic!("unexpected peer operation {method}"),
        };
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

fn record(store: &Mutex<Store>, id: &str) -> Option<Value> {
    let store = store.lock().unwrap();
    let mut stmt = store
        .connection()
        .prepare("SELECT record FROM media_tasks WHERE id = ?1")
        .unwrap();
    let mut rows = stmt.query([id]).unwrap();
    rows.next()
        .unwrap()
        .map(|row| serde_json::from_str(&row.get::<_, String>(0).unwrap()).unwrap())
}

fn stamp(agent: &str, worker: bool) -> ScopeStamp {
    let mut attributes = ScopeAttributes::new();
    if worker {
        attributes.on_behalf_of_agent = Some(agent.into());
        attributes.run_id = Some("fixture-run".into());
    } else {
        attributes.agent_id = Some(agent.into());
    }
    let mut stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        "fixture-scope",
        7,
        if worker {
            ScopeKind::Ephemeral
        } else {
            ScopeKind::Head
        },
    )
    .with_attributes(attributes);
    stamp.project_id = Some("fixture-project".into());
    stamp
}

struct Fixture {
    fake: Arc<Fake>,
    clock: Arc<TestClock>,
    budget: Budget,
    handler: Handler,
}

impl Fixture {
    fn new(local: bool, enabled: bool, priced: bool, replies: Vec<Reply>) -> Self {
        let store = Arc::new(Mutex::new(Store::in_memory().unwrap()));
        store
            .lock()
            .unwrap()
            .migrate(catalog::migrations())
            .unwrap();
        if priced {
            let answer = CatalogAnswer {
                resolved_at_ms: None,
                value: CatalogValue::Entry(PriceEntry {
                    decommissioned: false,
                    wire_api: None,
                    price_states: Default::default(),
                    pricing: Pricing {
                        usd: [(
                            "rate.output_image.per_image".into(),
                            Rate {
                                units: 125,
                                exponent: 9,
                                per: 1,
                            },
                        )]
                        .into(),
                        ..Pricing::default()
                    },
                }),
            };
            catalog::apply(&store.lock().unwrap(), PROVIDER, MODEL, &answer).unwrap();
        }
        let fake = Arc::new(Fake {
            store,
            local,
            replies: Mutex::new(replies.into()),
            events: Default::default(),
            requests: Default::default(),
            progress: Default::default(),
            open_failure: AtomicU8::new(0),
            without_card_tag: AtomicBool::new(false),
            block_open: AtomicBool::new(false),
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let clock = Arc::new(TestClock::default());
        let budget = if enabled {
            Budget::new(fake.clone())
        } else {
            Budget::default()
        };
        let mut fixture = Self {
            fake,
            clock,
            budget,
            handler: super::super::tests::fake_handler(),
        };
        fixture.handler = fixture.handler_for(Config::default());
        fixture
    }

    fn handler_for(&self, config: Config) -> Handler {
        let store = self.fake.store.clone();
        let catalog = Arc::new(CatalogService::new(
            store.clone(),
            Arc::new(CatalogClient::new(self.fake.clone())),
        ));
        let bindings = Arc::new(RwLock::new(vec![EngineBinding::from(
            Engine::new(
                Kind::Image,
                PROVIDER.into(),
                MODEL.into(),
                self.fake.local,
                vec!["image/png".into()],
                LatencyClass::Interactive,
            )
            .with_sizes(vec!["512x512".into()]),
        )]));
        let tools = MediaTools::new(
            media_tools::admission::Inputs {
                config,
                clock: self.clock.clone(),
                store,
                budget: self.budget.clone(),
                bindings,
                catalog,
            },
            Arc::new(self.fake.clone()),
        )
        .unwrap();
        super::super::tests::fake_handler().with_media_tools(Arc::new(tools))
    }

    async fn call(
        &self,
        scope: Option<ScopeStamp>,
        name: &str,
        arguments: Value,
    ) -> (Option<String>, Value) {
        let caller = Caller {
            principal: "direct".into(),
            scope,
            tool_route: true,
            desktop_app: false,
        };
        let body =
            serde_json::to_vec(&json!({"name":name,"arguments":arguments, "agent_id":"untrusted"}))
                .unwrap();
        match tool_request(
            &self.handler,
            &caller,
            &body,
            true,
            image_tool::Cancel::new(std::future::pending()),
        )
        .await
        {
            HandlerOutcome::Response(body) => (None, serde_json::from_slice(&body).unwrap()),
            HandlerOutcome::ErrorWithDetail { code, detail, .. } => (Some(code), detail),
            other => panic!("unexpected handler outcome {other:?}"),
        }
    }

    async fn head(&self, name: &str, args: Value) -> (Option<String>, Value) {
        self.call(Some(stamp("fixture-alfonso", false)), name, args)
            .await
    }

    async fn image(&self) -> (Option<String>, Value) {
        self.head("generate_image", image_args()).await
    }

    async fn tick(&self, now: u64) {
        self.clock.0.store(now, Ordering::SeqCst);
        self.handler.fire_media_timer(now).await.unwrap();
    }

    fn events(&self) -> Vec<String> {
        self.fake.events.lock().unwrap().clone()
    }

    fn rows(&self) -> i64 {
        self.fake
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM media_tasks", [], |row| row.get(0))
            .unwrap()
    }
}

fn image_args() -> Value {
    json!({"provider":PROVIDER,"model":MODEL,"prompt":PROMPT,"aspect_ratio":"1:1","count":2})
}

fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 500, 300, 8_000)
}

fn ask(card: &str) -> Verdict {
    Verdict::Ask {
        rule: MediaRule::new_ask(MediaScope::Overall, Covers::Media),
        card_id: card.into(),
    }
}

fn pending(card: &str) -> Verdict {
    Verdict::Pending {
        limit: limit(),
        card_id: card.into(),
    }
}

fn declined() -> Verdict {
    Verdict::Declined {
        rule: MediaRule::new_ask(MediaScope::Overall, Covers::Media),
        card_id: "declined-card".into(),
    }
}

fn pending_without_card() -> Reply {
    Reply::Wire(json!({"result":{"decision":"pending","limit":limit()}}))
}

#[tokio::test(start_paused = true)]
async fn first_verdicts_choose_visible_state_or_drop_the_checking_row() {
    for (verdict, expected, card) in [
        (Verdict::allow().into(), "accepted", None),
        (
            Verdict::allow_with_hold("first-hold", 60_000).into(),
            "accepted",
            None,
        ),
        (ask("ask-card").into(), "waiting_approval", Some("ask-card")),
        (
            pending("limit-card").into(),
            "waiting_approval",
            Some("limit-card"),
        ),
        (
            Verdict::Refuse { limit: limit() }.into(),
            "spend_limit_reached",
            None,
        ),
        (declined().into(), "declined", None),
        (Reply::Absent, "spend_check_unavailable", None),
        (Reply::Withheld, "spend_check_unavailable", None),
        (pending_without_card(), "spend_check_unavailable", None),
        (
            Reply::Wire(json!({"code":"unavailable","message":"owner lost"})),
            "spend_check_unavailable",
            None,
        ),
    ] {
        let f = Fixture::new(false, true, true, vec![verdict]);
        let (error, answer) = f.image().await;
        let mut events = vec![
            "catalog",
            "bind:striatum",
            "route.media_choices",
            "media.verdict",
        ];
        if matches!(expected, "accepted" | "waiting_approval") {
            assert_eq!(error, None);
            assert_eq!(answer["status"], expected);
            assert_eq!(answer.get("card_id").and_then(Value::as_str), card);
            assert_eq!(
                answer.as_object().unwrap().len(),
                if card.is_some() { 3 } else { 2 }
            );
            let id = answer["task_id"].as_str().unwrap();
            let (_, status) = f.head("media_task", json!({"task_id":id})).await;
            assert_eq!(status["status"], expected);
            assert_eq!(status["est_cost_nanos"], 250);
            assert_eq!(status["max_cost_nanos"], 250);
            assert_eq!(f.rows(), 1);
            assert_eq!(f.fake.requests.lock().unwrap()[0].request_id, id);
            events.extend(["bind:prefrontal", "awaited_work.sync", "awaited_work.open"]);
        } else {
            assert_eq!(error.as_deref(), Some(expected));
            assert_eq!(answer["retryable"], expected == "spend_check_unavailable");
            assert_eq!(f.rows(), 0);
            f.tick(86_400_000).await;
        }
        assert_eq!(f.events(), events);
    }
}

#[tokio::test(start_paused = true)]
async fn approval_reasks_keep_the_same_facts_and_schedule_until_the_owner_answers() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            ask("initial").into(),
            ask("second").into(),
            pending("third").into(),
            pending("third").into(),
            Reply::Absent,
            pending_without_card(),
            Reply::Withheld,
            Verdict::allow_with_hold("approved-hold", 240_000).into(),
        ],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None);
    let id = reply["task_id"].as_str().unwrap();
    f.tick(29_999).await;
    assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
    for (now, card) in [
        (30_000, "second"),
        (60_000, "third"),
        (90_000, "third"),
        (120_000, "third"),
        (150_000, "third"),
        (180_000, "third"),
    ] {
        f.tick(now).await;
        let (_, row) = f.head("media_task", json!({"task_id":id})).await;
        assert_eq!(row["status"], "waiting_approval");
        assert_eq!(row["card_id"], card);
    }
    f.tick(210_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["status"], "running");
    assert_eq!(row["hold_id"], "approved-hold");
    assert!(row["card_id"].is_null());
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 8);
    assert!(requests.iter().all(|request| request == &requests[0]));
    let progress = f.fake.progress.lock().unwrap();
    assert_eq!(
        progress.iter().map(|p| &p["card_id"]).collect::<Vec<_>>(),
        [&json!("second"), &json!("third")]
    );
}

#[tokio::test(start_paused = true)]
async fn waiting_expiry_and_negative_verdicts_are_terminal_and_erase_input() {
    for (reply, now, code) in [
        (
            Some(Verdict::Refuse { limit: limit() }),
            30_000,
            "spend_limit_reached",
        ),
        (Some(declined()), 30_000, "declined"),
        (None, 86_400_000, "approval_expired"),
    ] {
        let mut replies = vec![ask("first").into()];
        replies.extend(reply.map(Into::<Reply>::into));
        let f = Fixture::new(false, true, true, replies);
        let (_, answer) = f.image().await;
        let id = answer["task_id"].as_str().unwrap();
        f.tick(now).await;
        let (_, row) = f.head("media_task", json!({"task_id":id})).await;
        assert_eq!(row["status"], "failed");
        assert_eq!(row["code"], code);
        assert!(record(&f.fake.store, id).unwrap()["input"].is_null());
        f.tick(now + 30_000).await;
        assert_eq!(
            f.fake.requests.lock().unwrap().len(),
            if code == "approval_expired" { 1 } else { 2 }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_late_allow_releases_its_hold_if_cancel_or_expiry_won() {
    for cancel in [true, false] {
        let f = Fixture::new(
            false,
            true,
            true,
            vec![
                ask("first").into(),
                Reply::Blocked(Verdict::allow_with_hold("late-hold", 99_999_999)),
            ],
        );
        let (_, answer) = f.image().await;
        let id = answer["task_id"].as_str().unwrap();
        let racing = async {
            f.fake.entered.notified().await;
            if cancel {
                let (code, answer) = f.head("media_cancel", json!({"task_id":id})).await;
                assert_eq!(code, None);
                assert_eq!(answer["status"], "cancelled");
            } else {
                f.clock.0.store(86_400_000, Ordering::SeqCst);
            }
            f.fake.resume.notify_one();
        };
        tokio::join!(f.tick(30_000), racing);
        let row = record(&f.fake.store, id).unwrap();
        assert_eq!(row["status"], if cancel { "cancelled" } else { "failed" });
        assert!(row["hold_id"].is_null());
        assert_eq!(
            f.events()
                .iter()
                .filter(|e| e.starts_with("release:"))
                .collect::<Vec<_>>(),
            ["release:late-hold"]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_or_lost_open_is_cancelled_and_releases_only_its_recorded_hold() {
    for failure in [1, 2] {
        for allow in [true, false] {
            let verdict = if allow {
                Verdict::allow_with_hold("handoff-hold", 60_000)
            } else {
                ask("handoff-card")
            };
            let f = Fixture::new(false, true, true, vec![verdict.into()]);
            f.fake.open_failure.store(failure, Ordering::SeqCst);
            let (code, detail) = f.image().await;
            assert_eq!(code.as_deref(), Some("task_unavailable"));
            assert_eq!(detail["retryable"], true);
            let mut expected = vec![
                "catalog",
                "bind:striatum",
                "route.media_choices",
                "media.verdict",
                "bind:prefrontal",
                "awaited_work.sync",
                "awaited_work.open",
                "bind:prefrontal",
                "awaited_work.cancel",
            ];
            if allow {
                expected.push("release:handoff-hold");
            }
            assert_eq!(f.events(), expected);
            let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
            let (code, _) = f.head("media_task", json!({"task_id":id})).await;
            assert_eq!(code.as_deref(), Some("task_not_found"));
            assert_eq!(f.rows(), 0);
            f.handler_for(Config::default())
                .0
                .media_tools
                .get()
                .unwrap()
                .recover()
                .await
                .unwrap();
            f.tick(86_400_000).await;
            assert_eq!(f.events(), expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_item_acknowledgement_is_the_visibility_barrier_and_card_tag_is_optional() {
    let f = Fixture::new(false, true, true, vec![ask("display-card").into()]);
    f.fake.without_card_tag.store(true, Ordering::SeqCst);
    f.fake.block_open.store(true, Ordering::SeqCst);
    let observe = async {
        f.fake.entered.notified().await;
        let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
        assert_eq!(
            f.head("media_task", json!({"task_id":id}))
                .await
                .0
                .as_deref(),
            Some("task_not_found")
        );
        f.fake.resume.notify_one();
    };
    let ((code, reply), ()) = tokio::join!(f.image(), observe);
    assert_eq!(code, None);
    assert_eq!(reply["status"], "waiting_approval");
    assert_eq!(reply["card_id"], "display-card");
}

#[tokio::test]
async fn workers_cannot_call_any_media_tool_and_other_owners_cannot_read_or_cancel() {
    let f = Fixture::new(false, true, true, vec![Verdict::allow().into()]);
    for &name in media_tools::NAMES {
        let (code, _) = f
            .call(Some(stamp("fixture-alfonso", true)), name, json!({}))
            .await;
        assert_eq!(code.as_deref(), Some("worker_unsupported"), "{name}");
    }
    assert!(f.events().is_empty());
    let (_, reply) = f.image().await;
    let id = reply["task_id"].as_str().unwrap();
    for name in ["media_task", "media_cancel"] {
        let (other, _) = f
            .call(
                Some(stamp("other-alfonso", false)),
                name,
                json!({"task_id":id}),
            )
            .await;
        let (unknown, _) = f.head(name, json!({"task_id":"unknown"})).await;
        assert_eq!(other.as_deref(), Some("task_not_found"));
        assert_eq!(other, unknown);
    }
    let restarted = f.handler_for(Config::default());
    let f = Fixture {
        handler: restarted,
        ..f
    };
    assert_eq!(
        f.head("media_cancel", json!({"task_id":id})).await.1["status"],
        "cancelled"
    );
    assert_eq!(
        f.call(
            Some(stamp("other-alfonso", false)),
            "media_task",
            json!({"task_id":id})
        )
        .await
        .0
        .as_deref(),
        Some("task_not_found")
    );
}

#[tokio::test]
async fn local_calls_skip_verdict_and_remote_disabled_or_unpriced_calls_make_no_task() {
    let mut f = Fixture::new(true, false, false, vec![]);
    let mut config = Config::default();
    config.privacy.insert(
        Kind::Image,
        cortexkit_role_media::bias::PrivacyRule::new(
            cortexkit_role_media::bias::MediaPrivacy::LocalOnly,
            false,
        ),
    );
    f.handler = f.handler_for(config);
    let (error, reply) = f.image().await;
    assert_eq!(error, None);
    assert_eq!(reply["status"], "accepted");
    let id = reply["task_id"].as_str().unwrap();
    let (_, row) = f.head("media_task", json!({"task_id":id})).await;
    assert!(!row.as_object().unwrap().contains_key("est_cost_nanos"));
    assert!(!row.as_object().unwrap().contains_key("max_cost_nanos"));
    assert_eq!(record(&f.fake.store, id).unwrap()["priced"], false);
    assert_eq!(
        f.events(),
        [
            "catalog",
            "bind:striatum",
            "route.media_choices",
            "bind:prefrontal",
            "awaited_work.sync",
            "awaited_work.open"
        ]
    );
    for (enabled, priced, code) in [
        (true, false, "price_unknown"),
        (false, true, "spend_check_unavailable"),
    ] {
        let f = Fixture::new(false, enabled, priced, vec![]);
        assert_eq!(f.image().await.0.as_deref(), Some(code));
        assert_eq!(f.rows(), 0);
        assert_eq!(
            f.events(),
            ["catalog", "bind:striatum", "route.media_choices"]
        );
    }
}

#[tokio::test]
async fn closed_transcription_and_invalid_fields_never_spend() {
    let f = Fixture::new(false, true, true, vec![]);
    assert_eq!(
        f.head(
            "transcribe_audio",
            json!({"provider":PROVIDER,"model":MODEL,"artifact_id":"fixture-artifact"})
        )
        .await
        .0
        .as_deref(),
        Some("route_unavailable")
    );
    assert!(f.events().is_empty());
    let mut args = image_args();
    args["size"] = json!("512x512");
    let (error, detail) = f.head("generate_image", args).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "size");
    let mut args = image_args();
    args["provider"] = json!("different");
    assert_eq!(
        f.head("generate_image", args).await.0.as_deref(),
        Some("engine_unavailable")
    );
    assert_eq!(f.rows(), 0);
}

#[tokio::test(start_paused = true)]
async fn stack_pending_still_refuses_and_stack_unanswered_still_proceeds_unchecked() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            pending("stack-card").into(),
            pending("tool-card").into(),
            Reply::Withheld,
            Reply::Withheld,
        ],
    );
    let stack = || VerdictRequest::new("stack-request", cortexkit_role_budget::Kind::Media, 250);
    assert_eq!(
        f.budget
            .check(stack())
            .await
            .unwrap_err()
            .card_id
            .as_deref(),
        Some("stack-card")
    );
    assert_eq!(f.image().await.1["status"], "waiting_approval");
    assert_eq!(
        f.budget.check(stack()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(
        f.image().await.0.as_deref(),
        Some("spend_check_unavailable")
    );
}
