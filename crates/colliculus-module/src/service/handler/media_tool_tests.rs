use super::*;
use crate::{
    catalog::{CatalogClient, CatalogService},
    config::Config,
    peers::{PeerError, PeerTransport},
    vault::VaultInventory,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    budget::{Attribution, Budget, CheckRefusal, Hold, KeyList, LimitVerdict, Owner, Unanswered},
    catalog::{self, CatalogAnswer, CatalogEntry as PriceEntry, CatalogValue, Pricing, Rate},
    jobs::{EngineBinding, Jobs, LaneOptions},
    objects::Objects,
    routing::StubRouting,
    store::Store,
};
use cortexkit_role_budget::{
    ApprovalCard, Covers, MediaRule, MediaScope, Period, RefuseReason, ReleaseReply, Scope,
    SpendLimit, Verdict, VerdictReply, VerdictRequest, WithdrawReply,
};
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    jobs::{ImageOutput, JobOutput},
    objects::MediaValue,
};
use cortexkit_role_routing::{
    account::{
        Account, AccountForAnswer, AccountForRequest, AccountMode, AccountPin, AccountReason,
        AccountReasonCode, Admission,
    },
    describe::RoleDescribe,
    media_choices::{MediaBilling, MediaChoicesAnswer, MediaEngineChoice},
    select_engine::SelectedEngine,
    select_media::SelectMediaAnswer,
    wire::reply_body,
};
use sha2::{Digest, Sha256};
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
    scope::{ScopeAttributes, ScopeParent, ScopeSelector},
};
use tokio::sync::Notify;

mod output_facts;
#[cfg(feature = "test-fakes")]
mod paid;
mod parallel;
#[cfg(feature = "test-fakes")]
mod picture_video;
mod transcription;

const PROVIDER: &str = "fixture-provider";
const MODEL: &str = "fixture-model";
const PROMPT: &str = "A painted fox";
/// Later than any task here still has something to send.
const HOLD_ENDS_MS: u64 = 48 * 60 * 60 * 1000;

#[derive(Default)]
struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

enum Reply {
    Wire(Value),
    /// An answer that comes only after the approval card was filed.
    Late(Verdict, &'static str),
    Absent,
    Withheld,
    LostAllow(&'static str),
    Blocked(Verdict),
}

impl From<Verdict> for Reply {
    fn from(verdict: Verdict) -> Self {
        Self::Wire(json!({"result":verdict}))
    }
}

fn filed(verdict: Verdict, elicitation_id: &str) -> Reply {
    Reply::Wire(json!({"result": VerdictReply::new(verdict)
        .with_approval(ApprovalCard::new(elicitation_id))}))
}

struct Fake {
    store: Arc<Mutex<Store>>,
    engine: Engine,
    replies: Mutex<VecDeque<Reply>>,
    events: Mutex<Vec<String>>,
    requests: Mutex<Vec<VerdictRequest>>,
    progress: Mutex<Vec<Value>>,
    opened: Mutex<Vec<Value>>,
    finished: Mutex<Vec<Value>>,
    artifacts: AtomicU64,
    parallel: parallel::PeerState,
    audio: transcription::AudioPeer,
    hints: Mutex<transcription::Hints>,
    open_failure: AtomicU8,
    release_timeout: AtomicBool,
    cancel_failure: AtomicBool,
    withdraw_failure: AtomicBool,
    tracker_absent: AtomicBool,
    tracker_disabled: AtomicBool,
    tracker_silent: AtomicBool,
    budget_owner: Mutex<&'static str>,
    without_card_tag: AtomicBool,
    without_wake: AtomicBool,
    head_unreadable: AtomicBool,
    without_choices: AtomicBool,
    takes_served: AtomicBool,
    /// The account has more keys than the one that routing chooses.
    several_keys: AtomicBool,
    /// What routing answers instead of an account, for as long as it's set.
    admission_refusal: Mutex<Option<Value>>,
    choices_refusals: Mutex<VecDeque<Value>>,
    observed: Mutex<Vec<Value>>,
    choices: Mutex<Option<Vec<MediaEngineChoice>>>,
    trust: Arc<crate::catalog::fake::ScriptedTrust>,
    block_open: AtomicBool,
    entered: Notify,
    resume: Notify,
}

impl Fake {
    fn event(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    async fn verdict(
        &self,
        request: VerdictRequest,
        media: bool,
    ) -> Result<VerdictReply, Unanswered> {
        self.event(if media {
            "media.verdict"
        } else {
            "stack.verdict"
        });
        if media {
            request.validate().unwrap();
            let task =
                record(&self.store, &request.request_id).expect("verdict before task insert");
            let status = task["status"].as_str().unwrap();
            // A running task asks only about the key that pays for its job.
            assert!(
                matches!(status, "checking" | "waiting_approval" | "unresolved")
                    || (status == "running" && request.credential_id.is_some())
            );
            assert_eq!(request.agent_id.as_deref(), Some("fixture-alfonso"));
            assert_eq!(request.project_id.as_deref(), Some("fixture-project"));
            assert_eq!(request.hold_id, None);
            let media = request.media.as_ref().unwrap();
            assert_eq!(media.provider, task["provider"].as_str().unwrap());
            assert_eq!(media.model, self.engine.model);
            if self.engine.kind == Kind::Image && task["count"] == 2 {
                assert_eq!(request.max_cost_nanos, Some(250));
                assert_eq!(request.est_cost_nanos, 250);
                assert_eq!(media.output, "2 images, 512x512");
                if task["status"] == "unresolved" {
                    assert!(task["input"].is_null());
                } else {
                    assert_eq!(task["input"]["prompt"], PROMPT);
                    assert_eq!(task["input"]["size"], "512x512");
                }
            }
        }
        self.requests.lock().unwrap().push(request);
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected verdict call");
        match reply {
            Reply::Wire(value) if media => {
                crate::budget::decode_media_verdict(Ok(serde_json::to_vec(&value).unwrap()))
            }
            Reply::Wire(value) => {
                cortexkit_role_budget::decode_verdict_reply(&serde_json::to_vec(&value).unwrap())
                    .map(VerdictReply::new)
                    .map_err(|error| match error {
                        cortexkit_role_budget::ReplyDecodeError::Refused { code, .. } => {
                            Unanswered::Refused(code)
                        }
                        _ => Unanswered::Unreadable,
                    })
            }
            Reply::Late(verdict, card) => {
                tokio::time::sleep(Duration::from_secs(4)).await;
                Ok(VerdictReply::new(verdict).with_approval(ApprovalCard::new(card)))
            }
            Reply::Absent => Err(Unanswered::Unavailable),
            Reply::Withheld => std::future::pending().await,
            Reply::LostAllow(hold) => {
                self.event(format!("placed:{hold}"));
                std::future::pending().await
            }
            Reply::Blocked(verdict) => {
                self.entered.notify_one();
                self.resume.notified().await;
                Ok(VerdictReply::new(verdict))
            }
        }
    }
}

impl KeyList for Fake {
    fn only_key(&self, _: &str, _: &str) -> Option<String> {
        (!self.several_keys.load(Ordering::SeqCst)).then(|| "fixture-credential".into())
    }
}

#[async_trait]
impl Owner for Fake {
    async fn installed(&self) -> Result<bool, Unanswered> {
        if self.tracker_disabled.load(Ordering::SeqCst) {
            return Err(Unanswered::Disabled);
        }
        Ok(!self.tracker_absent.load(Ordering::SeqCst))
    }

    async fn verdict(
        &self,
        mut request: VerdictRequest,
        hold: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        request.hold_id = hold.map(|hold| hold.id.clone());
        self.verdict(request, false)
            .await
            .map(|reply| LimitVerdict::legacy(reply.verdict))
    }
    async fn media_verdict(
        &self,
        request: VerdictRequest,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        if self.tracker_silent.load(Ordering::SeqCst) {
            return Err(Unanswered::Unavailable);
        }
        let owner = *self.budget_owner.lock().unwrap();
        if expected_owner.is_some_and(|expected| expected != owner) {
            return Err(Unanswered::OtherOwner);
        }
        self.verdict(request, true).await.map(|reply| LimitVerdict {
            reply,
            owner: owner.into(),
            word: None,
        })
    }
    async fn release(&self, hold: &Hold) -> Result<ReleaseReply, Unanswered> {
        if hold.owner != *self.budget_owner.lock().unwrap() {
            return Err(Unanswered::OtherOwner);
        }
        self.event(format!("release:{}", hold.id));
        if self.release_timeout.swap(false, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        Ok(ReleaseReply::new(false))
    }
    async fn withdraw(
        &self,
        approval: &colliculus_core::budget::OwnedId,
    ) -> Result<WithdrawReply, Unanswered> {
        if approval.owner != *self.budget_owner.lock().unwrap() {
            return Err(Unanswered::OtherOwner);
        }
        self.event(format!("withdraw:{}", approval.id));
        if self.withdraw_failure.swap(false, Ordering::SeqCst) {
            return Err(Unanswered::Unavailable);
        }
        Ok(WithdrawReply::new(true))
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
        let mut capabilities = vec!["artifact-module-maker/v1"];
        if self.audio.read_capable.load(Ordering::SeqCst) {
            capabilities.push("artifact-module-reader/v1");
        }
        Ok(vec![
            catalog_module("prefrontal", capabilities),
            catalog_module("striatum", vec!["scope-on-behalf-of/v1"]),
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
        if module == "prefrontal" {
            return Ok(Arc::new(PrefrontalRoute(self.clone())));
        }
        Ok(self.clone())
    }

    async fn open_sync(&self, _: Duration) -> Result<Arc<dyn PeerTransport>, PeerError> {
        self.parallel.open_sync().await?;
        Ok(self.clone())
    }

    async fn describe(
        &self,
        scope: &ScopeSelector,
    ) -> Result<media_tools::scope::ScopeDescription, PeerError> {
        assert_eq!(scope.scope_ref, "fixture-scope");
        self.event("scope.describe");
        if self.head_unreadable.load(Ordering::SeqCst) {
            return Err(PeerError::Unavailable);
        }
        Ok(media_tools::scope::ScopeDescription {
            status: subc_protocol::scope::ScopeStatus::Live,
            owner_synced: true,
            epoch: Some(7),
            agent: Some("fixture-alfonso".into()),
            project: Some("fixture-project".into()),
        })
    }
}

/// Prefrontal's describe is unwrapped and names the wake operations, which its
/// catalog entry doesn't. Every other call goes to the shared fake.
struct PrefrontalRoute(Arc<Fake>);

#[async_trait]
impl PeerTransport for PrefrontalRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        if method != "role.describe" {
            return self.0.call(method, params).await;
        }
        self.0.event("wake.describe");
        let mut capabilities = vec![];
        if !self.0.without_wake.load(Ordering::SeqCst) {
            capabilities.push("awaited-work/v1");
            if !self.0.without_card_tag.load(Ordering::SeqCst) {
                capabilities.push("awaited-work-card/v1");
            }
        }
        Ok(serde_json::to_vec(&json!({
            "majors":[{"version":"agent-orchestrator/v1","ops":["awaited_work.open"],
                "stability":"alpha"}],
            "implementation_version":"fixture",
            "capabilities":capabilities,
        }))
        .unwrap())
    }
}

#[async_trait]
impl PeerTransport for Fake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.event(method);
        let reply = match method {
            "role.describe" => {
                let mut describe = RoleDescribe::new(vec![], false);
                if !self.without_choices.load(Ordering::SeqCst) {
                    describe = describe.with_capability("media_choices");
                    // Without its operation the group makes the whole answer invalid.
                    describe.ops.push("route.media_choices".into());
                }
                if self.takes_served.load(Ordering::SeqCst) {
                    describe = describe.with_capability("account_observe_success");
                }
                return Ok(reply_body(&describe).unwrap());
            }
            "route.media_choices" => {
                let (consumer, kind) = match self.engine.kind {
                    Kind::Image => ("colliculus.agent.image", "image"),
                    Kind::Video => ("colliculus.agent.video", "video"),
                    Kind::Synthesize => ("colliculus.agent.speech", "speech"),
                    Kind::Transcribe => ("colliculus.agent.transcription", "transcription"),
                    _ => panic!("unsupported fixture engine"),
                };
                assert_eq!(params, json!({"consumer":consumer,"kind":kind}));
                if let Some(refusal) = self.choices_refusals.lock().unwrap().pop_front() {
                    return Err(PeerError::Refused(refusal));
                }
                let mut answer = MediaChoicesAnswer::new("fixture", consumer, kind);
                answer.engines.push(MediaEngineChoice::new(
                    &self.engine.provider,
                    &self.engine.model,
                    self.engine.local,
                    MediaBilling::PerUse,
                ));
                if let Some(engines) = self.choices.lock().unwrap().clone() {
                    answer.engines = engines;
                }
                return Ok(reply_body(&answer).unwrap());
            }
            "route.select" => {
                if self.engine.kind == Kind::Transcribe {
                    self.audio.selections.lock().unwrap().push(params);
                }
                return Ok(reply_body(&SelectMediaAnswer::new(
                    "fixture-decision",
                    u64::MAX,
                    SelectedEngine::new("colliculus", &self.engine),
                ))
                .unwrap());
            }
            "route.account_for" => {
                if let Some(refusal) = self.admission_refusal.lock().unwrap().clone() {
                    return Err(PeerError::Refused(refusal));
                }
                return Ok(reply_body(&fixture_admission(params)).unwrap());
            }
            "route.account_observe" => {
                self.observed.lock().unwrap().push(params);
                return Ok(reply_body(&json!({"observation":{
                    "id":"fixture-release","duplicate":false,"bound":true,"effects":[]
                }}))
                .unwrap());
            }
            "artifact.create" => {
                let inline = params.get("bytes_b64").is_some();
                if self.engine.kind == Kind::Transcribe {
                    self.audio.outputs.lock().unwrap().push(params);
                }
                let index = self.artifacts.fetch_add(1, Ordering::SeqCst) + 1;
                json!({"result":{"artifact_id":format!("art_{index:016x}"),"sealed":inline,"chunk_bytes":2_097_152}})
            }
            "artifact.append" => {
                self.parallel.append(&params).await;
                json!({"result":{"landed_offset":params["offset"]}})
            }
            "artifact.seal" => {
                json!({"result":{"artifact_id":params["artifact_id"],"sealed":true}})
            }
            "artifact.stat" | "artifact.read_range" => {
                return self.audio.call(method, params).await
            }
            "awaited_work.sync" => self.parallel.sync(&params),
            "awaited_work.open" => {
                let id = params["key"].as_str().unwrap();
                let row = record(&self.store, id).expect("open before task insert");
                assert_eq!(row["status"], "checking");
                assert_eq!(row["open_attempted"], true);
                if self.open_failure.load(Ordering::SeqCst) != 0 {
                    if row["card_id"] == "el_handoff" {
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
                self.parallel.open(id);
                if self.block_open.load(Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.resume.notified().await;
                }
                match self.open_failure.load(Ordering::SeqCst) {
                    1 => return Err(PeerError::Refused(json!({"code":"too_many_open"}))),
                    2 => return std::future::pending().await,
                    _ => {}
                }
                self.opened.lock().unwrap().push(params.clone());
                json!({"item":{"key":id,"label":params["label"],"state":"open","opened_at_ms":0}})
            }
            "awaited_work.finish" => {
                self.parallel.finish(params["key"].as_str().unwrap())?;
                self.finished.lock().unwrap().push(params.clone());
                json!({"item":{"key":params["key"],"label":"Make images",
                    "state":params["outcome"],"opened_at_ms":0}})
            }
            "awaited_work.cancel" => {
                if self.cancel_failure.swap(false, Ordering::SeqCst) {
                    return Err(PeerError::Unavailable);
                }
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

fn fixture_admission(params: Value) -> AccountForAnswer {
    let request: AccountForRequest = serde_json::from_value(params).unwrap();
    assert_eq!(request.decision_id.as_deref(), Some("fixture-decision"));
    AccountForAnswer::new(
        Admission {
            id: request.admission_id,
            state: "admitted".into(),
        },
        Account {
            provider: request.provider,
            account_id: "fixture-account".into(),
            credential_id: "fixture-credential".into(),
            method: "api_key".into(),
        },
        AccountPin::new(
            "fixture-pin",
            1,
            120_000,
            120_000,
            120_000,
            AccountMode::Admit,
        ),
        AccountReason {
            code: AccountReasonCode::Decision,
            decision_id: request.decision_id.unwrap(),
            policy_version: "1".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "fresh".into(),
        },
    )
}

fn record(store: &Mutex<Store>, id: &str) -> Option<Value> {
    raw_record(store, id).map(|row| serde_json::from_str(&row).unwrap())
}

fn raw_record(store: &Mutex<Store>, id: &str) -> Option<String> {
    let store = store.lock().unwrap();
    let mut stmt = store
        .connection()
        .prepare("SELECT record FROM media_tasks WHERE id = ?1")
        .unwrap();
    let mut rows = stmt.query([id]).unwrap();
    rows.next().unwrap().map(|row| row.get(0).unwrap())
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

/// A code program's own scope: it names the Fonso and the run, points at the
/// chat that ran the program, and carries no project.
fn program(run: &str) -> ScopeStamp {
    let head = stamp("fixture-alfonso", false);
    let mut stamp = ScopeStamp::new(head.owner.clone(), run, 1, ScopeKind::Ephemeral)
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(Some("fixture-alfonso".into()))
                .with_run_id(Some(run.into())),
        );
    stamp.parent = Some(ScopeParent::new(
        head.owner,
        head.scope_ref,
        head.scope_epoch,
    ));
    stamp
}

struct Fixture {
    fake: Arc<Fake>,
    clock: Arc<TestClock>,
    budget: Budget,
    bindings: Arc<RwLock<Vec<EngineBinding>>>,
    known_engines: Vec<Engine>,
    inventory: VaultInventory,
    handler: Handler,
}

impl Fixture {
    fn new(local: bool, enabled: bool, priced: bool, replies: Vec<Reply>) -> Self {
        Self::for_engine(
            Engine::new(
                Kind::Image,
                PROVIDER.into(),
                MODEL.into(),
                local,
                vec!["image/png".into()],
                LatencyClass::Interactive,
            )
            .with_sizes(vec!["512x512".into()]),
            enabled,
            priced.then_some((
                "rate.output_image.per_image",
                Rate {
                    units: 125,
                    exponent: 9,
                    per: 1,
                },
            )),
            replies,
        )
    }

    fn for_engine(
        engine: Engine,
        enabled: bool,
        rate: Option<(&str, Rate)>,
        replies: Vec<Reply>,
    ) -> Self {
        let store = Arc::new(Mutex::new(Store::in_memory().unwrap()));
        for migrations in [catalog::migrations(), colliculus_core::usage::migrations()] {
            store.lock().unwrap().migrate(migrations).unwrap();
        }
        if let Some((key, rate)) = rate {
            let answer = CatalogAnswer {
                trust_id: None,
                resolved_at_ms: None,
                value: CatalogValue::Entry(PriceEntry {
                    decommissioned: false,
                    wire_api: Some("http://127.0.0.1".into()),
                    price_states: Default::default(),
                    pricing: Pricing {
                        usd: [(key.into(), rate)].into(),
                        ..Pricing::default()
                    },
                }),
            };
            catalog::apply(
                &store.lock().unwrap(),
                &engine.provider,
                &engine.model,
                &answer,
            )
            .unwrap();
        }
        let bindings = Arc::new(RwLock::new(vec![EngineBinding::from(engine.clone())]));
        let fake = Arc::new(Fake {
            store,
            engine,
            replies: Mutex::new(replies.into()),
            events: Default::default(),
            requests: Default::default(),
            progress: Default::default(),
            opened: Default::default(),
            finished: Default::default(),
            artifacts: Default::default(),
            parallel: Default::default(),
            audio: Default::default(),
            hints: Default::default(),
            open_failure: AtomicU8::new(0),
            release_timeout: AtomicBool::new(false),
            cancel_failure: AtomicBool::new(false),
            withdraw_failure: AtomicBool::new(false),
            tracker_absent: AtomicBool::new(false),
            tracker_disabled: AtomicBool::new(false),
            tracker_silent: AtomicBool::new(false),
            budget_owner: Mutex::new(colliculus_core::budget::LEGACY_OWNER),
            without_card_tag: AtomicBool::new(false),
            without_wake: AtomicBool::new(false),
            head_unreadable: AtomicBool::new(false),
            without_choices: AtomicBool::new(false),
            takes_served: AtomicBool::new(false),
            several_keys: AtomicBool::new(false),
            admission_refusal: Mutex::default(),
            choices_refusals: Default::default(),
            observed: Default::default(),
            choices: Mutex::default(),
            trust: crate::catalog::fake::ScriptedTrust::verified(),
            block_open: AtomicBool::new(false),
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let clock = Arc::new(TestClock::default());
        let budget = if enabled {
            Budget::new(fake.clone()).with_keys(fake.clone())
        } else {
            Budget::default()
        };
        let mut fixture = Self {
            known_engines: vec![fake.engine.clone()],
            inventory: VaultInventory::default(),
            fake,
            clock,
            budget,
            bindings,
            handler: super::super::tests::fake_handler(),
        };
        fixture.handler = fixture.handler_for(Config::default());
        fixture
    }

    fn handler_for(&self, config: Config) -> Handler {
        self.handler_with_lane(config, None)
    }

    fn handler_with_lane(
        &self,
        config: Config,
        lane: Option<media_tools::runner::RunLane>,
    ) -> Handler {
        let store = self.fake.store.clone();
        let catalog = Arc::new(CatalogService::new(
            store.clone(),
            Arc::new(CatalogClient::new(self.fake.clone())),
            self.fake.trust.clone(),
        ));
        let tools = MediaTools::new(
            media_tools::admission::Inputs {
                config,
                clock: self.clock.clone(),
                store,
                budget: self.budget.clone(),
                bindings: self.bindings.clone(),
                known_engines: self.known_engines.clone(),
                inventory: self.inventory.clone(),
                catalog,
                context: self.fake.clone(),
            },
            Arc::new(self.fake.clone()),
        )
        .unwrap();
        let tools = match lane {
            Some(lane) => tools.with_test_lane(lane),
            None => tools,
        };
        super::super::tests::fake_handler().with_media_tools(Arc::new(tools))
    }

    fn attach_lane(&mut self) -> Arc<Jobs> {
        self.attach_lane_with_config(Config::default())
    }

    fn attach_lane_with_config(&mut self, config: Config) -> Arc<Jobs> {
        self.attach_lane_with_options(config, LaneOptions::default())
    }

    fn attach_lane_with_options(&mut self, config: Config, options: LaneOptions) -> Arc<Jobs> {
        let store = &self.fake.store;
        for migrations in [
            colliculus_core::jobs::migrations(),
            colliculus_core::objects::migrations(),
        ] {
            store.lock().unwrap().migrate(migrations).unwrap();
        }
        let objects = Arc::new(Objects::new(store.clone(), self.clock.clone()));
        let jobs = Arc::new(Jobs::with_shared_engines(
            store.clone(),
            self.clock.clone(),
            self.bindings.clone(),
            options,
            objects.clone(),
            Arc::new(StubRouting),
            None,
        ));
        let lane = media_tools::runner::RunLane::new(jobs.clone(), jobs.clone(), objects);
        self.handler = self.handler_with_lane(config, Some(lane));
        jobs
    }

    async fn call(
        &self,
        scope: Option<ScopeStamp>,
        name: &str,
        arguments: Value,
    ) -> (Option<String>, Value) {
        self.send(
            scope,
            json!({"name":name,"arguments":arguments, "agent_id":"untrusted"}),
        )
        .await
    }

    async fn send(&self, scope: Option<ScopeStamp>, body: Value) -> (Option<String>, Value) {
        let caller = Caller {
            principal: "direct".into(),
            call_mode: subc_protocol::call_mode::derive_call_mode(scope.as_ref()),
            scope,
            tool_route: true,
            desktop_app: false,
        };
        let body = serde_json::to_vec(&body).unwrap();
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
        self.head("media", image_args()).await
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
    json!({"action":"generate","kind":"image","provider":PROVIDER,"model":MODEL,
        "prompt":PROMPT,"aspect_ratio":"1:1","count":2})
}

#[cfg(feature = "test-fakes")]
fn listed_provider(provider: &str, accounts: &[&str], usable: bool) -> crate::vault::ListedKey {
    crate::vault::ListedKey {
        credential_id: format!("invented-{provider}-credential"),
        provider_ids: accounts
            .iter()
            .map(|account| (*account).to_owned())
            .collect(),
        fusiform_provider_id: Some(provider.into()),
        usable,
        hosts: None,
    }
}

#[cfg(feature = "test-fakes")]
async fn refresh_inventory(f: &Fixture, keys: Vec<crate::vault::ListedKey>) {
    use crate::peers::fake::{RecordingVault, VaultListReply};
    let vault = Arc::new(RecordingVault::new());
    vault.script_list(vec![VaultListReply::Entries(keys)]);
    assert!(
        f.inventory
            .refresh(&crate::vault::ScopedVault::new(vault))
            .await
    );
}

fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 500, 300, 8_000)
}

fn key_limit() -> SpendLimit {
    SpendLimit::new(Scope::SignIn, Period::Month, 500, 300, 8_000).with_id("fixture-credential")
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

#[tokio::test]
async fn pinned_catalog_lists_one_media_tool_and_serves_the_guide_without_direct_tools() {
    use cortexkit_role_tool_provider::{
        catalog::{check_flat_schema, CatalogAnswer, MAX_GUIDE_BYTES},
        reply_custody::ExecutionMode,
    };
    use subc_protocol::call_mode::CallMode;

    let f = Fixture::new(true, false, false, vec![]);
    let tools = json!(["media"]);
    let (error, answer) = f
        .head("tool.catalog", json!({"params":{"tools":tools}}))
        .await;
    assert_eq!(error, None);
    let catalog: CatalogAnswer = serde_json::from_value(answer).unwrap();
    let [tool] = catalog.tools.as_slice() else {
        panic!("expected one media tool");
    };
    assert_eq!(tool.name, "media");
    assert_eq!(tool.capabilities, ["colliculus:media/v1"]);
    assert_eq!(tool.semantics, 1);
    assert_eq!(tool.version.unwrap().to_string(), "1.1.0");
    assert_eq!(tool.execution_mode, Some(ExecutionMode::Unfenceable));
    assert_eq!(
        tool.modes.as_deref(),
        Some([CallMode::Classic, CallMode::Codemode].as_slice())
    );
    check_flat_schema(&tool.input_schema).unwrap();
    assert_eq!(
        tool.schema_digest,
        "d4e3085449886526c9fc9f4c5f16e3041b57a1623520ed62095e1f442d91c97e"
    );
    assert_eq!(
        tool.description.as_deref(),
        Some("Make images, video, speech and transcripts. Read knowhow(id=\"tool-colliculus-media-v1\") before the first call.")
    );
    assert_eq!(catalog.capability_guides.len(), 1);
    let guide = &catalog.capability_guides["colliculus:media/v1"];
    assert_eq!(guide.title.as_deref(), Some("Make media"));
    assert!(!guide.summary.as_deref().unwrap().is_empty());
    assert!(guide.guide.len() <= MAX_GUIDE_BYTES);

    let (error, answer) = f
        .head(
            "tool.catalog",
            json!({"params":{"tools":tools,"direct":[]}}),
        )
        .await;
    assert_eq!(error, None);
    let pinned: CatalogAnswer = serde_json::from_value(answer).unwrap();
    assert!(pinned.tools.is_empty());
    assert_eq!(pinned.capability_guides, catalog.capability_guides);
    assert_ne!(pinned.catalog_digest, catalog.catalog_digest);

    // Without `params.tools` the head catalog is the full set, as the contract requires:
    // `params.tools` only narrows it.
    for request in [json!({"params":{}}), json!({"params":{},"preset":"head"})] {
        let (error, answer) = f.head("tool.catalog", request).await;
        assert_eq!(error, None);
        let full: CatalogAnswer = serde_json::from_value(answer).unwrap();
        assert_eq!(full.tools, catalog.tools);
        assert_eq!(full.capability_guides, catalog.capability_guides);
        assert_eq!(full.catalog_digest, catalog.catalog_digest);
    }
    // A worker can't own a media task, so its plan gets no media tools.
    let (error, answer) = f
        .head("tool.catalog", json!({"params":{},"preset":"worker"}))
        .await;
    assert_eq!(error, None);
    let worker: CatalogAnswer = serde_json::from_value(answer).unwrap();
    assert!(worker.tools.is_empty());
    assert!(worker.capability_guides.is_empty());
    for (request, field) in [
        (
            json!({"params":{"tools":["media"]},"preset":"worker"}),
            "params.tools[0]",
        ),
        (json!({"params":{},"preset":"session"}), "preset"),
    ] {
        let (error, detail) = f.head("tool.catalog", request).await;
        assert_eq!(error.as_deref(), Some("invalid_request"));
        assert_eq!(detail["field"], field);
    }
    for (params, field) in [
        (json!({"tools":[]}), "params.tools"),
        (json!({"tools":["unknown"]}), "params.tools[0]"),
        (
            json!({"tools":["media"], "direct":["unknown"]}),
            "params.direct[0]",
        ),
        (json!({"direct":[]}), "params.direct"),
    ] {
        let (error, detail) = f.head("tool.catalog", json!({"params":params})).await;
        assert_eq!(error.as_deref(), Some("invalid_request"));
        assert_eq!(detail["field"], field);
    }
}

/// Chats keep the definition they were given, so calls name older and newer
/// ones, and runners from before tool versions use the older pin form.
#[tokio::test]
async fn calls_run_for_every_definition_of_the_current_major() {
    const CURRENT: &str = "d4e3085449886526c9fc9f4c5f16e3041b57a1623520ed62095e1f442d91c97e";
    const PREVIOUS: &str = "dad1cfe71d93fae84f991950aa97d0da9952b51e757187f739a1255c1ae56ad5";
    let f = Fixture::new(true, false, false, vec![]);
    let send = |pin: Option<String>| {
        let mut body = json!({"name":"media","arguments":{"action":"status","task_id":"unknown"}});
        if let Some(pin) = pin {
            body["schema_pin"] = json!(pin);
        }
        f.send(Some(stamp("fixture-alfonso", false)), body)
    };
    let unpinned = send(None).await;
    let other = "0".repeat(64);
    for pin in [
        format!("tp1:media:{CURRENT}:1"),
        format!("tp1:media:{other}:1"),
        format!("tp2:media:{CURRENT}:1"),
        format!("tp2:media:{PREVIOUS}:1"),
        format!("tp2:media:{other}:1"),
    ] {
        assert_eq!(send(Some(pin.clone())).await, unpinned, "{pin}");
    }

    let expected = format!("tp2:media:{CURRENT}:2");
    let (error, detail) = send(Some(expected.clone())).await;
    assert_eq!(error.as_deref(), Some("tool_major_changed"));
    assert_eq!(
        detail,
        json!({"tool":"media", "expected":expected, "current":format!("tp2:media:{CURRENT}:1")})
    );
    for pin in [
        format!("tp2:media:{CURRENT}:01"),
        format!("tp2:generate_image:{CURRENT}:1"),
    ] {
        let (error, detail) = send(Some(pin)).await;
        assert_eq!(error.as_deref(), Some("invalid_request"));
        assert_eq!(detail["field"], "schema_pin");
    }
}

#[tokio::test(start_paused = true)]
async fn guide_client_replays_speech_prices_and_starts_the_listed_request() {
    for (provider, model, key, costs) in [
        (
            "fish-audio",
            "s3-pro",
            "rate.input.per_utf8_byte",
            [2_334, 2_334],
        ),
        ("rime", "coda", "rate.output_audio.per_second", [234, 468]),
    ] {
        let engine = &crate::budget::engine_row(&Kind::Synthesize, provider, model)
            .unwrap()
            .engine;
        let f = Fixture::for_engine(
            engine.clone(),
            true,
            Some((
                key,
                Rate {
                    units: 7,
                    exponent: 9,
                    per: 3,
                },
            )),
            vec![ask("speech-card").into()],
        );
        // A caller needs only the public fields in the listing and the recipe
        // from the guide; it doesn't use the estimator or the internal model types.
        let (error, listing) = f
            .head("media", json!({"action":"models","kind":"speech"}))
            .await;
        assert_eq!(error, None);
        let model = &listing["models"][0];
        let length = model["typical_output"]["ascii_characters"]
            .as_u64()
            .unwrap() as usize;
        let text: String = "This is a speech sample. "
            .chars()
            .cycle()
            .take(length)
            .collect();
        let number = |value: &Value| u128::from(value.as_u64().unwrap());
        let mut estimate = 0;
        let mut output_priced = false;
        for quantity in model["quantities"].as_array().unwrap() {
            let key = quantity["key"].as_str().unwrap();
            let rate = &model["prices"][key];
            let numerator = number(&rate["units"]) * number(&quantity["quantity"]) * 10u128.pow(9);
            let divisor = 10u128.pow(number(&rate["exponent"]) as u32)
                * number(&rate["per"])
                * number(&quantity["denominator"]);
            estimate += numerator.div_ceil(divisor);
            output_priced |= key.starts_with("rate.output_audio");
        }
        let maximum = estimate * if output_priced { 2 } else { 1 };
        assert_eq!([estimate, maximum], costs);
        assert_eq!(number(&model["est_cost_nanos"]), estimate);
        assert_eq!(number(&model["max_cost_nanos"]), maximum);
        let (error, started) = f.head("media", json!({
            "action":"generate", "kind":"speech",
            "provider":model["provider"], "model":model["model"], "voice":model["voices"][0], "text":text
        })).await;
        assert_eq!(error, None);
        assert_eq!(started["status"], "waiting_approval");
        let requests = f.fake.requests.lock().unwrap();
        let [verdict] = requests.as_slice() else {
            panic!("expected one verdict")
        };
        assert_eq!(u128::from(verdict.est_cost_nanos), estimate);
        assert_eq!(verdict.max_cost_nanos.map(u128::from), Some(maximum));
    }
}

#[tokio::test(start_paused = true)]
async fn agent_media_tools_v2_samples_replay_handler_and_peer_requests() {
    let mut approved = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("budget-example"), "example-card"),
            Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into(),
        ],
    );
    let jobs = approved.attach_lane();
    let (error, instant) = approved.image().await;
    assert_eq!(error, None);
    let id = instant["task_id"].as_str().unwrap();
    let waiting = sample_status(&approved, id, "waiting_approval").await;
    let opened = {
        let opened = approved.fake.opened.lock().unwrap();
        let [open] = opened.as_slice() else {
            panic!("expected one awaited-work open")
        };
        open.clone()
    };
    assert_eq!(instant["status"], "waiting_approval");
    assert_eq!(opened["key"], id);
    assert_eq!(opened["card_id"], "example-card");
    assert_eq!(opened["card_id"], waiting["card_id"]);
    assert_eq!(opened["card_id"], instant["card_id"]);

    // Let approval and admission run normally; only the vendor result is synthetic.
    approved.tick(30_000).await;
    approved.tick(30_000).await;
    finish_sample_image(&approved, &jobs, id).await;
    approved.tick(30_100).await;
    finish_sample_image(&approved, &jobs, id).await;
    approved.tick(30_200).await;
    let succeeded = sample_status(&approved, id, "succeeded").await;
    let success_finish = sample_finish(&approved, id, "done");
    let artifacts: Vec<_> = succeeded["artifact_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect();
    assert_eq!(artifacts.len(), 2);
    assert_eq!(
        success_finish["summary"],
        format!("Made 2 images: {}", artifacts.join(", "))
    );

    let mut denied = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("declined-card"), "el_denied"),
            filed(declined(), "el_denied"),
        ],
    );
    denied.attach_lane();
    let (error, denied_reply) = denied.image().await;
    assert_eq!(error, None);
    let denied_id = denied_reply["task_id"].as_str().unwrap();
    denied.tick(30_000).await;
    denied.tick(30_000).await;
    let failed = sample_status(&denied, denied_id, "failed").await;
    let failure_finish = sample_finish(&denied, denied_id, "failed");
    assert_eq!(failed["code"], "declined");
    assert_eq!(failed["message"], ToolCode::Declined.message());
    assert_eq!(
        failure_finish["summary"],
        format!("declined: {}", failed["message"].as_str().unwrap())
    );

    let local = Fixture::new(true, false, false, vec![]);
    let (error, local_reply) = local.image().await;
    assert_eq!(error, None);
    let local_id = local_reply["task_id"].as_str().unwrap();
    let local_status = sample_status(&local, local_id, "accepted").await;
    assert!(local_status.get("est_cost_nanos").is_none());
    assert!(local_status.get("max_cost_nanos").is_none());

    let mut samples = json!({
        "sample_set":"agent-media-tools-v2",
        "consumers":["CKDESK","CKIOS"],
        "tool":"media",
        "waiting":{
            "media_generate_reply":instant,
            "media_status_reply":waiting,
            "awaited_work_open":{"method":"awaited_work.open","params":opened}
        },
        "succeeded":{
            "media_status_reply":succeeded,
            "awaited_work_finish":{"method":"awaited_work.finish","params":success_finish}
        },
        "failed":{
            "media_status_reply":failed,
            "awaited_work_finish":{"method":"awaited_work.finish","params":failure_finish}
        },
        "local":{"media_status_reply":local_status}
    });
    // Replace only random IDs; keep all other wire values, including summaries.
    let instance = opened["instance"].as_str().unwrap();
    assert_eq!(success_finish["instance"], instance);
    assert_eq!(failure_finish["instance"], instance);
    normalize_sample_ids(
        &mut samples,
        &[
            (id, "colliculus-00000000-0000-4000-8000-000000000001"),
            (denied_id, "colliculus-00000000-0000-4000-8000-000000000002"),
            (local_id, "colliculus-00000000-0000-4000-8000-000000000003"),
            (instance, "00000000-0000-4000-8000-000000000004"),
        ],
    );
    let actual = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/agent-media-tools-v2/exchanges.json");
    if std::env::var_os("COLLICULUS_REGENERATE_AGENT_MEDIA_TOOL_SAMPLES").as_deref()
        == Some("1".as_ref())
    {
        std::fs::write(&path, &actual).unwrap();
    }
    let expected = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        actual,
        expected,
        "{} drifted; see the fixture README",
        path.display()
    );
}

async fn sample_status(f: &Fixture, id: &str, status: &str) -> Value {
    let (error, reply) = f
        .head("media", json!({"action":"status","task_id":id}))
        .await;
    assert_eq!(error, None);
    assert_eq!(reply["task_id"], id);
    assert_eq!(reply["status"], status);
    reply
}

fn sample_finish(f: &Fixture, id: &str, outcome: &str) -> Value {
    let requests = f.fake.finished.lock().unwrap();
    let [finish] = requests.as_slice() else {
        panic!("expected one awaited-work finish")
    };
    assert_eq!(finish["key"], id);
    assert_eq!(finish["outcome"], outcome);
    finish.clone()
}

async fn finish_sample_image(f: &Fixture, jobs: &Jobs, task: &str) {
    let job: String = f
        .fake
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT id FROM jobs WHERE budget_request_id = ?1 AND status = 'queued'",
            [task],
            |row| row.get(0),
        )
        .expect("approved task did not queue its next child");
    let bytes = b"sample image data";
    let image = MediaValue::new(
        "image/png".into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
    .with_width(512)
    .with_height(512);
    jobs.finish(&job, Ok(JobOutput::Image(ImageOutput::new(vec![image]))))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn restart_delivers_the_paid_output_but_rechecks_price_and_privacy_before_the_next_send() {
    for raise_price in [false, true] {
        let mut f = Fixture::new(
            false,
            true,
            true,
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        );
        let jobs = f.attach_lane();
        let (_, reply) = f.image().await;
        let id = reply["task_id"].as_str().unwrap();
        f.tick(0).await;
        finish_sample_image(&f, &jobs, id).await;
        let mut config = Config::default();
        let expected = if raise_price {
            catalog::apply(
                &f.fake.store.lock().unwrap(),
                PROVIDER,
                MODEL,
                &CatalogAnswer {
                    trust_id: None,
                    resolved_at_ms: None,
                    value: CatalogValue::Entry(PriceEntry {
                        decommissioned: false,
                        wire_api: None,
                        price_states: Default::default(),
                        pricing: Pricing {
                            usd: [(
                                "rate.output_image.per_image".into(),
                                Rate {
                                    units: 126,
                                    exponent: 9,
                                    per: 1,
                                },
                            )]
                            .into(),
                            ..Pricing::default()
                        },
                    }),
                },
            )
            .unwrap();
            "price_changed"
        } else {
            use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};
            config.privacy.insert(
                Kind::Image,
                PrivacyRule::new(MediaPrivacy::LocalOnly, false),
            );
            "privacy_local_only"
        };
        f.attach_lane_with_config(config);
        f.handler
            .0
            .media_tools
            .get()
            .unwrap()
            .recover()
            .await
            .unwrap();
        f.tick(1).await;
        let row = sample_status(&f, id, "succeeded").await;
        assert_eq!(row["artifact_ids"], json!(["art_0000000000000001"]));
        assert_eq!(row["failed_count"], 1);
        assert!(sample_finish(&f, id, "done")["summary"]
            .as_str()
            .unwrap()
            .contains(expected));
        assert_eq!(
            f.events()
                .iter()
                .filter(|e| *e == "route.account_for")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_driver_notices_soon_that_the_computer_slept_or_that_its_clock_was_set_back() {
    const HOUR_MS: u64 = 3_600_000;
    for (now, due, then) in [
        // The computer slept past the due time, which no timer counts.
        (0, 3 * HOUR_MS, 3 * HOUR_MS),
        // The clock was three days ahead when the time was written.
        (72 * HOUR_MS, 72 * HOUR_MS + 5_000, 0),
    ] {
        let mut f = Fixture::new(true, false, false, vec![]);
        let _jobs = f.attach_lane();
        let state = Arc::get_mut(&mut f.handler.0).unwrap();
        state.services.clock = f.clock.clone();
        f.clock.0.store(now, Ordering::SeqCst);
        let (error, reply) = f.image().await;
        assert_eq!(error, None, "{reply}");
        f.fake
            .store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE media_tasks SET record=json_set(record,
                     '$.next_run_at_ms', ?1, '$.due_at_ms', ?1)",
                [due as i64],
            )
            .unwrap();
        let asked = || f.events().contains(&"route.select".to_owned());
        let watch = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!asked(), "it isn't due yet");
            f.clock.0.store(then, Ordering::SeqCst);
            while !asked() {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        // Without the look at the clock, the driver would sleep for hours.
        tokio::select! {
            result = f.handler.drive_media_tasks() => panic!("the driver ended: {result:?}"),
            _ = tokio::time::timeout(Duration::from_secs(120), watch) => {}
        }
        assert!(asked());
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_account_ends_the_image_or_waits_as_routing_says_and_takes_a_new_decision() {
    for (refusal, again) in [
        (json!({"code":"account_not_authorized"}), None),
        (
            json!({"code":"account_hold", "detail":{"until_ms":9_000}}),
            Some(9_000),
        ),
        // Routing has started again and doesn't know its earlier decisions.
        (json!({"code":"unknown_decision"}), Some(5_000)),
        // It comes too late for this task.
        (
            json!({"code":"account_hold", "detail":{"until_ms":HOLD_ENDS_MS}}),
            None,
        ),
    ] {
        let mut f = Fixture::new(
            false,
            true,
            true,
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        );
        let _jobs = f.attach_lane();
        let (error, reply) = f.image().await;
        assert_eq!(error, None, "{reply}");
        let task = reply["task_id"].as_str().unwrap();
        *f.fake.admission_refusal.lock().unwrap() = Some(refusal.clone());
        let selected = || {
            let events = f.events();
            events
                .iter()
                .filter(|event| *event == "route.select")
                .count()
        };
        f.tick(0).await;
        let Some(again) = again else {
            let ended = sample_status(&f, task, "failed").await;
            assert_eq!(ended["code"], refusal["code"]);
            assert_eq!(selected(), 2, "each of the two images was tried once");
            continue;
        };
        assert_eq!(f.handler.next_media_timer().unwrap(), Some(again));
        assert_eq!(selected(), 1);
        *f.fake.admission_refusal.lock().unwrap() = None;
        f.tick(again).await;
        assert_eq!(selected(), 2, "the refused decision isn't offered again");
        sample_status(&f, task, "running").await;
        assert_eq!(f.handler.next_media_timer().unwrap(), Some(again + 5_000));
    }
}

#[tokio::test(start_paused = true)]
async fn an_approved_task_waits_for_as_long_as_the_model_catalog_is_not_trusted() {
    use crate::catalog::fake::{trust, FIRST_TRUST_ID};
    use fusiform_protocol::catalog_trust::CatalogTrustState;
    for (withdrawn, declared) in [(true, true), (true, false), (false, false)] {
        let mut f = Fixture::new(
            false,
            true,
            true,
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        );
        let _jobs = f.attach_lane();
        let (error, reply) = f.image().await;
        assert_eq!(error, None, "{reply}");
        let task = reply["task_id"].as_str().unwrap();
        // The program starts while the catalog can't be used.
        if withdrawn {
            f.fake.trust.withdraw();
        } else {
            let unreadable = std::io::ErrorKind::PermissionDenied;
            f.fake.trust.set_file(Err(unreadable));
        }
        let engines = f.bindings.read().unwrap().clone();
        if !declared {
            f.bindings.write().unwrap().clear();
        }
        let _jobs = f.attach_lane();
        // Far longer than the engines need after a start.
        const LATER_MS: u64 = 3 * 3_600_000;
        for now in [0, LATER_MS] {
            f.tick(now).await;
            sample_status(&f, task, "running").await;
        }
        let verified = trust(CatalogTrustState::Verified, FIRST_TRUST_ID, 0);
        f.fake.trust.set_file(Ok(verified));
        // A look at the trust file is good for a second of real time, so a new
        // module instance takes the place of waiting for that. Its engines are
        // still missing for a moment.
        let _jobs = f.attach_lane();
        f.tick(LATER_MS + 5_000).await;
        sample_status(&f, task, "running").await;
        *f.bindings.write().unwrap() = engines;
        f.tick(LATER_MS + 10_000).await;
        assert!(f.events().contains(&"route.account_for".to_owned()));
    }
}

fn normalize_sample_ids(value: &mut Value, ids: &[(&str, &str)]) {
    match value {
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| normalize_sample_ids(value, ids)),
        Value::Object(values) => values
            .values_mut()
            .for_each(|value| normalize_sample_ids(value, ids)),
        Value::String(value) => {
            if let Some((_, stable)) = ids.iter().find(|(actual, _)| value == actual) {
                *value = (*stable).into();
            }
        }
        _ => {}
    }
}

#[tokio::test(start_paused = true)]
async fn first_verdicts_only_make_allowances_and_waiting_cards_visible() {
    for (verdict, expected, card) in [
        (Verdict::allow().into(), "accepted", None),
        (
            Verdict::allow_with_hold("first-hold", HOLD_ENDS_MS).into(),
            "accepted",
            None,
        ),
        (ask("budget-ask").into(), "waiting_approval", None),
        (
            filed(ask("budget-ask"), "el_ask"),
            "waiting_approval",
            Some("el_ask"),
        ),
        (
            filed(pending("budget-limit"), "el_limit"),
            "waiting_approval",
            Some("el_limit"),
        ),
        (
            Verdict::Refuse { limit: limit() }.into(),
            "spend_limit_reached",
            None,
        ),
        (
            Verdict::Refuse { limit: key_limit() }.into(),
            "key_limit_reached",
            None,
        ),
        (
            Verdict::Refuse {
                limit: limit().with_reason(RefuseReason::TotalsUnsynced),
            }
            .into(),
            "spend_totals_unsynced",
            None,
        ),
        (
            Verdict::Refuse {
                limit: limit().with_reason(RefuseReason::Other("tracker_paused".into())),
            }
            .into(),
            "spend_refused",
            None,
        ),
        (filed(declined(), "el_denied"), "declined", None),
        (Reply::Absent, "spend_check_unavailable", None),
        (Reply::Withheld, "spend_check_unavailable", None),
        (pending_without_card(), "spend_check_unavailable", None),
        (
            Reply::Wire(json!({"code":"unavailable","message":"owner lost"})),
            "spend_check_unavailable",
            None,
        ),
    ] {
        let mut replies = vec![verdict];
        if expected == "spend_check_unavailable" {
            replies.extend(std::iter::repeat_with(|| Reply::Absent).take(6));
        }
        let f = Fixture::new(false, true, true, replies);
        let (error, answer) = f.image().await;
        let mut events = vec![
            "catalog",
            "bind:prefrontal",
            "wake.describe",
            "bind:striatum",
            "role.describe",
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
            let (_, status) = f
                .head("media", json!({"action":"status","task_id":id}))
                .await;
            assert_eq!(status["status"], expected);
            assert_eq!(status.get("card_id").and_then(Value::as_str), card);
            assert_eq!(status["est_cost_nanos"], 250);
            assert_eq!(status["max_cost_nanos"], 250);
            assert_eq!(f.rows(), 1);
            assert_eq!(f.fake.requests.lock().unwrap()[0].request_id, id);
            events.extend(["bind:prefrontal", "awaited_work.sync", "awaited_work.open"]);
        } else {
            assert_eq!(error.as_deref(), Some(expected));
            assert_eq!(
                answer["retryable"],
                matches!(
                    expected,
                    "spend_check_unavailable" | "spend_totals_unsynced"
                )
            );
            assert_eq!(f.rows(), i64::from(expected == "spend_check_unavailable"));
            if expected == "spend_check_unavailable" {
                events.extend(std::iter::repeat_n("media.verdict", 6));
            }
            f.tick(86_400_000).await;
            assert_eq!(f.rows(), 0);
        }
        assert_eq!(f.events(), events);
    }
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_fonso_order_waits_before_opening_work_and_keeps_its_terms() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            Verdict::wait(250).into(),
            Verdict::wait(250).into(),
            Verdict::allow_with_hold("checked-hold", HOLD_ENDS_MS).into(),
        ],
    );
    let started = tokio::time::Instant::now();
    let mut order = Box::pin(f.image());
    tokio::select! {
        result = &mut order => panic!("expected a spending wait, got {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(300)) => {},
    }
    assert_eq!(f.fake.requests.lock().unwrap().len(), 2);
    assert!(f.fake.opened.lock().unwrap().is_empty());
    let (error, answer) = order.await;
    assert_eq!(started.elapsed(), Duration::from_millis(500));
    assert!(error.is_none(), "{answer}");
    assert_eq!(answer["status"], "accepted");
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request == &requests[0]));
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_fonso_order_refuses_at_thirty_seconds_then_releases_a_lost_hold() {
    let hold = "lost-allow-hold";
    let f = Fixture::new(
        false,
        true,
        true,
        (0..5)
            .map(|_| Verdict::wait(5_000).into())
            .chain([
                Reply::LostAllow(hold),
                Verdict::allow_with_hold(hold, HOLD_ENDS_MS).into(),
            ])
            .collect(),
    );
    let started = tokio::time::Instant::now();
    let (error, answer) = f.image().await;
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    assert_eq!(error.as_deref(), Some("spending_unsettled"));
    assert_eq!(answer["class"], "transient");
    assert_eq!(answer["retry_after_ms"], 5000);
    assert_eq!(answer["retryable"], true);
    assert_eq!(f.rows(), 1);
    assert!(f.fake.opened.lock().unwrap().is_empty());
    let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
    assert_eq!(record(&f.fake.store, &id).unwrap()["status"], "unresolved");
    assert!(f.events().contains(&format!("placed:{hold}")));
    assert!(!f.events().contains(&format!("release:{hold}")));
    f.tick(30_000).await;
    assert_eq!(f.rows(), 0);
    assert!(f.events().contains(&format!("release:{hold}")));
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    assert!(requests.iter().all(|request| request == &requests[0]));
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_fonso_order_keeps_an_outage_deadline_when_the_owner_leaves() {
    let mut replies = (0..6).map(|_| Reply::Absent).collect::<Vec<_>>();
    replies.push(Verdict::wait(250).into());
    let f = Fixture::new(false, true, true, replies);
    let started = tokio::time::Instant::now();
    let mut order = Box::pin(f.image());
    tokio::select! {
        result = &mut order => panic!("expected a spending wait, got {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(45_100)) => {},
    }
    assert_eq!(f.fake.requests.lock().unwrap().len(), 7);
    f.fake.tracker_absent.store(true, Ordering::SeqCst);
    let (error, _) = order.await;
    assert_eq!(error.as_deref(), Some("spending_unsettled"));
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    assert_eq!(f.rows(), 1);
    assert!(f.fake.opened.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_fonso_order_timer_keeps_the_open_card_until_a_readable_verdict() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("fixture-card"), "el_fixture"),
            Verdict::wait(250).into(),
            Verdict::wait(250).into(),
            Verdict::allow_with_hold("checked-hold", HOLD_ENDS_MS).into(),
        ],
    );
    let (error, reply) = f.image().await;
    assert!(error.is_none(), "{reply}");
    let id = reply["task_id"].as_str().unwrap();
    for (count, tick) in [(2, 5_000), (3, 35_000)] {
        f.tick(tick).await;
        let row = record(&f.fake.store, id).unwrap();
        assert_eq!(row["status"], "waiting_approval");
        assert_eq!(row["card_id"], "el_fixture");
        assert_eq!(f.fake.requests.lock().unwrap().len(), count);
        assert!(f.fake.progress.lock().unwrap().is_empty());
    }
    f.tick(65_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["status"], "running");
    assert_eq!(row["hold_id"], "checked-hold");
    assert!(row["card_id"].is_null());
    assert_eq!(f.fake.opened.lock().unwrap().len(), 1);
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|request| request == &requests[0]));
}

#[tokio::test(start_paused = true)]
async fn lost_first_allow_is_replayed_with_identical_facts_and_released() {
    let f = Fixture::new(
        false,
        true,
        true,
        silence_then(Verdict::allow_with_hold("replayed-hold", HOLD_ENDS_MS).into()),
    );
    assert_eq!(
        f.image().await.0.as_deref(),
        Some("spend_check_unavailable")
    );
    let task_id = f.fake.requests.lock().unwrap()[0].request_id.clone();
    assert_eq!(
        f.head("media", json!({"action":"status","task_id":task_id}))
            .await
            .0
            .as_deref(),
        Some("task_not_found")
    );
    f.tick(29_999).await;
    assert_eq!(f.fake.requests.lock().unwrap().len(), 7);
    f.tick(30_000).await;
    assert_eq!(f.rows(), 0);
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 8);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert!(f.events().contains(&"release:replayed-hold".to_owned()));
    assert!(f.fake.opened.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn lost_first_ask_is_replayed_once_without_opening_work_or_releasing() {
    let f = Fixture::new(false, true, true, silence_then(ask("replayed-card").into()));
    assert_eq!(
        f.image().await.0.as_deref(),
        Some("spend_check_unavailable")
    );
    f.tick(30_000).await;
    f.tick(60_000).await;
    assert_eq!(f.rows(), 0);
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 8);
    assert!(requests.iter().all(|request| request == &requests[0]));
    assert!(!f.events().iter().any(|e| e.starts_with("release:")));
    assert!(f.fake.opened.lock().unwrap().is_empty());
}

fn silence_then(reply: Reply) -> Vec<Reply> {
    std::iter::repeat_with(|| Reply::Absent)
        .take(7)
        .chain([reply])
        .collect()
}

#[tokio::test(start_paused = true)]
async fn timed_out_release_retries_until_an_acknowledgement_even_after_item_cancel() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![Verdict::allow_with_hold("retry-hold", HOLD_ENDS_MS).into()],
    );
    let (_, reply) = f.image().await;
    let id = reply["task_id"].as_str().unwrap();
    f.fake.release_timeout.store(true, Ordering::SeqCst);
    let (error, _) = f
        .head("media", json!({"action":"cancel","task_id":id}))
        .await;
    assert_eq!(error, None);
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["effect_acknowledged"], true);
    assert_eq!(row["release_sent"], false);
    assert!(row["settled_at_ms"].is_null());
    f.tick(29_999).await;
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| *e == "release:retry-hold")
            .count(),
        1
    );
    f.tick(30_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["release_sent"], true);
    assert_eq!(row["settled_at_ms"], 30_000);
    f.tick(60_000).await;
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| *e == "release:retry-hold")
            .count(),
        2
    );
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| *e == "awaited_work.cancel")
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn aborted_open_retries_cancel_without_restart() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![filed(ask("budget-handoff"), "el_handoff")],
    );
    f.fake.open_failure.store(2, Ordering::SeqCst);
    f.fake.cancel_failure.store(true, Ordering::SeqCst);
    assert_eq!(f.image().await.0.as_deref(), Some("task_unavailable"));
    assert_eq!(f.rows(), 1);
    f.tick(29_999).await;
    assert_eq!(f.rows(), 1);
    f.tick(30_000).await;
    assert_eq!(f.rows(), 0);
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| *e == "awaited_work.cancel")
            .count(),
        2
    );
    assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn checking_row_left_by_a_failed_save_reconciles_without_restart() {
    let allow = Verdict::allow_with_hold("saved-by-tracker", HOLD_ENDS_MS);
    let f = Fixture::new(false, true, true, vec![allow.clone().into(), allow.into()]);
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(
            "CREATE TEMP TRIGGER fail_admission_save BEFORE UPDATE ON media_tasks
         BEGIN SELECT RAISE(FAIL, 'fixture failed save'); END;",
        )
        .unwrap();
    assert_eq!(f.image().await.0.as_deref(), Some("task_unavailable"));
    let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
    assert_eq!(record(&f.fake.store, &id).unwrap()["status"], "checking");
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch("DROP TRIGGER fail_admission_save")
        .unwrap();
    f.tick(30_000).await;
    assert_eq!(f.rows(), 0);
    assert_eq!(f.fake.requests.lock().unwrap().len(), 2);
    assert!(f.events().contains(&"release:saved-by-tracker".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn one_permanent_step_failure_does_not_prevent_the_next_reask() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            ask("first").into(),
            ask("second").into(),
            filed(ask("still-waiting"), "el_still_waiting"),
        ],
    );
    f.image().await;
    f.image().await;
    let mut ids: Vec<_> = f
        .fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.request_id.clone())
        .collect();
    ids.sort();
    let [bad, other] = ids.as_slice() else {
        panic!("expected two tasks");
    };
    f.fake.store.lock().unwrap().connection().execute(
        "UPDATE media_tasks SET record = json_remove(record, '$.verdict_request') WHERE id = ?1", [bad],
    ).unwrap();
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "INSERT INTO media_tasks (id, revision, record) VALUES ('unreadable-task', 0, '{')",
            [],
        )
        .unwrap();
    assert_eq!(f.handler.next_media_timer().unwrap(), Some(5_000));
    f.tick(5_000).await;
    assert_eq!(record(&f.fake.store, bad).unwrap()["status"], "failed");
    assert_eq!(
        record(&f.fake.store, bad).unwrap()["code"],
        "input_unavailable"
    );
    assert_eq!(
        record(&f.fake.store, other).unwrap()["card_id"],
        "el_still_waiting"
    );
    assert_eq!(f.fake.requests.lock().unwrap()[2].request_id, *other);
}

#[tokio::test(start_paused = true)]
async fn approval_reasks_keep_the_same_facts_and_schedule_until_the_owner_answers() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            ask("budget-initial").into(),
            filed(ask("budget-initial"), "el_first"),
            filed(pending("budget-second"), "el_second"),
            filed(pending("budget-second"), "el_second"),
            pending("budget-third").into(),
            filed(pending("budget-third"), "el_third"),
            Reply::Absent,
            pending_without_card(),
            Reply::Withheld,
            Verdict::allow_with_hold("approved-hold", HOLD_ENDS_MS).into(),
        ],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None);
    let id = reply["task_id"].as_str().unwrap();
    assert!(reply.get("card_id").is_none());
    {
        let opened = f.fake.opened.lock().unwrap();
        assert_eq!(opened.len(), 1);
        assert!(opened[0].get("card_id").is_none());
    }
    for (index, (now, card, progress_count)) in [
        (5_000, Some("el_first"), 1),
        (35_000, Some("el_second"), 2),
        (65_000, Some("el_second"), 2),
        (95_000, None, 3),
        (125_000, Some("el_third"), 4),
        (155_000, Some("el_third"), 4),
        (185_000, Some("el_third"), 5),
        (215_000, Some("el_third"), 5),
    ]
    .into_iter()
    .enumerate()
    {
        f.tick(now - 1).await;
        assert_eq!(f.fake.requests.lock().unwrap().len(), index + 1);
        f.tick(now).await;
        assert_eq!(f.fake.requests.lock().unwrap().len(), index + 2);
        let (_, row) = f
            .head("media", json!({"action":"status","task_id":id}))
            .await;
        assert_eq!(row["status"], "waiting_approval");
        assert_eq!(row.get("card_id"), card.map(|id| json!(id)).as_ref());
        assert_eq!(f.fake.progress.lock().unwrap().len(), progress_count);
    }
    f.tick(244_999).await;
    assert_eq!(f.fake.requests.lock().unwrap().len(), 9);
    f.tick(245_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["status"], "running");
    assert_eq!(row["hold_id"], "approved-hold");
    assert_eq!(row["hold_expires_at_ms"], HOLD_ENDS_MS);
    assert!(row["card_id"].is_null());
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(requests.len(), 10);
    let first = serde_json::to_vec(&requests[0]).unwrap();
    assert!(requests
        .iter()
        .all(|request| serde_json::to_vec(request).unwrap() == first));
    let progress = f.fake.progress.lock().unwrap();
    // Both an unfiled replacement and an approval remove the item's link.
    assert_eq!(
        progress
            .iter()
            .map(|p| p.get("card_id"))
            .collect::<Vec<_>>(),
        [
            Some(&json!("el_first")),
            Some(&json!("el_second")),
            None,
            Some(&json!("el_third")),
            Some(&json!("el_third")),
            None
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_waiting_order_goes_ahead_when_the_spending_tracker_is_removed() {
    let waiting = filed(ask("fixture-card"), "el_fixture");
    let f = Fixture::new(false, true, true, vec![waiting]);
    let (error, reply) = f.image().await;
    assert_eq!(error, None, "{reply}");
    assert_eq!(reply["status"], "waiting_approval");
    assert_eq!(reply["card_id"], "el_fixture");
    let id = reply["task_id"].as_str().unwrap();
    f.fake.tracker_absent.store(true, Ordering::SeqCst);
    f.tick(5_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["status"], "running");
    assert!(row["hold_id"].is_null() && row["card_id"].is_null());
    assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
    // Nobody approved it, so the chat doesn't hear that somebody did.
    let progress = f.fake.progress.lock().unwrap();
    assert!(progress[0].to_string().contains("\"Making it now.\""));
}

const TRACKER_OFF: &str = "Waiting for Spending Tracker. It's switched off: switch it on, or remove it, and this goes on.";
const TRACKER_SILENT: &str =
    "Waiting for Spending Tracker, which isn't answering. This goes on when it does.";

async fn task_status(f: &Fixture, id: &str) -> Value {
    let (error, status) = f
        .head("media", json!({"action":"status","task_id":id}))
        .await;
    assert_eq!(error, None, "{status}");
    status
}

fn assert_waiting_status(status: &Value, message: Option<&str>) {
    assert_eq!(status["status"], "waiting_approval");
    assert_eq!(status["card_id"], "el_fixture");
    assert!(status.get("code").is_none());
    assert_eq!(
        status.get("message"),
        message.map(|text| json!(text)).as_ref()
    );
    assert_eq!(
        status.get("waiting_for"),
        message.map(|_| json!("spending_tracker")).as_ref()
    );
}

fn assert_progress(f: &Fixture, id: &str, expected: &[(&str, Option<&str>)]) {
    let sent = f.fake.progress.lock().unwrap();
    assert_eq!(sent.len(), expected.len(), "{sent:?}");
    for (progress, (text, card)) in sent.iter().zip(expected) {
        assert_eq!(progress["key"], id);
        assert_eq!(progress["text"], *text);
        assert_eq!(progress.get("card_id"), card.map(|id| json!(id)).as_ref());
    }
}

async fn assert_tracker_health(f: &Fixture, count: usize) {
    // The fixture doesn't run daemon startup; check the ready module's health.
    f.handler.0.ready.store(true, Ordering::Release);
    let health = f.handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    let detail = health.detail.unwrap();
    if count == 0 {
        assert!(!detail.contains("orders_waiting_for_tracker"), "{detail}");
        assert_ne!(
            health.summary.as_deref(),
            Some("Waiting for Spending Tracker")
        );
    } else {
        let expected = format!("orders_waiting_for_tracker {count}");
        assert!(detail.split("; ").any(|part| part == expected), "{detail}");
        assert_eq!(
            health.summary.as_deref(),
            Some("Waiting for Spending Tracker")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn switched_off_tracker_is_announced_at_once_and_approval_goes_on_after_restart() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::switched_off_tracker_is_announced_at_once_and_approval_goes_on_after_restart",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let mut f = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("fixture-card"), "el_fixture"),
            Verdict::allow_with_hold("checked-hold", HOLD_ENDS_MS).into(),
        ],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None, "{reply}");
    let id = reply["task_id"].as_str().unwrap();
    assert_waiting_status(&task_status(&f, id).await, None);
    assert_tracker_health(&f, 0).await;

    f.fake.tracker_disabled.store(true, Ordering::SeqCst);
    f.tick(4_999).await;
    assert_progress(&f, id, &[]);
    f.tick(5_000).await;
    let notice = (TRACKER_OFF, Some("el_fixture"));
    assert_progress(&f, id, &[notice]);
    assert_waiting_status(&task_status(&f, id).await, Some(TRACKER_OFF));
    assert_tracker_health(&f, 1).await;

    f.budget = Budget::new(f.fake.clone()).with_keys(f.fake.clone());
    f.handler = f.handler_for(Config::default());
    f.handler
        .0
        .media_tools
        .get()
        .unwrap()
        .recover()
        .await
        .unwrap();
    assert_tracker_health(&f, 1).await;
    f.tick(35_000).await;
    assert_progress(&f, id, &[notice]);
    assert_waiting_status(&task_status(&f, id).await, Some(TRACKER_OFF));

    f.fake.tracker_disabled.store(false, Ordering::SeqCst);
    f.tick(65_000).await;
    let status = task_status(&f, id).await;
    assert_eq!(status["status"], "running");
    for key in ["code", "message", "waiting_for", "card_id"] {
        assert!(status.get(key).is_none(), "{status}");
    }
    assert_progress(&f, id, &[notice, ("Approved. Making it now.", None)]);
    assert_tracker_health(&f, 0).await;

    let events = capture.0.lock().unwrap();
    let notices: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.get("message").map(String::as_str),
                Some(
                    "media order waiting for Spending Tracker"
                        | "media order no longer waiting for Spending Tracker"
                )
            )
        })
        .collect();
    assert_eq!(notices.len(), 2, "{notices:?}");
    for (event, level) in notices.into_iter().zip(["WARN", "INFO"]) {
        assert_eq!(event["task_id"], id);
        assert_eq!(event["reason"], "switched_off");
        assert_eq!(event["level"], level);
    }
}

#[tokio::test]
async fn health_counts_the_orders_that_are_still_open() {
    let f = Fixture::new(false, true, true, vec![ask("budget-open").into()]);
    let says = async |open: usize| {
        let detail = f.handler.health().await.detail.unwrap();
        let expected = format!("; media orders open {open}");
        assert!(detail.contains(&expected), "{detail}");
    };
    says(0).await;
    let (error, reply) = f.image().await;
    assert_eq!(error, None);
    says(1).await;
    let (error, _) = f
        .head(
            "media",
            json!({"action":"cancel","task_id":reply["task_id"]}),
        )
        .await;
    assert_eq!(error, None);
    says(0).await;
}

#[tokio::test(start_paused = true)]
async fn tracker_silence_needs_two_unanswered_reasks_and_clears_on_a_readable_verdict() {
    let unchanged = || filed(pending("fixture-card"), "el_fixture");
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("fixture-card"), "el_fixture"),
            Reply::Absent,
            Verdict::wait(250).into(),
            Reply::Absent,
            Reply::Withheld,
            Reply::Absent,
            unchanged(),
            unchanged(),
        ],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None, "{reply}");
    let id = reply["task_id"].as_str().unwrap();
    for now in [5_000, 35_000, 65_000] {
        f.tick(now).await;
        assert_progress(&f, id, &[]);
        assert_waiting_status(&task_status(&f, id).await, None);
        assert_tracker_health(&f, 0).await;
    }
    let notice = (TRACKER_SILENT, Some("el_fixture"));
    for now in [95_000, 125_000] {
        f.tick(now).await;
        assert_progress(&f, id, &[notice]);
        assert_waiting_status(&task_status(&f, id).await, Some(TRACKER_SILENT));
        assert_tracker_health(&f, 1).await;
    }
    for now in [155_000, 185_000] {
        f.tick(now).await;
        assert_progress(
            &f,
            id,
            &[notice, ("Waiting for media approval.", Some("el_fixture"))],
        );
        assert_waiting_status(&task_status(&f, id).await, None);
        assert_tracker_health(&f, 0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_tracker_that_stays_silent_after_switch_on_is_reported_then_a_decline_ends_the_order() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("fixture-card"), "el_fixture"),
            Reply::Absent,
            Reply::Absent,
            declined().into(),
        ],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None, "{reply}");
    let id = reply["task_id"].as_str().unwrap();
    f.fake.tracker_disabled.store(true, Ordering::SeqCst);
    f.tick(5_000).await;
    f.fake.tracker_disabled.store(false, Ordering::SeqCst);
    f.tick(35_000).await;
    let off = (TRACKER_OFF, Some("el_fixture"));
    assert_progress(&f, id, &[off]);
    assert_waiting_status(&task_status(&f, id).await, Some(TRACKER_OFF));
    f.tick(65_000).await;
    let silent = (TRACKER_SILENT, Some("el_fixture"));
    assert_progress(&f, id, &[off, silent]);
    assert_waiting_status(&task_status(&f, id).await, Some(TRACKER_SILENT));
    f.tick(95_000).await;
    let status = task_status(&f, id).await;
    assert_eq!(status["status"], "failed");
    assert_eq!(status["code"], "declined");
    assert!(status.get("waiting_for").is_none());
    assert_progress(&f, id, &[off, silent]);
    assert_tracker_health(&f, 0).await;
}

#[tokio::test(start_paused = true)]
async fn an_unknown_tracker_wait_state_does_not_make_an_order_unreadable() {
    let mut f = Fixture::new(
        false,
        true,
        true,
        vec![filed(ask("fixture-card"), "el_fixture")],
    );
    let (error, reply) = f.image().await;
    assert_eq!(error, None, "{reply}");
    let id = reply["task_id"].as_str().unwrap();
    let row = record(&f.fake.store, id).unwrap();
    assert!(row.get("tracker_wait").is_none(), "{row}");
    assert_eq!(f.fake.store.lock().unwrap().connection().execute(
        "UPDATE media_tasks SET record = json_set(record, '$.tracker_wait', 'future_state') WHERE id = ?1",
        [id],
    ).unwrap(), 1);
    f.handler = f.handler_for(Config::default());
    assert_waiting_status(&task_status(&f, id).await, None);
    assert_tracker_health(&f, 0).await;
}

#[tokio::test]
async fn a_switched_off_engine_is_refused_by_name_and_not_listed() {
    let f = Fixture::new(false, true, true, vec![]);
    let off = format!(
        "INSERT INTO engine_trials(provider,model,unreadable_in,off_until)
         VALUES ('{PROVIDER}','{MODEL}','{}',unixepoch()+60)",
        env!("CARGO_PKG_VERSION")
    );
    {
        let store = f.fake.store.lock().unwrap();
        store.connection().execute_batch(&off).unwrap();
    }
    let (error, _) = f.image().await;
    assert_eq!(error.as_deref(), Some("engine_switched_off"));
    assert_eq!(f.rows(), 0);
    let (error, listed) = f
        .head("media", json!({"action":"models","kind":"image"}))
        .await;
    assert_eq!(error, None);
    assert_eq!(listed["models"], json!([]));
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
        let (_, row) = f
            .head("media", json!({"action":"status","task_id":id}))
            .await;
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
async fn budget_owner_swap_order_keeps_its_approval_owner_after_restart() {
    let first = || filed(pending("budget-card"), "el_original");
    let mut f = Fixture::new(false, true, true, vec![first(), first()]);
    *f.fake.budget_owner.lock().unwrap() = "original-tracker";
    let (error, answer) = f.image().await;
    assert_eq!(error, None);
    assert_eq!(answer["status"], "waiting_approval");
    let id = answer["task_id"].as_str().unwrap();
    assert_eq!(
        record(&f.fake.store, id).unwrap()["approval_owner"],
        "original-tracker"
    );

    f.budget = Budget::new(f.fake.clone()).with_keys(f.fake.clone());
    f.handler = f.handler_for(Config::default());
    f.handler
        .0
        .media_tools
        .get()
        .unwrap()
        .recover()
        .await
        .unwrap();
    f.tick(5_000).await;
    assert_eq!(f.fake.requests.lock().unwrap().len(), 2);
    assert_eq!(
        record(&f.fake.store, id).unwrap()["status"],
        "waiting_approval"
    );

    f.fake.tracker_silent.store(true, Ordering::SeqCst);
    f.tick(35_000).await;
    assert_eq!(
        record(&f.fake.store, id).unwrap()["status"],
        "waiting_approval"
    );

    *f.fake.budget_owner.lock().unwrap() = "replacement-tracker";
    f.fake.tracker_silent.store(false, Ordering::SeqCst);
    f.tick(65_000).await;
    f.tick(95_000).await;
    let row = record(&f.fake.store, id).unwrap();
    assert_eq!(row["status"], "failed");
    assert_eq!(row["code"], "spend_check_unavailable");
    assert_eq!(
        row["withdraw_card"], false,
        "nothing remains to withdraw at the new owner"
    );
    assert_eq!(f.fake.requests.lock().unwrap().len(), 2);
    assert!(!f
        .events()
        .iter()
        .any(|event| event.starts_with("withdraw:")));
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
                let (code, answer) = f
                    .head("media", json!({"action":"cancel","task_id":id}))
                    .await;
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
        assert_eq!(row["hold_id"], "late-hold");
        assert_eq!(row["release_sent"], true);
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
                Verdict::allow_with_hold("handoff-hold", HOLD_ENDS_MS).into()
            } else {
                filed(ask("budget-handoff"), "el_handoff")
            };
            let f = Fixture::new(false, true, true, vec![verdict]);
            f.fake.open_failure.store(failure, Ordering::SeqCst);
            let (code, detail) = f.image().await;
            assert_eq!(code.as_deref(), Some("task_unavailable"));
            assert_eq!(detail["retryable"], true);
            let mut expected = vec![
                "catalog",
                "bind:prefrontal",
                "wake.describe",
                "bind:striatum",
                "role.describe",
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
            let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
            let withdraw = format!("withdraw:{id}");
            if !allow {
                expected.push(&withdraw);
            }
            assert_eq!(f.events(), expected);
            let (code, _) = f
                .head("media", json!({"action":"status","task_id":id}))
                .await;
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
async fn a_verdict_may_take_as_long_as_filing_its_card() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![Reply::Late(ask("budget-late"), "el_late")],
    );
    let (code, answer) = f.image().await;
    assert_eq!(code, None);
    assert_eq!(answer["status"], "waiting_approval");
    assert_eq!(answer["card_id"], "el_late");
}

#[tokio::test(start_paused = true)]
async fn a_card_filed_for_an_abandoned_request_is_taken_back() {
    let f = Fixture::new(
        false,
        true,
        true,
        silence_then(filed(ask("budget-abandoned"), "el_abandoned")),
    );
    let (code, _) = f.image().await;
    assert_eq!(code.as_deref(), Some("spend_check_unavailable"));
    // The refusal itself must wake the timer loop, or this row waits for the
    // next request.
    tokio::time::timeout(
        Duration::from_millis(1),
        f.handler.0.media_changed.notified(),
    )
    .await
    .unwrap();
    let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
    f.fake.withdraw_failure.store(true, Ordering::SeqCst);
    f.tick(30_000).await;
    assert_eq!(f.rows(), 1, "a lost withdrawal is asked again");
    f.tick(60_000).await;
    assert_eq!(f.rows(), 0);
    let withdraw = format!("withdraw:{id}");
    assert_eq!(f.events().iter().filter(|e| **e == withdraw).count(), 2);
    assert!(!f.events().contains(&"awaited_work.open".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_waiting_task_takes_its_card_back_once() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![filed(ask("budget-cancel"), "el_cancel")],
    );
    let (_, answer) = f.image().await;
    let id = answer["task_id"].as_str().unwrap();
    let (code, answer) = f
        .head("media", json!({"action":"cancel","task_id":id}))
        .await;
    assert_eq!(code, None);
    assert_eq!(answer["status"], "cancelled");
    f.tick(60_000).await;
    let withdraw = format!("withdraw:{id}");
    assert_eq!(f.events().iter().filter(|e| **e == withdraw).count(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_item_acknowledgement_is_the_visibility_barrier_and_card_tag_is_optional() {
    let f = Fixture::new(
        false,
        true,
        true,
        vec![
            filed(ask("budget-display"), "el_display"),
            filed(ask("budget-next"), "el_next"),
        ],
    );
    f.fake.without_card_tag.store(true, Ordering::SeqCst);
    f.fake.block_open.store(true, Ordering::SeqCst);
    let observe = async {
        f.fake.entered.notified().await;
        let id = f.fake.requests.lock().unwrap()[0].request_id.clone();
        assert_eq!(
            f.head("media", json!({"action":"status","task_id":id}))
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
    assert_eq!(reply["card_id"], "el_display");
    f.tick(5_000).await;
    let id = reply["task_id"].as_str().unwrap();
    let waiting = sample_status(&f, id, "waiting_approval").await;
    assert_eq!(waiting["card_id"], "el_next");
    let progress = f.fake.progress.lock().unwrap();
    assert_eq!(progress.len(), 1);
    assert!(progress[0].get("card_id").is_none());
}

#[tokio::test]
async fn a_program_starts_a_task_that_belongs_to_the_chat_that_ran_it() {
    let f = Fixture::new(false, true, true, vec![Verdict::allow().into()]);
    let (code, reply) = f
        .call(Some(program("first-run")), "media", image_args())
        .await;
    assert_eq!(code, None);
    assert_eq!(reply["status"], "accepted");
    // The fake asserts that every peer route opens under the chat's scope and
    // that the spend check names the chat's project.
    assert_eq!(
        f.events(),
        [
            "scope.describe",
            "catalog",
            "bind:prefrontal",
            "wake.describe",
            "bind:striatum",
            "role.describe",
            "route.media_choices",
            "media.verdict",
            "bind:prefrontal",
            "awaited_work.sync",
            "awaited_work.open",
        ]
    );
    // Another program, and the chat itself, see the same task.
    let status = json!({"action":"status","task_id":reply["task_id"]});
    for scope in [program("later-run"), stamp("fixture-alfonso", false)] {
        let (code, answer) = f.call(Some(scope), "media", status.clone()).await;
        assert_eq!(code, None);
        assert_eq!(answer["status"], "accepted");
    }
}

#[tokio::test]
async fn a_program_spends_nothing_when_its_chat_cannot_be_identified() {
    let f = Fixture::new(false, true, true, vec![]);
    f.fake.head_unreadable.store(true, Ordering::SeqCst);
    let (code, _) = f.call(Some(program("run")), "media", image_args()).await;
    assert_eq!(code.as_deref(), Some("route_unavailable"));
    assert_eq!(f.events(), ["scope.describe"]);

    let mut orphan = program("run");
    orphan.parent = None;
    let mut foreign = program("run");
    foreign.parent.as_mut().unwrap().owner = Principal::Direct;
    for scope in [orphan, foreign] {
        let (code, _) = f.call(Some(scope), "media", image_args()).await;
        assert_eq!(code.as_deref(), Some("route_unavailable"));
    }
    assert_eq!(f.events(), ["scope.describe"]);
    assert_eq!(f.rows(), 0);
}

#[tokio::test]
async fn the_model_list_prices_account_providers_and_skips_engines_of_other_modules() {
    // Routing lists an engine by the provider its key is declared under, which
    // for OpenAI differs from the provider the catalog prices it under.
    let f = Fixture::for_engine(
        Engine::new(
            Kind::Image,
            "openai".into(),
            "gpt-image-2.6-flare".into(),
            false,
            vec!["image/png".into()],
            LatencyClass::Interactive,
        )
        .with_sizes(vec!["1024x1024".into()]),
        true,
        Some((
            "rate.output_image",
            Rate {
                units: 7,
                exponent: 9,
                per: 1,
            },
        )),
        vec![ask("budget-first").into(), ask("budget-second").into()],
    );
    f.bindings.write().unwrap()[0].account_provider = "openai-platform".into();
    *f.fake.choices.lock().unwrap() = Some(vec![
        MediaEngineChoice::new("local", "another-module", true, MediaBilling::Free),
        MediaEngineChoice::new(
            "openai-platform",
            "gpt-image-2.6-flare",
            false,
            MediaBilling::PerUse,
        ),
    ]);
    let (code, answer) = f
        .head("media", json!({"action":"models","kind":"image"}))
        .await;
    assert_eq!(code, None);
    let [model] = answer["models"].as_array().unwrap().as_slice() else {
        panic!("expected only this module's engine: {answer}")
    };
    assert_eq!(model["provider"], "openai-platform");
    assert_eq!(model["typical_output"]["size"], "1024x1024");
    assert_eq!(model["prices"]["rate.output_image"]["units"], 7);
    assert_eq!(model["est_cost_nanos"], 11_648);
    assert!(answer.get("unusable_keys").is_none());

    for named in ["openai", "openai-platform"] {
        let (code, order) = f
            .head(
                "media",
                json!({"action":"generate","kind":"image","provider":named,
                    "model":"gpt-image-2.6-flare","prompt":PROMPT,"size":"1024x1024"}),
            )
            .await;
        assert_eq!(code, None, "{named}: {order}");
        let task = record(&f.fake.store, order["task_id"].as_str().unwrap()).unwrap();
        assert_eq!(task["provider"], "openai-platform", "{named}");
    }
    let (code, _) = f
        .head(
            "media",
            json!({"action":"generate","kind":"image","provider":"azure",
                "model":"gpt-image-2.6-flare","prompt":PROMPT,"size":"1024x1024"}),
        )
        .await;
    assert_eq!(code.as_deref(), Some("engine_unavailable"));
}

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn media_models_list_only_unusable_providers_for_the_requested_kind() {
    let mut f = Fixture::new(false, true, true, vec![]);
    for (provider, model, kind) in [
        ("openai", "fixture-image-a", Kind::Image),
        ("openai", "fixture-image-b", Kind::Image),
        ("image-provider", "fixture-image-c", Kind::Image),
        ("speech-provider", "fixture-speech", Kind::Synthesize),
        ("absent-provider", "fixture-image-d", Kind::Image),
    ] {
        let mut engine = f.fake.engine.clone();
        engine.provider = provider.into();
        engine.model = model.into();
        engine.kind = kind;
        f.known_engines.push(engine);
    }
    f.handler = f.handler_for(Config::default());
    refresh_inventory(
        &f,
        vec![
            listed_provider(PROVIDER, &[PROVIDER], true),
            listed_provider("openai", &["openai", "openai-platform"], false),
            listed_provider("speech-provider", &["speech-provider"], false),
            listed_provider("image-provider", &["image-account"], false),
            listed_provider("other-provider", &["other-provider"], false),
        ],
    )
    .await;
    let (code, answer) = f
        .head("media", json!({"action":"models","kind":"image"}))
        .await;
    assert_eq!(code, None);
    let [model] = answer["models"].as_array().unwrap().as_slice() else {
        panic!("expected one listed model");
    };
    assert_eq!(model["provider"], PROVIDER);
    assert_eq!(
        answer["unusable_keys"],
        json!(["image-account", "openai-platform"])
    );
}

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn media_generate_names_credentials_only_for_a_known_engine_and_known_inventory() {
    let f = Fixture::new(false, true, false, vec![]);
    f.bindings.write().unwrap().clear();
    *f.fake.choices.lock().unwrap() = Some(vec![]);

    assert_eq!(f.image().await.0.as_deref(), Some("engine_unavailable"));
    refresh_inventory(&f, vec![]).await;
    assert_eq!(f.image().await.0.as_deref(), Some("credential_invalid"));
    let mut unknown_model = image_args();
    unknown_model["model"] = json!("unknown-model");
    assert_eq!(
        f.head("media", unknown_model).await.0.as_deref(),
        Some("engine_unavailable")
    );

    refresh_inventory(
        &f,
        vec![listed_provider(PROVIDER, &["fixture-account"], false)],
    )
    .await;
    let mut alias = image_args();
    alias["provider"] = json!("fixture-account");
    assert_eq!(
        f.head("media", alias).await.0.as_deref(),
        Some("credential_invalid")
    );
    let mut unknown_provider = image_args();
    unknown_provider["provider"] = json!("unknown-provider");
    assert_eq!(
        f.head("media", unknown_provider).await.0.as_deref(),
        Some("engine_unavailable")
    );

    refresh_inventory(&f, vec![listed_provider(PROVIDER, &[PROVIDER], true)]).await;
    assert_eq!(f.image().await.0.as_deref(), Some("engine_unavailable"));
    assert_eq!(f.rows(), 0);
    assert!(!f.events().contains(&"media.verdict".to_owned()));
}

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn media_generate_preserves_catalog_and_switch_refusals_with_no_usable_key() {
    for (withdrawn, expected) in [(true, "catalog_withdrawn"), (false, "catalog_unchecked")] {
        let f = Fixture::new(false, true, true, vec![]);
        f.bindings.write().unwrap().clear();
        *f.fake.choices.lock().unwrap() = Some(vec![]);
        refresh_inventory(&f, vec![]).await;
        if withdrawn {
            f.fake.trust.withdraw();
        } else {
            f.fake
                .trust
                .set_file(Err(std::io::ErrorKind::PermissionDenied));
        }
        assert_eq!(f.image().await.0.as_deref(), Some(expected));
    }
    let f = Fixture::new(false, true, true, vec![]);
    f.bindings.write().unwrap().clear();
    *f.fake.choices.lock().unwrap() = Some(vec![]);
    refresh_inventory(&f, vec![]).await;
    let off = format!(
        "INSERT INTO engine_trials(provider,model,unreadable_in,off_until)
         VALUES ('{PROVIDER}','{MODEL}','{}',unixepoch()+60)",
        env!("CARGO_PKG_VERSION")
    );
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(&off)
        .unwrap();
    assert_eq!(f.image().await.0.as_deref(), Some("engine_switched_off"));
}

#[tokio::test]
async fn routing_without_media_choices_is_not_asked_for_them() {
    let f = Fixture::new(false, true, true, vec![]);
    f.fake.without_choices.store(true, Ordering::SeqCst);
    let (code, _) = f
        .head("media", json!({"action":"models","kind":"image"}))
        .await;
    assert_eq!(code.as_deref(), Some("route_unavailable"));
    assert_eq!(f.events(), ["catalog", "bind:striatum", "role.describe"]);
}

#[tokio::test(start_paused = true)]
async fn a_passing_refusal_to_list_engines_gets_one_more_try_within_the_call() {
    let busy = json!({"code":"routing_not_ready","detail":{"retry_after_ms":40}});
    let slow = json!({"code":"routing_not_ready","detail":{"retry_after_ms":9_000}});
    let final_refusal = json!({"code":"unknown_consumer","detail":{}});
    for (refusals, asked, refused) in [
        (vec![busy.clone()], 2, None),
        (vec![busy.clone(), busy], 2, Some(true)),
        (vec![slow], 1, Some(true)),
        (vec![final_refusal], 1, Some(false)),
    ] {
        let f = Fixture::new(false, true, true, vec![]);
        f.fake
            .choices_refusals
            .lock()
            .unwrap()
            .extend(refusals.iter().cloned());
        let (code, answer) = f
            .head("media", json!({"action":"models","kind":"image"}))
            .await;
        let asks = f
            .events()
            .iter()
            .filter(|event| *event == "route.media_choices")
            .count();
        assert_eq!(asks, asked, "{refusals:?}");
        match refused {
            None => assert_eq!(answer["models"].as_array().unwrap().len(), 1),
            Some(retryable) => {
                assert_eq!(code.as_deref(), Some("route_unavailable"));
                assert_eq!(answer["retryable"], retryable, "{refusals:?}");
            }
        }
    }
}

#[tokio::test]
async fn nothing_is_spent_when_a_finished_task_could_not_wake_its_chat() {
    let f = Fixture::new(false, true, true, vec![]);
    f.fake.without_wake.store(true, Ordering::SeqCst);
    let (code, _) = f.image().await;
    assert_eq!(code.as_deref(), Some("route_unavailable"));
    assert_eq!(f.events(), ["catalog", "bind:prefrontal", "wake.describe"]);
    assert_eq!(f.rows(), 0);
}

#[tokio::test]
async fn an_automation_or_an_unknown_mode_cannot_call_media() {
    let f = Fixture::new(false, true, true, vec![]);
    let mut flow = stamp("fixture-alfonso", false);
    flow.attributes = ScopeAttributes::new().with_flow_id(Some("flow".into()));
    for action in ["models", "generate", "status", "cancel"] {
        let (code, detail) = f
            .call(Some(flow.clone()), "media", json!({"action":action}))
            .await;
        assert_eq!(code.as_deref(), Some("call_mode_unsupported"));
        assert_eq!(detail, json!({"tool":"media","mode":"flow"}));
    }
    let unknown = CallMode::Unknown("future".into());
    let refusal = media_tools::catalog::check_mode(&unknown).unwrap_err();
    assert_eq!(refusal.detail.unwrap()["mode"], "future");
    assert!(f.events().is_empty());
}

#[test]
fn only_reads_of_the_module_are_open_to_programs_and_automations() {
    use super::super::manifest::{MODULE_MUTATIONS, MUTATIONS, OPERATOR_QUERIES, QUERIES};

    let operations = [MUTATIONS, QUERIES, MODULE_MUTATIONS, OPERATOR_QUERIES].concat();
    let modes = [CallMode::Codemode, CallMode::Flow];
    for op in operations {
        assert!(check_management_mode(&CallMode::Classic, op).is_ok());
        assert!(check_management_mode(&CallMode::Unknown("future".into()), op).is_err());
        let open = matches!(op, "role.describe" | "colliculus.unpriced_engines");
        for mode in &modes {
            assert_eq!(check_management_mode(mode, op).is_ok(), open, "{op}");
        }
    }
}

#[tokio::test]
async fn workers_cannot_use_media_and_other_owners_cannot_read_or_cancel() {
    let f = Fixture::new(false, true, true, vec![Verdict::allow().into()]);
    for action in ["models", "generate", "status", "cancel"] {
        let (code, _) = f
            .call(
                Some(stamp("fixture-alfonso", true)),
                "media",
                json!({"action":action}),
            )
            .await;
        assert_eq!(code.as_deref(), Some("worker_unsupported"), "{action}");
    }
    assert!(f.events().is_empty());
    let (_, reply) = f.image().await;
    let id = reply["task_id"].as_str().unwrap();
    for action in ["status", "cancel"] {
        let (other, _) = f
            .call(
                Some(stamp("other-alfonso", false)),
                "media",
                json!({"action":action,"task_id":id}),
            )
            .await;
        let (unknown, _) = f
            .head("media", json!({"action":action,"task_id":"unknown"}))
            .await;
        assert_eq!(other.as_deref(), Some("task_not_found"));
        assert_eq!(other, unknown);
    }
    let restarted = f.handler_for(Config::default());
    let f = Fixture {
        handler: restarted,
        ..f
    };
    assert_eq!(
        f.head("media", json!({"action":"cancel","task_id":id}))
            .await
            .1["status"],
        "cancelled"
    );
    assert_eq!(
        f.call(
            Some(stamp("other-alfonso", false)),
            "media",
            json!({"action":"status","task_id":id})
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
    let (_, row) = f
        .head("media", json!({"action":"status","task_id":id}))
        .await;
    assert!(!row.as_object().unwrap().contains_key("est_cost_nanos"));
    assert!(!row.as_object().unwrap().contains_key("max_cost_nanos"));
    assert_eq!(record(&f.fake.store, id).unwrap()["priced"], false);
    assert_eq!(
        f.events(),
        [
            "catalog",
            "bind:prefrontal",
            "wake.describe",
            "bind:striatum",
            "role.describe",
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
            [
                "catalog",
                "bind:prefrontal",
                "wake.describe",
                "bind:striatum",
                "role.describe",
                "route.media_choices"
            ]
        );
    }
}

#[tokio::test]
async fn media_requires_action_specific_fields_before_requesting_routing() {
    let f = Fixture::new(false, true, true, vec![]);
    let cases: [(Value, &[&str]); 7] = [
        (
            json!({"action":"models","kind":"image"}),
            &["action", "kind"],
        ),
        (
            image_args(),
            &["kind", "provider", "model", "prompt", "aspect_ratio"],
        ),
        (
            json!({"action":"generate","kind":"video","provider":PROVIDER,"model":MODEL,
            "prompt":PROMPT,"duration_s":4,"aspect_ratio":"16:9"}),
            &["prompt", "duration_s", "aspect_ratio"],
        ),
        (
            json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
            "text":"Read this","voice":"fixture-voice"}),
            &["text", "voice"],
        ),
        (
            json!({"action":"generate","kind":"transcription","provider":PROVIDER,"model":MODEL,
            "artifact_id":"art_0000000000000030"}),
            &["artifact_id"],
        ),
        (json!({"action":"status","task_id":"unknown"}), &["task_id"]),
        (json!({"action":"cancel","task_id":"unknown"}), &["task_id"]),
    ];
    for (args, required) in cases {
        for &field in required {
            let mut missing = args.clone();
            missing.as_object_mut().unwrap().remove(field).unwrap();
            let (error, detail) = f.head("media", missing).await;
            let expected_field = if args["kind"] == "image" && field == "aspect_ratio" {
                "size"
            } else {
                field
            };
            assert_eq!(error.as_deref(), Some("invalid_params"), "{args}: {field}");
            assert_eq!(
                detail,
                json!({"field":expected_field,"retryable":false}),
                "{args}: {field}"
            );
        }
    }
    assert!(f.events().is_empty());
    assert_eq!(f.rows(), 0);
}

#[tokio::test]
async fn media_rejects_an_argument_from_another_kind() {
    let f = Fixture::new(false, true, true, vec![]);
    let mut args = image_args();
    args["artifact_id"] = json!("art_0000000000000030");
    let (error, detail) = f.head("media", args).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail, json!({"field":"artifact_id","retryable":false}));
    assert!(f.events().is_empty());
    assert_eq!(f.rows(), 0);
}

#[tokio::test]
async fn media_rejects_arguments_from_other_actions() {
    let f = Fixture::new(false, true, true, vec![]);
    let mut generate = image_args();
    generate["task_id"] = json!("unknown");
    for (args, field) in [
        (
            json!({"action":"models","kind":"image","prompt":PROMPT}),
            "prompt",
        ),
        (generate, "task_id"),
        (
            json!({"action":"status","task_id":"unknown","kind":"image"}),
            "kind",
        ),
        (
            json!({"action":"cancel","task_id":"unknown","provider":PROVIDER}),
            "provider",
        ),
    ] {
        let (error, detail) = f.head("media", args).await;
        assert_eq!(error.as_deref(), Some("invalid_params"));
        assert_eq!(detail, json!({"field":field,"retryable":false}));
    }
    assert!(f.events().is_empty());
}

#[tokio::test]
async fn a_refusal_says_when_the_model_catalog_is_the_cause() {
    for (withdrawn, expected, retryable) in [
        (true, "catalog_withdrawn", false),
        (false, "catalog_unchecked", true),
    ] {
        for unlisted in [false, true] {
            let f = Fixture::new(false, true, true, vec![]);
            if withdrawn {
                f.fake.trust.withdraw();
            } else {
                f.fake
                    .trust
                    .set_file(Err(std::io::ErrorKind::PermissionDenied));
            }
            if unlisted {
                // Routing no longer lists a cloud engine this module withdrew.
                *f.fake.choices.lock().unwrap() = Some(vec![]);
            }
            let (error, detail) = f.image().await;
            assert_eq!(error.as_deref(), Some(expected));
            assert_eq!(detail["retryable"], retryable);
            assert_eq!(f.rows(), 0);
            assert!(!f.events().contains(&"media.verdict".to_owned()));
        }
    }
}

#[tokio::test]
async fn invalid_image_fields_never_spend() {
    let f = Fixture::new(false, true, true, vec![]);
    let mut args = image_args();
    args["size"] = json!("512x512");
    let (error, detail) = f.head("media", args).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "size");
    let mut args = image_args();
    args.as_object_mut().unwrap().remove("aspect_ratio");
    args["size"] = json!("512x512");
    args["resolution"] = json!("1K");
    let (error, detail) = f.head("media", args).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "resolution");
    let mut args = image_args();
    args["provider"] = json!("different");
    assert_eq!(
        f.head("media", args).await.0.as_deref(),
        Some("engine_unavailable")
    );
    assert_eq!(f.rows(), 0);
}

#[tokio::test(start_paused = true)]
async fn silence_after_an_open_card_is_never_an_approval() {
    let f = Fixture::new(
        false,
        true,
        true,
        [
            pending("stack-card").into(),
            pending("tool-card").into(),
            Reply::Withheld,
        ]
        .into_iter()
        .chain(std::iter::repeat_with(|| Reply::Absent).take(13))
        .collect(),
    );
    let stack = || Attribution::default().request("stack-request".into(), Some(250), None);
    let CheckRefusal::Pending { limit, owner } = f.budget.check(stack()).await.unwrap_err() else {
        panic!("expected a spend limit");
    };
    assert_eq!(limit.card_id.as_deref(), Some("stack-card"));
    assert_eq!(f.image().await.1["status"], "waiting_approval");
    let start = tokio::time::Instant::now();
    assert!(matches!(
        f.budget
            .check_until(stack(), Some(&owner), start + Duration::from_secs(60))
            .await,
        Err(CheckRefusal::CardUnanswered)
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_eq!(
        f.image().await.0.as_deref(),
        Some("spend_check_unavailable")
    );
}
