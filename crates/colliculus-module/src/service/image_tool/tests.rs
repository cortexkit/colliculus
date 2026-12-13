use super::*;
use crate::peers::PeerError;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::{JobRunner, LaneOptions, RunJob, ToolJobTask},
    objects::{ObjectService, Objects},
    routing::StubRouting,
    store::Store,
};
use cortexkit_role_media::{
    describe::{Engine, LatencyClass},
    errors::{Failure, RefusalClass},
    jobs::{ImageOutput, JobOutput},
    objects::{MediaValue, OutputObject},
};
use cortexkit_role_routing::{
    account::{
        Account, AccountForAnswer, AccountMode, AccountPin, AccountReason, AccountReasonCode,
        Admission,
    },
    wire::reply_body,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    future::pending,
    sync::atomic::{AtomicBool, Ordering},
};
use subc_client_rs::CatalogEntry;
use subc_protocol::{
    manifest::CapabilityDeclarations,
    scope::{ScopeAttributes, ScopeKind},
    Principal,
};
use tokio::sync::oneshot;

mod delivery;

pub(in crate::service) fn record_sample(name: &str, body: &Value) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/image-tool-peer-contracts")
        .join(name);
    let body = serde_json::to_string(body).unwrap() + "\n";
    if std::env::var_os("UPDATE_IMAGE_TOOL_SAMPLES").is_some() {
        std::fs::write(path, body).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), body, "{name}");
    }
}

const AGENT: &str = "stamped-alfonso";

struct TestClock(Instant);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
}

pub(in crate::service) fn scope(worker: bool) -> ScopeStamp {
    let owner = Principal::Reserved {
        module_id: "prefrontal".into(),
    };
    let mut attrs = ScopeAttributes::new();
    if worker {
        attrs.on_behalf_of_agent = Some(AGENT.into());
        attrs.run_id = Some("example-run".into());
    } else {
        attrs.agent_id = Some(AGENT.into());
    }
    ScopeStamp::new(
        owner,
        "scope-fixture",
        7,
        if worker {
            ScopeKind::Ephemeral
        } else {
            ScopeKind::Head
        },
    )
    .with_attributes(attrs)
}

#[test]
fn subject_carries_the_stamped_project_for_spend_limits() {
    let mut stamped = scope(false);
    stamped.project_id = Some("stamped-project".into());
    let subject = Subject::admit(Some(&stamped)).unwrap();
    assert_eq!(subject.project.as_deref(), Some("stamped-project"));
    assert_eq!(Subject::admit(Some(&scope(false))).unwrap().project, None);
}

#[derive(Clone, Debug)]
struct Event {
    method: String,
    params: Value,
}

#[derive(Default)]
struct Wire {
    events: Mutex<Vec<Event>>,
    catalog: Mutex<Vec<CatalogEntry>>,
    script: Mutex<HashMap<&'static str, VecDeque<Answer>>>,
}

enum Answer {
    Json(Value),
    Refusal(Value),
    Wait(oneshot::Receiver<Value>),
    Hang,
    Lost,
    Default,
}

impl Wire {
    fn record(&self, method: &str, params: Value) {
        self.events.lock().unwrap().push(Event {
            method: method.into(),
            params,
        });
    }

    fn set(&self, method: &'static str, answers: impl IntoIterator<Item = Answer>) {
        self.script
            .lock()
            .unwrap()
            .insert(method, answers.into_iter().collect());
    }

    fn methods(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .map(|event| event.method.clone())
            .collect()
    }

    fn calls(&self, method: &str) -> Vec<Value> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.method == method)
            .map(|event| event.params.clone())
            .collect()
    }

    fn count(&self, method: &str) -> usize {
        self.calls(method).len()
    }

    async fn wait(&self, method: &str, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.count(method) < count {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {count} {method}, events: {:?}", self.methods()));
    }

    async fn response(&self, method: &str) -> Result<Option<Value>, PeerError> {
        let next = self
            .script
            .lock()
            .unwrap()
            .get_mut(method)
            .and_then(VecDeque::pop_front);
        match next {
            Some(Answer::Json(value)) => Ok(Some(value)),
            Some(Answer::Refusal(body)) => Err(PeerError::Refused(body)),
            Some(Answer::Wait(rx)) => rx.await.map(Some).map_err(|_| PeerError::Unavailable),
            Some(Answer::Hang) => pending().await,
            Some(Answer::Lost) => Err(PeerError::Unavailable),
            Some(Answer::Default) | None => Ok(None),
        }
    }
}

struct Directory {
    wire: Arc<Wire>,
    local: bool,
}

#[async_trait]
impl Peers for Directory {
    async fn catalog(&self) -> Result<Vec<CatalogEntry>, PeerError> {
        self.wire.record("catalog", Value::Null);
        self.wire.response("catalog").await?;
        Ok(self.wire.catalog.lock().unwrap().clone())
    }

    async fn open(
        &self,
        module: &str,
        scope: ScopeSelector,
        _: Duration,
    ) -> Result<Arc<dyn PeerTransport>, PeerError> {
        let method = format!("open/{module}");
        self.wire
            .record(&method, serde_json::to_value(scope).unwrap());
        self.wire.response(&method).await?;
        Ok(Arc::new(Route {
            wire: self.wire.clone(),
            module: module.into(),
            local: self.local,
        }))
    }
}

struct Route {
    wire: Arc<Wire>,
    module: String,
    local: bool,
}
impl Drop for Route {
    fn drop(&mut self) {
        self.wire
            .record(&format!("close/{}", self.module), Value::Null);
    }
}

#[async_trait]
impl PeerTransport for Route {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        if method.starts_with("artifact.") {
            assert_eq!(self.module, "prefrontal");
        }
        self.wire.record(method, params.clone());
        if let Some(value) = self.wire.response(method).await? {
            return Ok(serde_json::to_vec(&value).unwrap());
        }
        Ok(match method {
            "route.select" => serde_json::to_vec(&decision(self.local)).unwrap(),
            "route.account_for" => grant(&params),
            "route.account_observe" => serde_json::to_vec(&json!({"result":{"observation": {"id":"seen","duplicate":false,"bound":true,"effects":[]}}})).unwrap(),
            "consent.request" => include_bytes!("../../../test-vectors/image-tool-peer-contracts/consent-file-reply.json").to_vec(),
            "consent.await" | "consent.get" => serde_json::to_vec(&record("answered", Some("allow_once"), true)).unwrap(),
            "consent.withdraw" => serde_json::to_vec(&record("withdrawn", None, false)).unwrap(),
            "artifact.create" => serde_json::to_vec(&json!({"result":{"artifact_id":"art_0000000000000001","sealed":true}})).unwrap(),
            "artifact.append" => serde_json::to_vec(&json!({"result":{"landed_offset":params["offset"]}})).unwrap(),
            _ => panic!("unexpected call to {method}"),
        })
    }
}

fn record(state: &str, choice: Option<&str>, presence: bool) -> Value {
    json!({"result":{"elicitation_id":"el_1","state":state,"answered_choice_id":choice,"presence":presence.then_some("verified")}})
}

fn decision(local: bool) -> Value {
    json!({"result": {"decision_id":"selection","expires_at_ms": 600000,
        "engine": {"provider":"fixture","model":"image","local":local,"caller_local":false,"module":"colliculus"}}})
}

fn grant(params: &Value) -> Vec<u8> {
    reply_body(&AccountForAnswer::new(
        Admission {
            id: params["admission_id"].as_str().unwrap().into(),
            state: "granted".into(),
        },
        Account {
            provider: "fixture".into(),
            account_id: "fixture-account".into(),
            credential_id: "fixture-reference".into(),
            method: "example".into(),
        },
        AccountPin::new(
            "fixture-pin",
            1,
            600_000,
            600_000,
            600_000,
            AccountMode::Admit,
        ),
        AccountReason {
            code: AccountReasonCode::Decision,
            decision_id: "selection".into(),
            policy_version: "one".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "unknown".into(),
        },
    ))
    .unwrap()
}

fn entry(module: &str, caps: &[&str]) -> CatalogEntry {
    let mut entry =
        CatalogEntry::new(module, vec![], vec![]).with_capabilities(Some(CapabilityDeclarations {
            provides: caps.iter().map(|s| (*s).into()).collect(),
            requires: vec![],
            must_never_reach: vec![],
        }));
    entry.nonce_verified = true;
    entry
}

type JobAnswer = (
    Option<Duration>,
    Result<JobOutput, Failure>,
    Option<&'static str>,
);

struct Runner {
    store: Arc<Mutex<Store>>,
    objects: Arc<Objects>,
    wire: Arc<Wire>,
    script: Mutex<VecDeque<JobAnswer>>,
    wrap_next: AtomicBool,
}

#[async_trait]
impl JobRunner for Runner {
    async fn run(&self, _: RunJob) -> Result<JobOutput, Failure> {
        panic!("expected a scoped job")
    }

    async fn run_tool(&self, job: RunJob, task: &ToolJobTask) -> Result<JobOutput, Failure> {
        task.call()
            .while_open(|| {
                self.store
                    .lock()
                    .unwrap()
                    .connection()
                    .execute(
                        "UPDATE jobs SET status='running' WHERE id=?1",
                        [&job.job_id],
                    )
                    .unwrap();
                self.wire
                    .record("job.started", serde_json::to_value(&job.request).unwrap());
                Ok(())
            })
            .map_err(|_| failure("call_closed"))?;
        let next = self.script.lock().unwrap().pop_front();
        let (delay, result, vendor_code) =
            next.unwrap_or_else(|| (Some(Duration::ZERO), Ok(output()), None));
        if let Some(delay) = delay {
            sleep(delay).await;
        } else {
            pending::<()>().await;
        }
        if !job.engine.local && result.is_ok() {
            task.mark_remote_reply();
        }
        if let Some(code) = vendor_code {
            task.record_classified_provider_code(code);
        }
        let output = result?;
        let prepare = |output| {
            self.objects
                .prepare_output(TOOL_PRINCIPAL, &job.job_id, output)
        };
        let output = prepare(output)
            .await
            .map_err(|_| failure("object_store_unavailable"))?;
        if self.wrap_next.swap(false, Ordering::SeqCst) {
            let mut json = serde_json::to_vec(&output).unwrap();
            json.resize(cortexkit_role_media::MESSAGE_MAX + 1, b' ');
            prepare(JobOutput::Object(OutputObject::new(inline_media(
                "application/json",
                &json,
            ))))
            .await
            .map_err(|_| failure("object_store_unavailable"))
        } else {
            Ok(output)
        }
    }

    async fn settle(&self, _: &[String]) -> Vec<String> {
        vec![]
    }
}

fn output() -> JobOutput {
    image_output(&pixel())
}

fn pixel() -> Vec<u8> {
    let vector: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/image-tool-peer-contracts/prefrontal/create-inline.json"
    ))
    .unwrap();
    STANDARD
        .decode(vector["request"]["params"]["bytes_b64"].as_str().unwrap())
        .unwrap()
}

fn inline_media(mime: &str, bytes: &[u8]) -> MediaValue {
    MediaValue::new(
        mime.into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
}

fn image_output(bytes: &[u8]) -> JobOutput {
    JobOutput::Image(ImageOutput::new(vec![inline_media("image/png", bytes)
        .with_width(1)
        .with_height(1)]))
}

fn failure(code: &str) -> Failure {
    Failure::new(
        code.into(),
        RefusalClass::Permanent,
        "vendor message that must not be sent".into(),
    )
}

struct DeliveryFake(Arc<Wire>);

#[async_trait]
impl Delivery for DeliveryFake {
    async fn deliver(
        &self,
        input: DeliveryInput,
        _: &Cancel,
    ) -> Result<Delivered, Vec<PositionFailure>> {
        let positions = input
            .positions
            .iter()
            .map(|pos| match pos {
                Position::Done(job) => {
                    json!({"job_id": job.job_id, "billed": job.reply.remote_reply})
                }
                Position::Failed(failure) => json!({"code": failure.code.as_str()}),
            })
            .collect::<Vec<_>>();
        let facts =
            json!({"positions":positions,"head":input.artifacts.is_some(),"title": input.title});
        self.0.record("delivery", facts.clone());
        Ok(Delivered {
            reply: serde_json::to_vec(&facts).unwrap(),
            artifact_ids: vec![],
        })
    }
}

pub(in crate::service) struct Fixture {
    pub image: Arc<ImageTools>,
    wire: Arc<Wire>,
    runner: Arc<Runner>,
}

impl Fixture {
    pub(in crate::service) fn new(local: bool, config: Config) -> Self {
        let mut store = Store::in_memory().unwrap();
        super::super::migrate(&mut store).unwrap();
        let store = Arc::new(Mutex::new(store));
        let clock: Arc<dyn Clock> = Arc::new(TestClock(Instant::now()));
        let wire = Arc::new(Wire::default());
        *wire.catalog.lock().unwrap() = vec![
            entry("prefrontal", &[peers::ARTIFACT_CAPABILITY]),
            entry("striatum", &["scope-on-behalf-of/v1", "worker-runs/v1"]),
            entry(
                "cingulate",
                &[
                    "card-requester-colliculus/v1",
                    peers::CARD_PRESENCE,
                    peers::CARD_NO_ANSWER,
                ],
            ),
        ];
        let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
        let runner = Arc::new(Runner {
            store: store.clone(),
            objects: objects.clone(),
            wire: wire.clone(),
            script: Mutex::default(),
            wrap_next: AtomicBool::new(false),
        });
        let binding = Engine::new(
            Kind::Image,
            "fixture".into(),
            "image".into(),
            local,
            vec!["image/png".into(), "image/webp".into()],
            LatencyClass::Batch,
        )
        .with_sizes(vec![
            "1024x1024".into(),
            "1024x1536".into(),
            "1536x1024".into(),
        ]);
        let bindings = Arc::new(RwLock::new(vec![binding.into()]));
        let jobs = Arc::new(Jobs::with_shared_engines(
            store.clone(),
            clock.clone(),
            bindings.clone(),
            LaneOptions {
                queue_depth: config.queue_depth,
                queue_full_retry_ms: config.queue_full_retry_ms,
                ..Default::default()
            },
            objects.clone(),
            Arc::new(StubRouting),
            Some(runner.clone()),
        ));
        let image = ImageTools {
            config,
            clock,
            lane: Lane {
                jobs,
                objects,
                bindings,
                pause_after_first_submit: None,
            },
            peers: Arc::new(Directory {
                wire: wire.clone(),
                local,
            }),
            delivery: Arc::new(DeliveryFake(wire.clone())),
        };
        Self {
            image: Arc::new(image),
            wire,
            runner,
        }
    }

    pub(in crate::service) fn with_image_delivery(mut self, reply_limit: usize) -> Self {
        let tools = Arc::get_mut(&mut self.image).unwrap();
        tools.delivery = Arc::new(super::delivery::ImageDelivery {
            jobs: tools.lane.jobs.clone(),
            objects: tools.lane.objects.clone(),
            reply_limit,
        });
        self
    }

    fn pause_after_first_submit(&mut self) -> Arc<tokio::sync::Notify> {
        let pause = Arc::new(tokio::sync::Notify::new());
        Arc::get_mut(&mut self.image)
            .unwrap()
            .lane
            .pause_after_first_submit = Some(pause.clone());
        pause
    }

    pub(in crate::service) fn scoped_submissions(&self) -> Vec<Value> {
        self.wire.calls("job.started")
    }

    async fn invoke(&self, stamp: Option<&ScopeStamp>, args: Value) -> Result<Value, ErrorBody> {
        self.image
            .invoke(stamp, args, None, ReplyMode::Media, never())
            .await
            .map(|body| serde_json::from_slice(&body).unwrap())
    }

    fn launch(
        &self,
        stamp: ScopeStamp,
        args: Value,
        cancel: Cancel,
    ) -> tokio::task::JoinHandle<Result<Vec<u8>, ErrorBody>> {
        let image = self.image.clone();
        tokio::spawn(async move {
            image
                .invoke(Some(&stamp), args, None, ReplyMode::Media, cancel)
                .await
        })
    }
}

fn locked() -> Config {
    let mut config = Config::default();
    config.image.approval = ImageApproval::Card;
    config.privacy.insert(
        Kind::Transcribe,
        cortexkit_role_media::bias::PrivacyRule::new(MediaPrivacy::LocalOnly, false),
    );
    config
}

fn never() -> Cancel {
    Cancel::new(pending())
}

fn params() -> Value {
    json!({"prompt":"A red fox"})
}

fn image_codes(err: &ErrorBody) -> Vec<String> {
    err.detail.as_ref().unwrap()["failures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["code"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn stamp_arguments_and_privacy_refuse_before_peer_contact() {
    let mut config = locked();
    config.privacy.insert(
        Kind::Image,
        cortexkit_role_media::bias::PrivacyRule::new(MediaPrivacy::LocalOnly, false),
    );
    let f = Fixture::new(false, config);
    let head = scope(false);
    let incomplete = ScopeStamp::new(head.owner.clone(), "incomplete", 1, ScopeKind::Ephemeral);
    for (stamp, args, code) in [
        (None, json!({"agent_id":"not-an-agent"}), "not_admitted"),
        (Some(&incomplete), params(), "not_admitted"),
        (
            Some(&head),
            json!({"prompt":"fox", "agent_id":"not-an-agent"}),
            "invalid_input",
        ),
        (
            Some(&head),
            json!({"prompt":"\t\n \u{85}"}),
            "invalid_input",
        ),
        (
            Some(&head),
            json!({"prompt":"fox", "title":""}),
            "invalid_input",
        ),
        (
            Some(&head),
            json!({"prompt":"fox", "format":null}),
            "invalid_input",
        ),
        (Some(&head), params(), "privacy_local_only"),
    ] {
        let err = f.invoke(stamp, args).await.unwrap_err();
        assert_eq!(err.code, code);
        assert!(err.detail.unwrap().get("failures").is_none());
    }
    assert!(f.wire.methods().is_empty());
}

#[tokio::test(start_paused = true)]
async fn scope_order_format_and_single_card_are_visible_on_the_wire() {
    let f = Fixture::new(false, locked());
    let head = scope(false);
    let answer = f
        .invoke(
            Some(&head),
            json!({"prompt":"A red fox", "count":4, "aspect":"portrait", "format":"webp"}),
        )
        .await
        .unwrap();
    assert_eq!(answer["positions"].as_array().unwrap().len(), 4);
    assert_eq!(answer["head"], true);
    let wire = &f.wire;
    wire.wait("close/striatum", 1).await;
    assert_eq!(
        wire.methods()[..8],
        [
            "catalog",
            "open/prefrontal",
            "open/striatum",
            "open/cingulate",
            "consent.request",
            "consent.await",
            "close/cingulate",
            "route.select"
        ]
    );
    for peer in ["prefrontal", "striatum", "cingulate"] {
        let opens = wire.calls(&format!("open/{peer}"));
        assert_eq!(
            opens,
            [json!({"owner":head.owner,"ref":head.scope_ref,"scope_epoch":head.scope_epoch})]
        );
        assert_eq!(wire.count(&format!("close/{peer}")), 1);
    }
    let cards = wire.calls("consent.request");
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["kind"], "consent");
    assert_eq!(cards[0]["require_presence"], true);
    assert!(cards[0]["no_answer"].is_string());
    assert_eq!(cards[0]["prompt"], "Make 4 images?");
    let recorded = serde_json::to_string(&json!({"method":"consent.request","params":cards[0]}))
        .unwrap()
        + "\n";
    if std::env::var_os("UPDATE_IMAGE_TOOL_SAMPLES").is_some() {
        std::fs::write(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("test-vectors/image-tool-peer-contracts/locked-card.generated.json"),
            &recorded,
        )
        .unwrap();
    } else {
        assert_eq!(
            recorded,
            include_str!(
                "../../../test-vectors/image-tool-peer-contracts/locked-card.generated.json"
            )
        );
    }
    let started = wire.calls("job.started");
    assert_eq!(started.len(), 4);
    for request in started {
        let input: ImageInput = serde_json::from_value(request["input"].clone()).unwrap();
        assert_eq!(request["agent_id"], AGENT);
        assert!(request.get("deadline_ms").is_none());
        assert_eq!(input.size.as_deref(), Some("1024x1536"));
        assert_eq!(input.format.as_deref(), Some("image/webp"));
        assert!(input.quality.is_none());
    }
    assert_eq!(
        wire.calls("route.select"),
        [
            json!({"consumer":"colliculus.image","kind":"image","privacy":"remote_allowed","requirements":{"format":"image/webp"}})
        ]
    );
    assert_eq!(wire.count("route.account_for"), 4);
}

#[tokio::test(start_paused = true)]
async fn locked_card_uses_a_singular_question_and_keeps_prompt_and_cost_as_facts() {
    let f = Fixture::new(false, locked());
    let preview = "é".repeat(300);
    f.invoke(Some(&scope(false)), json!({"prompt":format!("{preview}!")}))
        .await
        .unwrap();

    let cards = f.wire.calls("consent.request");
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["prompt"], "Make 1 image?");
    assert_eq!(
        cards[0]["facts"],
        json!([
            {"label":"Prompt","value":preview},
            {"label":"Cost","value":"Making images costs money."},
        ]),
    );
}

#[tokio::test(start_paused = true)]
async fn worker_delivery_has_no_prefrontal_route_and_local_has_no_admission() {
    let mut config = locked();
    config.privacy.insert(
        Kind::Image,
        cortexkit_role_media::bias::PrivacyRule::new(MediaPrivacy::LocalOnly, false),
    );
    let f = Fixture::new(true, config);
    f.wire.catalog.lock().unwrap()[2] = entry("cingulate", &["card-requester-colliculus/v1"]);
    let answer = f.invoke(Some(&scope(true)), params()).await.unwrap();
    f.wire.wait("close/striatum", 1).await;
    assert_eq!(answer["head"], false);
    assert_eq!(answer["positions"][0]["billed"], false);
    assert_eq!(f.wire.count("open/prefrontal"), 0);
    assert_eq!(f.wire.count("route.account_for"), 0);
    assert_eq!(f.wire.calls("route.select")[0]["privacy"], "local_only");
    assert!(f.wire.calls("job.started")[0]["input"]
        .get("format")
        .is_none());
    assert_eq!(f.wire.calls("job.started")[0]["agent_id"], AGENT);
    let card = &f.wire.calls("consent.request")[0];
    assert!(card.get("require_presence").is_none());
    assert!(card.get("no_answer").is_none());
}

#[tokio::test(start_paused = true)]
async fn refused_or_missing_peer_advertisements_stop_preflight_in_order() {
    for (peer_index, expected) in [
        (0, "artifact_unavailable"),
        (1, "route_unavailable"),
        (2, "approval_unavailable"),
    ] {
        let f = Fixture::new(false, locked());
        f.wire.catalog.lock().unwrap().remove(peer_index);
        let error = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
        assert_eq!(error.code, expected);
        let methods = if peer_index == 2 {
            vec![
                "catalog",
                "open/prefrontal",
                "open/striatum",
                "close/striatum",
                "close/prefrontal",
            ]
        } else {
            vec!["catalog"]
        };
        assert_eq!(f.wire.methods(), methods);
        assert!(error.detail.unwrap().get("failures").is_none());
    }
    let f = Fixture::new(false, locked());
    f.wire.catalog.lock().unwrap()[1] = entry("striatum", &["scope-on-behalf-of/v1"]);
    let error = f.invoke(Some(&scope(true)), params()).await.unwrap_err();
    assert_eq!(error.code, "route_unavailable");
    assert_eq!(f.wire.methods(), ["catalog"]);
}

#[tokio::test(start_paused = true)]
async fn preflight_bounds_every_step_and_never_resets_shared_deadline() {
    for (method, code) in [
        ("catalog", "route_unavailable"),
        ("open/prefrontal", "route_unavailable"),
        ("open/striatum", "route_unavailable"),
        ("open/cingulate", "approval_unavailable"),
        ("consent.request", "approval_unavailable"),
    ] {
        let f = Fixture::new(false, locked());
        f.wire.set(method, [Answer::Hang]);
        let start = Instant::now();
        let err = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
        assert_eq!(err.code, code);
        assert!(
            (Duration::from_secs(5)..=Duration::from_millis(5001)).contains(&start.elapsed()),
            "{method}"
        );
        assert_eq!(f.wire.count("catalog"), 1);
        assert_eq!(f.wire.count("route.select"), 0);
        assert_eq!(f.wire.count("job.started"), 0);
    }

    let f = Fixture::new(false, locked());
    let (catalog, wait_catalog) = oneshot::channel();
    let (artifact, wait_artifact) = oneshot::channel();
    f.wire.set("catalog", [Answer::Wait(wait_catalog)]);
    f.wire.set("open/prefrontal", [Answer::Wait(wait_artifact)]);
    f.wire.set("open/striatum", [Answer::Hang]);
    let start = Instant::now();
    let task = f.launch(scope(false), params(), never());
    f.wire.wait("catalog", 1).await;
    tokio::time::advance(Duration::from_secs(4)).await;
    catalog.send(Value::Null).unwrap();
    f.wire.wait("open/prefrontal", 1).await;
    tokio::time::advance(Duration::from_secs(4)).await;
    artifact.send(Value::Null).unwrap();
    f.wire.wait("open/striatum", 1).await;
    assert_eq!(task.await.unwrap().unwrap_err().code, "route_unavailable");
    assert!((Duration::from_secs(10)..=Duration::from_millis(10001)).contains(&start.elapsed()));
    assert_eq!(f.wire.count("close/prefrontal"), 1);
}

#[tokio::test(start_paused = true)]
async fn repeated_declines_close_every_route_without_selecting() {
    let f = Fixture::new(false, locked());
    f.wire.set(
        "consent.await",
        [
            Answer::Json(record("answered", Some("deny"), false)),
            Answer::Json(record("expired", None, false)),
        ],
    );
    let head = scope(false);
    for _ in 0..2 {
        let error = f.invoke(Some(&head), params()).await.unwrap_err();
        assert_eq!(error.code, "approval_declined");
        assert_eq!(error.detail.unwrap(), json!({"retryable":false}));
    }
    for peer in ["prefrontal", "striatum", "cingulate"] {
        assert_eq!(f.wire.count(&format!("open/{peer}")), 2);
        assert_eq!(f.wire.count(&format!("close/{peer}")), 2);
    }
    assert_eq!(f.wire.count("consent.request"), 2);
    assert_eq!(f.wire.count("consent.withdraw"), 0);
    assert_eq!(f.wire.count("route.select"), 0);
}

#[tokio::test(start_paused = true)]
async fn recover_lost_await_without_filing_again_and_withdraw_if_reads_never_answer() {
    let f = Fixture::new(false, locked());
    f.wire.set("consent.await", [Answer::Lost]);
    f.invoke(Some(&scope(false)), params()).await.unwrap();
    assert_eq!(f.wire.count("consent.request"), 1);
    assert_eq!(
        f.wire.calls("consent.get"),
        [json!({"elicitation_id":"el_1"})]
    );
    assert_eq!(f.wire.count("consent.withdraw"), 0);

    let f = Fixture::new(false, locked());
    f.wire.set("consent.await", [Answer::Lost]);
    f.wire.set("consent.get", (0..100).map(|_| Answer::Hang));
    let start = Instant::now();
    let err = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
    assert_eq!(err.code, "approval_unavailable");
    assert!((Duration::from_secs(305)..=Duration::from_millis(305001)).contains(&start.elapsed()));
    f.wire.wait("close/cingulate", 1).await;
    assert_eq!(
        f.wire.calls("consent.withdraw"),
        [json!({"elicitation_id":"el_1"})]
    );
    assert_eq!(f.wire.count("consent.request"), 1);
    assert_eq!(f.wire.count("route.select"), 0);
}

#[tokio::test(start_paused = true)]
async fn cancel_during_card_or_select_buys_nothing() {
    for (stage, card) in [("consent.await", true), ("route.select", false)] {
        let f = Fixture::new(false, if card { locked() } else { Config::default() });
        let (late, rx) = oneshot::channel();
        let (cancel, cx) = oneshot::channel();
        f.wire.set(stage, [Answer::Wait(rx)]);
        let task = f.launch(
            scope(false),
            params(),
            Cancel::new(async {
                let _ = cx.await;
            }),
        );
        f.wire.wait(stage, 1).await;
        cancel.send(()).unwrap();
        assert_eq!(task.await.unwrap().unwrap_err().code, "timed_out");
        let _ = late.send(if card {
            record("answered", Some("allow_once"), true)
        } else {
            decision(false)
        });
        f.wire.wait("close/striatum", 1).await;
        assert_eq!(f.wire.count("consent.withdraw"), usize::from(card));
        assert_eq!(f.wire.count("route.select"), usize::from(!card));
        assert_eq!(f.wire.count("route.account_for"), 0);
        assert_eq!(f.wire.count("job.started"), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn late_allow_starts_a_fresh_budget_and_only_queued_jobs_are_cancelled() {
    let f = Fixture::new(false, locked());
    let (allow, rx) = oneshot::channel();
    f.wire.set("consent.await", [Answer::Wait(rx)]);
    f.runner
        .script
        .lock()
        .unwrap()
        .push_back((Some(Duration::from_secs(125)), Ok(output()), None));
    let task = f.launch(
        scope(false),
        json!({"prompt":"A red fox", "count":4}),
        never(),
    );
    f.wire.wait("consent.await", 1).await;
    tokio::time::advance(Duration::from_secs(100)).await;
    allow
        .send(record("answered", Some("allow_once"), true))
        .unwrap();
    let allowed_at = Instant::now();
    f.wire.wait("route.account_for", 4).await;
    assert!(!task.is_finished());
    let err = task.await.unwrap().unwrap_err();
    assert!(
        (Duration::from_secs(120)..=Duration::from_millis(120005)).contains(&allowed_at.elapsed()),
        "elapsed: {:?}",
        allowed_at.elapsed()
    );
    assert_eq!(err.code, "timed_out");
    assert_eq!(image_codes(&err), ["timed_out"; 4]);
    let detail = err.detail.unwrap();
    assert_eq!(detail["pending_images"], 1);
    assert_eq!(detail["retryable"], false);
    assert!(detail.get("billed_images").is_none());
    assert_eq!(f.wire.count("job.started"), 1);
    let stats = |status: &str| {
        f.runner
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM jobs WHERE status=?1",
                [status],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    tokio::task::yield_now().await;
    assert_eq!(stats("cancelled"), 3);
    assert_eq!(stats("running"), 1);
    assert_eq!(f.wire.count("close/striatum"), 0);
    tokio::time::advance(Duration::from_secs(5)).await;
    f.wire.wait("close/striatum", 1).await;
    assert_eq!(stats("done"), 1);
    assert_eq!(f.wire.count("job.started"), 1);
    assert_eq!(f.wire.count("route.account_observe"), 4);
    assert_eq!(f.wire.count("delivery"), 0);
}

#[tokio::test(start_paused = true)]
async fn account_timeout_before_call_end_is_a_refused_position() {
    let f = Fixture::new(false, Config::default());
    f.wire.set("route.account_for", [Answer::Hang]);
    let start = Instant::now();
    let err = f
        .invoke(Some(&scope(false)), json!({"prompt":"A fox","count":3}))
        .await
        .unwrap_err();
    assert!((Duration::from_secs(10)..=Duration::from_millis(10001)).contains(&start.elapsed()));
    assert_eq!(image_codes(&err), ["route_unavailable"; 3]);
    assert_eq!(err.detail.unwrap()["retryable"], true);
    assert_eq!(f.wire.count("job.started"), 0);
    f.wire.wait("close/striatum", 1).await;
}

#[tokio::test(start_paused = true)]
async fn snapshot_excludes_late_done_and_copies_spend_while_submit_is_in_flight() {
    for (reply_second, billed) in [(119, Some(1)), (121, None)] {
        let mut f = Fixture::new(false, Config::default());
        let pause = f.pause_after_first_submit();
        f.runner.script.lock().unwrap().push_back((
            Some(Duration::from_secs(reply_second)),
            Ok(output()),
            None,
        ));
        f.wire
            .set("route.account_for", [Answer::Default, Answer::Hang]);
        let task = f.launch(scope(false), json!({"prompt":"A fox","count":2}), never());
        f.wire.wait("job.started", 1).await;
        tokio::time::advance(Duration::from_secs(115)).await;
        pause.notify_one();
        f.wire.wait("route.account_for", 2).await;
        let err = task.await.unwrap().unwrap_err();
        assert_eq!(image_codes(&err), ["timed_out", "timed_out"]);
        let detail = err.detail.unwrap();
        assert_eq!(detail["billed_images"].as_u64(), billed);
        assert_eq!(detail["pending_images"], 1);
        assert_eq!(f.wire.count("close/striatum"), 0);
        assert_eq!(f.wire.count("delivery"), 0);
        tokio::time::advance(Duration::from_secs(6)).await;
        f.wire.wait("close/striatum", 1).await;
        assert_eq!(f.wire.count("route.account_observe"), 1);
        assert_eq!(f.wire.count("job.started"), 1);
        assert_eq!(f.wire.count("delivery"), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn completion_between_sequential_submits_does_not_close_the_call() {
    let mut f = Fixture::new(false, Config::default());
    let pause = f.pause_after_first_submit();
    let (answer, pending_admit) = oneshot::channel();
    f.wire.set(
        "route.account_for",
        [Answer::Default, Answer::Wait(pending_admit)],
    );
    let call = f.launch(scope(false), json!({"prompt":"A fox", "count":3}), never());
    f.wire.wait("route.account_observe", 1).await;
    assert!(!call.is_finished());
    assert_eq!(f.wire.count("close/striatum"), 0);
    assert_eq!(f.wire.count("route.account_for"), 1);
    pause.notify_one();
    f.wire.wait("route.account_for", 2).await;
    // Let the second admission end with a transport failure after the first
    // job is done. Both missing positions inherit the same refusal.
    drop(answer);
    let body: Value = serde_json::from_slice(&call.await.unwrap().unwrap()).unwrap();
    assert!(body["positions"][0]["job_id"].is_string());
    assert_eq!(
        body["positions"].as_array().unwrap()[1..],
        [
            json!({"code":"route_unavailable"}),
            json!({"code":"route_unavailable"})
        ]
    );
    f.wire.wait("close/striatum", 1).await;
}

#[tokio::test(start_paused = true)]
async fn queue_refusal_positions_survive_the_budget_snapshot() {
    let mut f = Fixture::new(
        false,
        Config {
            queue_depth: 1,
            ..Config::default()
        },
    );
    let pause = f.pause_after_first_submit();
    let (admit_second, rx) = oneshot::channel();
    f.wire
        .set("route.account_for", [Answer::Default, Answer::Wait(rx)]);
    f.runner
        .script
        .lock()
        .unwrap()
        .push_back((Some(Duration::from_secs(121)), Ok(output()), None));
    let task = f.launch(scope(false), json!({"prompt":"A fox", "count":4}), never());
    f.wire.wait("job.started", 1).await;
    pause.notify_one();
    f.wire.wait("route.account_for", 2).await;
    admit_second
        .send(serde_json::from_slice(&grant(&f.wire.calls("route.account_for")[1])).unwrap())
        .unwrap();
    let err = task.await.unwrap().unwrap_err();
    assert_eq!(
        image_codes(&err),
        ["timed_out", "timed_out", "queue_full", "queue_full"]
    );
    let detail = err.detail.unwrap();
    assert_eq!(detail["pending_images"], 1);
    assert!(detail.get("retry_after_ms").is_none());
    assert_eq!(
        detail["failures"][2],
        json!({"position":3,"code":"queue_full","retry_after_ms":5000})
    );
    assert_eq!(f.wire.count("job.started"), 1);
}

#[tokio::test(start_paused = true)]
async fn duplicate_and_missing_provider_selections_never_submit() {
    for reverse in [false, true] {
        for absent in [false, true] {
            let f = Fixture::new(true, Config::default());
            {
                let mut bindings = f.image.lane.bindings.write().unwrap();
                let mut other = bindings[0].clone();
                other.engine.local = false;
                other.account_provider = "other".into();
                bindings.push(other);
                if reverse {
                    bindings.reverse();
                }
            }
            if absent {
                let mut reply = decision(true);
                reply["result"]["engine"]
                    .as_object_mut()
                    .unwrap()
                    .remove("provider");
                f.wire.set("route.select", [Answer::Json(reply)]);
            }
            let err = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
            assert_eq!(
                err.code,
                if absent {
                    "route_unavailable"
                } else {
                    "internal_error"
                }
            );
            assert!(err.detail.unwrap().get("failures").is_none());
            assert_eq!(f.wire.count("route.account_for"), 0);
            assert_eq!(f.wire.count("job.started"), 0);
        }
    }
}

#[test]
fn pinned_select_request_uses_scalar_privacy_and_only_format_requirements() {
    let pinned: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/image-tool-peer-contracts/select-media.request.json"
    ))
    .unwrap();
    assert_eq!(
        json!({"method":"route.select","params":select_request(None, false)}),
        pinned
    );
    let want = json!({"consumer":"colliculus.image","kind":"image","privacy":"local_only","requirements":{"format":"image/png"}});
    assert_eq!(
        serde_json::to_value(select_request(Some("image/png"), true)).unwrap(),
        want
    );
}

#[tokio::test(start_paused = true)]
async fn format_requirements_refusal_does_not_buy_jobs() {
    let f = Fixture::new(false, Config::default());
    f.wire.set(
        "route.select",
        [Answer::Refusal(
            json!({"code":"no_engine","detail":{"filter":"requirements"}}),
        )],
    );
    let error = f
        .invoke(
            Some(&scope(false)),
            json!({"prompt":"A fox","format":"webp"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "no_engine_for_format");
    assert_eq!(error.detail.unwrap(), json!({"retryable":false}));
    assert_eq!(f.wire.count("route.account_for"), 0);
}

#[tokio::test(start_paused = true)]
async fn submit_refusal_retry_hint_is_per_position_not_partial_success_text() {
    for (first, partial) in [
        (Ok(output()), true),
        (Err(failure("vendor_refused")), false),
    ] {
        let f = Fixture::new(false, Config::default());
        f.runner
            .script
            .lock()
            .unwrap()
            .push_back((Some(Duration::ZERO), first, None));
        f.wire.set(
            "route.account_for",
            [
                Answer::Default,
                Answer::Refusal(json!({"code":"admission_lapsed","detail":{"retry_after_ms":17}})),
            ],
        );
        let result = f
            .invoke(Some(&scope(false)), json!({"prompt":"A fox","count":3}))
            .await;
        if partial {
            let body = result.unwrap();
            assert!(body["positions"][0]["job_id"].is_string());
            assert_eq!(body["positions"][1], json!({"code":"route_unavailable"}));
            assert_eq!(body["positions"][2], json!({"code":"route_unavailable"}));
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "vendor_refused");
            let detail = error.detail.unwrap();
            for position in 2..=3 {
                assert_eq!(
                    detail["failures"][position - 1],
                    json!({"position":position,"code":"route_unavailable","retry_after_ms":17})
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn vendor_failure_mapping_preserves_only_classified_allowlisted_codes() {
    for (lane, mapped, classified, expected_code) in [
        (
            "vendor_rate_limited",
            "vendor_unavailable",
            Some("rate.limit"),
            Some("rate.limit"),
        ),
        ("vendor_unavailable", "vendor_unavailable", None, None),
        (
            "vendor_refused",
            "vendor_refused",
            Some("SAFE:REFUSAL"),
            Some("SAFE:REFUSAL"),
        ),
        ("vendor_refused", "vendor_refused", None, None),
        (
            "vendor_refused",
            "vendor_refused",
            Some("not a provider code"),
            None,
        ),
        ("vendor_billing", "vendor_billing", None, None),
        ("credential_invalid", "engine_unavailable", None, None),
        (
            "vendor_malformed_reply",
            "bad_output",
            Some("malformed"),
            None,
        ),
        ("engine_empty_result", "bad_output", None, None),
        ("module_restarted", "internal_error", None, None),
        ("novel_code", "internal_error", None, None),
    ] {
        let f = Fixture::new(true, Config::default());
        let failure = failure(lane)
            .with_retry_after_ms(700)
            .with_detail([("provider_code".into(), "SAFE:REFUSAL".into())].into());
        f.runner
            .script
            .lock()
            .unwrap()
            .push_back((Some(Duration::ZERO), Err(failure), classified));
        let error = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
        assert_eq!(error.code, mapped);
        assert!(!error.message.contains("vendor message"));
        let detail = error.detail.unwrap();
        let first = &detail["failures"][0];
        assert_eq!(first["vendor_code"].as_str(), expected_code);
        assert!(detail.get("billed_images").is_none());
        if mapped == "vendor_unavailable" {
            assert_eq!(detail["retryable"], true);
            assert_eq!(detail["retry_after_ms"], 700);
            assert_eq!(first["retry_after_ms"], 700);
        }
    }
}

#[test]
fn lane_mapping_and_top_code_precedence_are_position_based() {
    use cortexkit_role_media::errors::{Refusal, RefusalDetail};
    for (lane, field, code) in [
        ("queue_full", "", Code::QueueFull),
        ("lane_paused", "", Code::LanePaused),
        ("unsupported", "input.size", Code::UnsupportedAspect),
        ("unsupported", "model", Code::InternalError),
        ("unsupported", "input.quality", Code::InternalError),
        ("unsupported", "input.format", Code::InternalError),
        ("invalid_params", "", Code::InternalError),
        ("client_job_id_reuse", "", Code::InternalError),
        ("storage_error", "", Code::InternalError),
    ] {
        let detail = RefusalDetail::new(RefusalClass::Permanent)
            .with_members([("field".into(), field.into())].into());
        assert_eq!(
            PositionFailure::submit(Refusal::new(lane.into(), "private".into(), detail)).code,
            code
        );
    }
    for (second, billed, expected) in [
        (Code::BadOutput, 0, "vendor_refused"),
        (Code::ReplyTooLarge, 1, "reply_too_large"),
    ] {
        let spend = Spend {
            billed_images: billed,
            pending_images: 0,
        };
        let err = ImageError::undelivered(&[Code::VendorRefused.into(), second.into()], spend).0;
        assert_eq!(err.code, expected);
        assert_eq!(image_codes(&err), ["vendor_refused", second.as_str()]);
        assert_eq!(err.detail.unwrap()["retryable"], false);
    }
    for billed in [0, 1] {
        let spend = Spend {
            billed_images: billed,
            pending_images: 0,
        };
        let err = ImageError::undelivered(&[Code::ArtifactUnavailable.into()], spend).0;
        assert_eq!(err.detail.unwrap()["retryable"], billed == 0);
    }
}
