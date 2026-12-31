//! The `openai_live` token path against a fake GPT-Live engine whose create
//! and join follow the shapes in OpenAI's Live docs (`POST /v1/live/sessions`
//! answers 201 with `session.id` and `transport.sdp`; the server connection
//! is `/live/sessions/{id}/attach`). Ids, offers and answers are invented.

use super::super::*;
use crate::{
    budget::tests::{fill_outage_allowance, key_limit, limit, Answer, Fake as BudgetFake},
    context::DirectoryInputs,
    peers::fake::{
        RecordingContextInputs, RecordingVault, RoutingPeerFake, RunnerFake, RunnerReply,
    },
    vault::ScopedVault,
};
use colliculus_core::{
    catalog::Rate,
    realtime::{OpenaiLiveAttach, OpenaiLiveBinding},
};
use colliculus_engines::{
    engine::ClassifiedOutcome as Outcome,
    openai_live::{
        AnswerSdp, Command, CreateError, CreateRequest, Created, JoinRequest, LiveConnection,
        LiveEvent, LiveSender, LiveUsage, OpenaiLiveEngine, MODEL,
    },
};
use cortexkit_role_budget::Verdict;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    PROVIDES, REQUIRED_OPS,
};
use cortexkit_role_media::{errors::Failure, usage::UsageRecord};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;

pub(in crate::realtime::calls::tests) const PRINCIPAL: &str = "reserved:callosum";
pub(in crate::realtime::calls::tests) const AGENT: &str = "invented-agent";
pub(super) const CALL: &str = "invented-call";
const NOW: u64 = 1_003;
pub(in crate::realtime::calls::tests) const TTL: u64 = 120_000;
pub(super) const HOLD: &str = "fixture-hold";
const BASE: &str = "https://api.openai.com/v1";
const HEADER: &str = "X-Fixture-Live";
// Offers and answers use documentation address ranges only.
pub(in crate::realtime::calls::tests) const OFFER: &str =
    "v=0\r\no=- 1 2 IN IP4 192.0.2.10\r\ns=-\r\n";
const OTHER_OFFER: &str = "v=0\r\no=- 5 6 IN IP4 192.0.2.11\r\ns=-\r\n";
const ANSWER: &str = "v=0\r\no=- 3 4 IN IP4 198.51.100.7\r\ns=-\r\n";
pub(super) const SESSION: &str = "live_invented";
// Per-second prices in nanodollars, near OpenAI's $0.05 a minute for audio
// and $0.02 a minute more for the camera.
const AUDIO_RATE: u64 = 833_334;
const VIDEO_RATE: u64 = 333_334;

struct Seen {
    header: String,
    base: String,
    instructions: String,
    history: String,
    voice: String,
    offer: String,
}

pub(super) struct Vendor {
    store: RealtimeStore,
    raw: Arc<Mutex<Store>>,
    lane: Lane,
    routing: RecordingRoutingPeer,
    creates: Mutex<Vec<Seen>>,
    create_reply: Mutex<Option<CreateError>>,
    pub(super) hold_create: AtomicBool,
    pub(super) unchecked_start: AtomicBool,
    pub(super) create_entered: Notify,
    pub(super) create_release: Notify,
    // Raised by the create, so a later store write fails.
    break_store_on_create: AtomicBool,
    pub(super) joins: AtomicUsize,
    pub(super) commands: Arc<Mutex<Vec<Command>>>,
    /// Sends events on the joined server connection.
    pub(super) live_events: Mutex<Option<tokio::sync::mpsc::UnboundedSender<LiveEvent>>>,
    /// `session.close` gets no `session.closed` until a test sends one.
    pub(super) quiet_close: Arc<AtomicBool>,
    /// The final usage `session.closed` carries; none by default.
    pub(super) close_usage: Arc<Mutex<Option<LiveUsage>>>,
    /// Drops the joined server connection, as a network failure would.
    pub(super) disconnect: Arc<Notify>,
    /// How long each join takes before it answers.
    pub(super) join_delay: Mutex<Duration>,
    pub(super) join_failures: AtomicUsize,
}

impl Vendor {
    fn row(&self) -> Record {
        self.store
            .openai_live_binding(PRINCIPAL, CALL)
            .unwrap()
            .unwrap()
    }
}

#[async_trait]
impl OpenaiLiveEngine for Vendor {
    async fn create(&self, request: CreateRequest<'_>) -> Result<Created, CreateError> {
        // Everything before the create has succeeded and is recorded.
        let row = self.row();
        let binding = live(&row);
        assert!(binding.attached.is_none() && !row.terminal);
        if self.unchecked_start.load(Ordering::SeqCst) {
            assert!(binding.hold_id.is_none());
            assert!(row.usage.budget_request_id.is_none());
        } else {
            assert_eq!(
                binding.hold_id.as_ref().map(|hold| hold.id.as_str()),
                Some(HOLD)
            );
            assert!(row.usage.budget_request_id.is_some());
        }
        assert!(row.forks[0].fork_id.starts_with("fixture-fork-"));
        assert_eq!(self.lane.in_use(), 1);
        assert_eq!(self.routing.calls().last().unwrap().0, "route.account_for");
        self.creates.lock().unwrap().push(Seen {
            header: request.credential.auth.header.clone(),
            base: request.base_url.into(),
            instructions: request.instructions.into(),
            history: request.history.into(),
            voice: request.voice.into(),
            offer: request.offer_sdp.into(),
        });
        if self.hold_create.load(Ordering::SeqCst) {
            self.create_entered.notify_one();
            self.create_release.notified().await;
        }
        if self.break_store_on_create.load(Ordering::SeqCst) {
            self.store_sql(
                "CREATE TRIGGER fail_writes BEFORE UPDATE ON realtime_records \
                 BEGIN SELECT RAISE(ABORT, 'invented failure'); END;",
            );
        }
        match self.create_reply.lock().unwrap().take() {
            Some(error) => Err(error),
            None => Ok(Created {
                session_id: SESSION.into(),
                answer_sdp: AnswerSdp::new(ANSWER.into()),
            }),
        }
    }

    async fn join(
        &self,
        request: JoinRequest<'_>,
    ) -> Result<Box<dyn LiveConnection>, EngineFailure> {
        assert_eq!(request.session_id, SESSION);
        assert_eq!(request.base_url, BASE);
        assert_eq!(request.credential.auth.header, HEADER);
        // The call is attached before its server connection is joined.
        assert!(live(&self.row()).attached.is_some());
        self.joins.fetch_add(1, Ordering::SeqCst);
        let delay = *self.join_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        let failures = self.join_failures.load(Ordering::SeqCst);
        if failures > 0 {
            self.join_failures
                .store(failures.saturating_sub(1), Ordering::SeqCst);
            return Err(vendor_error(Outcome::Unavailable));
        }
        let (events, receive) = tokio::sync::mpsc::unbounded_channel();
        *self.live_events.lock().unwrap() = Some(events.clone());
        Ok(Box::new(Connection {
            disconnect: self.disconnect.clone(),
            events: receive,
            sender: Arc::new(Sender {
                commands: self.commands.clone(),
                events,
                quiet_close: self.quiet_close.clone(),
                close_usage: self.close_usage.clone(),
            }),
        }))
    }
}

impl Vendor {
    pub(super) fn created(&self) -> usize {
        self.creates.lock().unwrap().len()
    }

    fn store_sql(&self, sql: &str) {
        self.raw
            .lock()
            .unwrap()
            .connection()
            .execute_batch(sql)
            .unwrap();
    }
}

struct Connection {
    disconnect: Arc<Notify>,
    events: tokio::sync::mpsc::UnboundedReceiver<LiveEvent>,
    sender: Arc<Sender>,
}

#[async_trait]
impl LiveConnection for Connection {
    fn sender(&self) -> Arc<dyn LiveSender> {
        self.sender.clone()
    }

    async fn next_event(&mut self) -> Option<LiveEvent> {
        tokio::select! {
            event = self.events.recv() => event,
            _ = self.disconnect.notified() => None,
        }
    }
}

struct Sender {
    commands: Arc<Mutex<Vec<Command>>>,
    events: tokio::sync::mpsc::UnboundedSender<LiveEvent>,
    quiet_close: Arc<AtomicBool>,
    close_usage: Arc<Mutex<Option<LiveUsage>>>,
}

#[async_trait]
impl LiveSender for Sender {
    async fn send(&self, command: Command) -> Result<String, EngineFailure> {
        let mut commands = self.commands.lock().unwrap();
        // OpenAI answers `session.close` with `session.closed`.
        if command == Command::Close && !self.quiet_close.load(Ordering::SeqCst) {
            let _ = self.events.send(LiveEvent::Closed {
                reason: Some("close_requested".into()),
                usage: self.close_usage.lock().unwrap().clone(),
            });
        }
        commands.push(command);
        Ok(format!("invented-event-{}", commands.len()))
    }
}

fn vendor_error(outcome: Outcome) -> EngineFailure {
    EngineFailure::Classified {
        outcome,
        message: "fixture failure".into(),
        provider_code: None,
        retry_after_ms: None,
    }
}

fn live(record: &Record) -> &OpenaiLiveBinding {
    match &record.work {
        Work::OpenaiLive(binding) => binding,
        _ => panic!("not an openai_live record"),
    }
}

pub(in crate::realtime::calls::tests) struct LiveFixture {
    pub(in crate::realtime::calls::tests) calls: Arc<Calls>,
    pub(in crate::realtime::calls::tests) lane: Lane,
    pub(super) budget: Arc<BudgetFake>,
    clock: Arc<TestClock>,
    pub(super) vendor: Arc<Vendor>,
    pub(in crate::realtime::calls::tests) runner: RunnerFake,
    pub(super) display: RunnerFake,
    pub(in crate::realtime::calls::tests) inputs: Arc<RecordingContextInputs>,
    pub(in crate::realtime::calls::tests) routing: RecordingRoutingPeer,
    routing_fake: Box<RoutingPeerFake>,
    pub(super) vault: Arc<RecordingVault>,
    pub(super) trust: Arc<crate::catalog::fake::ScriptedTrust>,
    entry: CatalogEntry,
}

impl LiveFixture {
    pub(super) fn with_call_delivery(
        mut self,
        peer: Arc<crate::peers::fake::CallDeliveryFake>,
    ) -> Self {
        Arc::get_mut(&mut self.calls)
            .unwrap()
            .front
            .as_mut()
            .unwrap()
            .call_delivery = Some(peer);
        self
    }

    pub(in crate::realtime::calls::tests) fn new(budget: Arc<BudgetFake>) -> Self {
        let mut store = Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        let row = colliculus_engines::rows::compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.provider == "openai" && row.engine.model == MODEL)
            .unwrap();
        let mut entry = CatalogEntry {
            decommissioned: false,
            wire_api: Some(BASE.into()),
            price_states: Default::default(),
            pricing: Default::default(),
        };
        for (rate, units) in [
            ("rate.input_audio.per_second", AUDIO_RATE),
            ("rate.input_video.per_second", VIDEO_RATE),
        ] {
            entry.price_states.insert(rate.into(), "priced".into());
            entry.pricing.usd.insert(
                rate.into(),
                Rate {
                    units,
                    exponent: 9,
                    per: 1,
                },
            );
        }
        apply(
            &store,
            "openai",
            MODEL,
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(0),
                value: CatalogValue::Entry(entry.clone()),
            },
        )
        .unwrap();
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(TestClock(AtomicU64::new(NOW)));
        let routing = RecordingRoutingPeer::new();
        let routing_fake = RoutingPeerFake::new(routing.clone());
        routing.advance_clock(NOW);
        routing.set_admission_ttl_ms(TTL);
        let vault = Arc::new(RecordingVault::new());
        let trust = crate::catalog::fake::ScriptedTrust::verified();
        vault.set_default_descriptor(KeyDescriptor {
            hosts: Some(vec!["api.openai.com".into()]),
            auth: Some(AuthDescriptor {
                header: HEADER.into(),
                scheme: AuthScheme::Bearer,
            }),
            invalid_key: None,
        });
        let inputs = Arc::new(RecordingContextInputs::new());
        script_context(&inputs);
        let config = Config::from_document(&json!({
            "call_model": "openai/gpt-live-1.2",
            "call_voice_gpt_live": "halo"
        }))
        .unwrap();
        let directory = Arc::new(DirectoryInputs::new(inputs.clone()));
        let context = Arc::new(crate::context::with_directory(
            directory.clone(),
            clock.clone(),
            &config,
        ));
        let runner = RunnerFake::new();
        script_runner(&runner);
        let transport = runner.clone();
        let display = display();
        let mut calls = Calls::new(StreamInputs {
            store: store.clone(),
            clock: clock.clone(),
            routing: Arc::new(routing_fake.client()),
            vault: Arc::new(ScopedVault::new(vault.clone())),
            catalog: Arc::new(CatalogService::new(
                store.clone(),
                Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                trust.clone(),
            )),
            declared: Arc::new(std::sync::RwLock::new(vec![row.engine.clone().into()])),
            rows: vec![row],
            config,
        })
        .unwrap()
        .with_voice_front(Some(VoiceFrontInputs {
            call_delivery: None,
            directory,
            context,
            leases: inputs.clone(),
            runner: Arc::new(move |_| transport.client(Duration::from_secs(2))),
            notice_display: Arc::new(display.clone()),
        }))
        .with_budget(budget.client());
        let lane = Lane::new(std::num::NonZeroUsize::new(2).unwrap());
        let vendor = Arc::new(Vendor {
            store: RealtimeStore::new(store.clone()),
            raw: store,
            lane: lane.clone(),
            routing: routing.clone(),
            creates: Mutex::default(),
            create_reply: Mutex::default(),
            hold_create: false.into(),
            unchecked_start: false.into(),
            create_entered: Notify::new(),
            create_release: Notify::new(),
            break_store_on_create: false.into(),
            joins: 0.into(),
            join_failures: 0.into(),
            commands: Arc::default(),
            live_events: Mutex::default(),
            quiet_close: Arc::default(),
            close_usage: Arc::default(),
            disconnect: Arc::default(),
            join_delay: Mutex::default(),
        });
        *calls.openai_live_adapter.get_mut().unwrap() = Some(vendor.clone());
        Self {
            calls: Arc::new(calls),
            lane,
            budget,
            routing_fake: Box::new(routing_fake),
            clock,
            vendor,
            runner,
            display,
            inputs,
            routing,
            vault,
            trust,
            entry,
        }
    }

    pub(in crate::realtime::calls::tests) async fn token(
        &self,
        request: TokenRequest,
    ) -> Result<TokenAnswer, Refusal> {
        self.calls.token(PRINCIPAL, request, &self.lane).await
    }

    pub(in crate::realtime::calls::tests) fn record(&self) -> Option<Record> {
        self.calls
            .store
            .openai_live_binding(PRINCIPAL, CALL)
            .unwrap()
    }

    /// Moves the module's clock and routing's clock on together.
    pub(in crate::realtime::calls::tests) fn advance(&self, ms: u64) {
        self.clock.0.fetch_add(ms, Ordering::SeqCst);
        self.routing.advance_clock(ms);
    }

    pub(super) fn usage(&self) -> Vec<UsageRecord> {
        let store = self.calls.inputs.store.lock().unwrap();
        let mut statement = store
            .connection()
            .prepare("SELECT bytes FROM usage_entries")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, Vec<u8>>(0))
            .unwrap()
            .map(|body| serde_json::from_slice(&body.unwrap()).unwrap())
            .collect()
    }

    pub(in crate::realtime::calls::tests) fn runner_calls(&self, method: &str) -> usize {
        self.runner
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    pub(in crate::realtime::calls::tests) fn routes(&self, kind: &str) -> usize {
        self.routing
            .calls()
            .iter()
            .filter(|(method, body)| method == kind || body["kind"] == kind)
            .count()
    }

    fn input_calls(&self, method: &str) -> usize {
        self.inputs
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    /// The hold, the routing admission and the quick-question session are released,
    /// and the call slot is free. The head-reader lease has ended too, unless the
    /// end-of-call message is still under way and needs it.
    pub(super) async fn torn_down(&self) {
        until(|| {
            self.budget.releases.lock().unwrap().as_slice() == [HOLD]
                && self.routes("run_finished") == 1
                && self.runner_calls("session.fork_end") == 1
                && self.record().is_some_and(|record| {
                    let binding = live(&record);
                    let released = record.admission_released && record.forks.is_empty();
                    let leases_ended = self.input_calls("head_reader.end");
                    let lease = if record.end_message.is_some() {
                        binding.lease_end_pending && leases_ended == 0
                    } else {
                        !binding.lease_end_pending && leases_ended == 1
                    };
                    released && binding.hold_id.is_none() && lease
                })
        })
        .await;
        assert_eq!(self.lane.in_use(), 0);
    }

    pub(super) fn nothing_held(&self) {
        assert!(self.vendor.creates.lock().unwrap().is_empty());
        assert!(self.routing.calls().is_empty());
        assert!(self.vault.calls().is_empty());
        assert_eq!(self.lane.in_use(), 0);
        assert!(self.record().is_none());
    }
}

fn script_context(inputs: &RecordingContextInputs) {
    let replies = |value: Value, count: usize| vec![Ok(value); count];
    inputs.script(
        "agent.fleet_identity",
        replies(
            json!({"result": {
                "generation": 1, "incarnation": "fixture-directory", "logPosition": 0,
                "token": "fixture-fleet-version", "unchanged": false,
                "agents": [{"agentId": AGENT, "displayName": "Aster", "tag": "a", "labels": [],
                    "role": "assistant"}]
            }}),
            12,
        ),
    );
    inputs.script(
        "runner_head.locate",
        replies(
            json!({"result": {
                "runner_module": "invented-runner", "harness": "invented-harness",
                "session": "invented-head", "residence_epoch": 1
            }}),
            12,
        ),
    );
    inputs.script(
        "context.summaries",
        replies(
            json!({"result": {"summaries": [
                {"title": "Outline", "text": "The outline is ready for review."},
                {"title": "Topic", "text": "Chose a topic for the talk."}
            ]}}),
            4,
        ),
    );
    inputs.script(
        "context.recent",
        replies(
            json!({"result": {
                "text": "[8] U: Need an outline.\n[9] A: Working on it.",
                "tokens": 12, "from_message": 8, "through_message": 9, "summarized_through": 7
            }}),
            4,
        ),
    );
    inputs.script(
        "head_reader.board",
        replies(
            json!({"result": {"board_seq": 2, "lanes": [{
                "title": "Talk", "status": "active", "done": 1,
                "items": [{"text": "Review the outline", "state": "open"}]
            }]}}),
            4,
        ),
    );
    inputs.script(
        "head_reader.end",
        replies(json!({"result": {"ended": true}}), 4),
    );
}

/// Quick questions, hand-offs with the delivery order a voice call asks for, and
/// the `extra` groups.
pub(super) fn script_describe(runner: &RunnerFake, extra: &[&'static str]) {
    let mut groups = vec![
        "fork_answer",
        capabilities::STEER,
        capabilities::QUEUE,
        capabilities::DELIVERY_ORDER,
        capabilities::SEND_STATUS,
    ];
    groups.extend(extra);
    let ops = REQUIRED_OPS
        .iter()
        .copied()
        .chain(
            capabilities::GROUPS
                .iter()
                .filter(|(group, _)| groups.contains(group))
                .flat_map(|(_, ops)| ops.iter().copied()),
        )
        .map(str::to_owned)
        .collect();
    let description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "fixture-runner")
            .with_capabilities(groups.into_iter().map(str::to_owned).collect())
            .with_session_capabilities_from("admission")
            .with_delivery_order_modes(vec!["steer".into(), "idle_start".into()])
            .with_fork_idle_s(120);
    runner.script(
        "role.describe",
        (0..4)
            .map(|_| RunnerReply::Answer(json!(description)))
            .collect(),
    );
}

pub(in crate::realtime::calls::tests) fn script_runner(runner: &RunnerFake) {
    script_describe(runner, &[]);
    runner.script(
        "session.fork_prepare",
        (1..=4)
            .map(|n| RunnerReply::Answer(json!({"fork_id": format!("fixture-fork-{n}")})))
            .collect(),
    );
    runner.script(
        "session.fork_end",
        (0..4)
            // A fork the runner no longer knows counts as ended.
            .map(|_| RunnerReply::Refused(json!({"code": "unknown_fork"})))
            .collect(),
    );
}

pub(in crate::realtime::calls::tests) fn request(offer: Option<&str>) -> TokenRequest {
    let request = TokenRequest::new(
        CALL.into(),
        AGENT.into(),
        RealtimePurpose::VoiceFront,
        MODEL.into(),
        "invented-decision".into(),
    )
    .with_protocols(vec![CallProtocol::OpenAiLive]);
    match offer {
        Some(offer) => request.with_offer_sdp(offer.into()),
        None => request,
    }
}

pub(in crate::realtime::calls::tests) fn allow() -> Verdict {
    Verdict::allow_with_hold(HOLD, 200_000)
}

fn field(error: &Refusal) -> &str {
    error.detail.members["field"].as_str().unwrap()
}

fn expected_answer() -> TokenAnswer {
    TokenAnswer::openai_live(
        // The declared `token_max_ttl_ms`, which ends before the admission does.
        NOW + 60_000,
        "openai".into(),
        MODEL.into(),
        ANSWER.into(),
        SESSION.into(),
    )
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_call_reasks_under_a_new_id_and_card() {
    let pending = |card: &str| Verdict::Pending {
        limit: limit(),
        card_id: card.into(),
    };
    let f = LiveFixture::new(BudgetFake::new([
        pending("old-call-card"),
        pending("new-call-card"),
        allow(),
    ]));
    let mut first = request(Some(OFFER));
    first.call_id = "first-attempt".into();
    let error = f.token(first).await.unwrap_err();
    assert_eq!(error.detail.members["card_id"], "old-call-card");

    f.budget.replace_owner();
    f.calls.budget.catalog_changed().await;
    let request = request(Some(OFFER));
    let error = f.token(request.clone()).await.unwrap_err();
    assert_eq!(error.detail.members["card_id"], "new-call-card");
    assert_eq!(f.vendor.created(), 0);
    f.token(request).await.unwrap();
    let asked = f.budget.asked();
    assert_eq!(asked.len(), 3);
    assert_ne!(asked[0]["request_id"], asked[1]["request_id"]);
    assert_eq!(asked[1]["request_id"], asked[2]["request_id"]);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_call_paying_key_creates_no_session() {
    let budget = BudgetFake::new([allow(), allow()]).with_several_keys();
    let f = LiveFixture::new(budget.clone());
    f.runner.script(
        "session.fork_prepare",
        vec![RunnerReply::Delayed(
            Duration::from_secs(1),
            Box::new(RunnerReply::Answer(json!({"fork_id":"fixture-fork-slow"}))),
        )],
    );
    let token = f.token(request(Some(OFFER)));
    tokio::pin!(token);
    tokio::select! {
        _ = &mut token => panic!("the call finished before the owner changed"),
        () = budget.wait_for_calls(1) => {},
    }
    budget.replace_owner();
    f.calls.budget.catalog_changed().await;

    assert_eq!(token.await.unwrap_err().code, "spend_check_unavailable");
    assert_eq!(budget.asked().len(), 1);
    assert!(budget.releases.lock().unwrap().is_empty());
    assert!(f.vault.calls().is_empty());
    assert_eq!(f.vendor.created(), 0);
    assert_eq!(f.lane.in_use(), 0);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_paying_key_gets_its_own_check_after_twelve_seconds_of_setup() {
    for (budget, missing, silent) in [
        (BudgetFake::new([allow(), allow()]), false, false),
        (
            BudgetFake::new(Vec::<Answer>::new()).not_installed(),
            true,
            false,
        ),
        (
            BudgetFake::new([allow()]).with_limits().stays_away(),
            false,
            true,
        ),
    ] {
        let budget = budget.with_several_keys();
        let mut f = LiveFixture::new(budget.clone());
        f.vendor.unchecked_start.store(missing, Ordering::SeqCst);
        let runner = f.runner.clone();
        Arc::get_mut(&mut f.calls)
            .unwrap()
            .front
            .as_mut()
            .unwrap()
            .runner = Arc::new(move |_| runner.client(Duration::from_secs(20)));
        f.runner.script(
            "session.fork_prepare",
            vec![RunnerReply::Delayed(
                Duration::from_secs(12),
                Box::new(RunnerReply::Answer(json!({"fork_id":"fixture-fork-slow"}))),
            )],
        );

        let begun = tokio::time::Instant::now();
        let mut token = Box::pin(f.token(request(Some(OFFER))));
        if silent {
            tokio::select! {
                _ = budget.wait_for_calls(1) => {},
                _ = &mut token => panic!("the first question must precede call setup"),
            }
            fill_outage_allowance(&f.calls.budget).await;
            budget.reply(Answer::Slow);
        }
        let answer = token.await;
        let mut asked = budget.asked();
        if silent {
            asked.remove(1); // The question that used up the allowance, not part of this call.
        }
        if missing {
            assert!(asked.is_empty());
        } else {
            let mut paying = asked[0].clone();
            assert!(paying.get("credential_id").is_none());
            paying["credential_id"] = json!("fixture-credential");
            assert!(asked.len() >= 2);
            assert!(asked[1..].iter().all(|question| question == &paying));
        }
        if silent {
            assert_eq!(answer.unwrap_err().code, "spend_check_unavailable");
            assert_eq!(begun.elapsed(), Duration::from_secs(15));
            assert_eq!(f.vendor.created(), 0);
            assert_eq!(f.lane.in_use(), 0);
            until(|| f.routes("run_finished") == 1).await;
            assert_eq!(*budget.releases.lock().unwrap(), [HOLD]);
        } else {
            answer.unwrap();
            assert!(begun.elapsed() >= Duration::from_secs(12));
            assert_eq!(f.vendor.created(), 1);
        }
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_limit_gpt_live_does_not_create_after_admission_lapses_during_the_key_read() {
    struct LongerLease(Arc<dyn RoutingPeer>);

    #[async_trait]
    impl RoutingService for LongerLease {
        async fn account_for(
            &self,
            request: AccountForRequest,
        ) -> Result<AccountForAnswer, Refusal> {
            let mut answer = self.0.account_for(request).await?;
            answer.pin.lease_valid_until_ms += 60_000;
            Ok(answer)
        }

        async fn account_observe(
            &self,
            request: AccountObserveRequest,
        ) -> Result<AccountObserveAnswer, Refusal> {
            self.0.account_observe(request).await
        }
    }

    #[async_trait]
    impl RoutingPeer for LongerLease {
        async fn role_describe(
            &self,
        ) -> Result<cortexkit_role_routing::describe::RoleDescribe, Refusal> {
            self.0.role_describe().await
        }
    }

    let mut f = LiveFixture::new(BudgetFake::new([allow()]));
    f.routing.set_admission_ttl_ms(2_000);
    let routing = &mut Arc::get_mut(&mut f.calls).unwrap().inputs.routing;
    *routing = Arc::new(LongerLease(routing.clone()));
    let clock = f.clock.clone();
    f.vault.on_read(move || {
        clock.0.fetch_add(2_000, Ordering::SeqCst);
    });

    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "admission_lapsed");
    let record = f.record().unwrap();
    assert!(record.terminal);
    assert!(f.calls.now() < record.admission.pin.lease_valid_until_ms);
    assert!(live(&record).attached.is_none());
    assert_eq!(f.vault.calls().len(), 1);
    assert_eq!(f.vendor.created(), 0);
    assert!(f.usage().is_empty());
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_gpt_live_caller_drop_only_prevents_a_create_not_yet_sent() {
    for sent in [false, true] {
        let mut f = LiveFixture::new(BudgetFake::new([allow()]));
        let vault = HeldVault::install(&mut f.calls);
        f.vendor.hold_create.store(sent, Ordering::SeqCst);
        let mut token = Box::pin(f.token(request(Some(OFFER))));
        assert!(futures_util::poll!(&mut token).is_pending());
        vault.entered.notified().await;
        assert_eq!(f.vendor.created(), 0);
        assert!(!f.record().unwrap().terminal);
        if sent {
            vault.resume.notify_one();
            f.vendor.create_entered.notified().await;
        }
        drop(token);
        if sent {
            f.vendor.create_release.notify_one();
            f.token(request(Some(OFFER))).await.unwrap();
            assert_eq!(f.vendor.created(), 1);
            f.calls
                .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
                .await
                .unwrap();
        } else {
            vault.resume.notify_one();
            f.torn_down().await;
            assert!(f.record().unwrap().terminal);
            assert_eq!(f.vendor.created(), 0);
            assert!(f.usage().is_empty());
        }
        f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn each_request_for_a_call_reads_the_directory_once() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let handler = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL).await;
    let request = json!({"method":"realtime.token","params":request(Some(OFFER))});
    let request = serde_json::to_vec(&request).unwrap();
    // The first request checks and names the Fonso; the second is a repeat.
    for reads in 1..=2 {
        let reply = handler.request_as(PRINCIPAL, &request).await;
        assert!(matches!(reply, subc_client_rs::HandlerOutcome::Response(_)));
        for method in ["agent.fleet_identity", "enumerate", "catalog_list"] {
            assert_eq!(f.input_calls(method), reads, "{method}");
        }
    }
    {
        let created = f.vendor.creates.lock().unwrap();
        assert_eq!(created.len(), 1);
        assert!(created[0]
            .instructions
            .starts_with("You are Aster, a Fonso"));
    }
    f.calls.shutdown().await;
}

#[tokio::test]
async fn gpt_live_call_is_created_attached_and_answered_after_the_join() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let request = request(Some(OFFER)).with_languages(vec!["en-ES".into(), "tr-TR".into()]);
    let answer = f.token(request).await.unwrap();
    assert_eq!(answer, expected_answer());
    assert_eq!(answer.protocol, CallProtocol::OpenAiLive);
    assert!(answer.token.is_empty() && answer.token_ref.is_empty());
    assert!(answer.connect_url.is_none());

    // Spend hold for one minute: audio and camera, each for 60 seconds.
    let held = f.budget.requests.lock().unwrap()[0].clone();
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(held.est_cost_nanos, 60 * (AUDIO_RATE + VIDEO_RATE));
    assert_eq!(
        Some(held.est_cost_nanos),
        crate::budget::gpt_live_minute(&f.entry)
    );

    let seen = f.vendor.creates.lock().unwrap().pop().unwrap();
    assert!(f.vendor.creates.lock().unwrap().is_empty());
    assert_eq!(
        (
            seen.header.as_str(),
            seen.base.as_str(),
            seen.voice.as_str()
        ),
        (HEADER, BASE, "halo")
    );
    assert_eq!(seen.offer, OFFER);
    assert!(seen.instructions.starts_with("You are Aster, a Fonso"));
    assert!(seen
        .instructions
        .contains("The person's language is English."));
    assert!(seen.instructions.contains("Chose a topic for the talk."));
    assert!(seen.instructions.contains("Review the outline"));
    assert!(seen
        .history
        .ends_with("[8] U: Need an outline.\n[9] A: Working on it."));
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 1);

    let record = f.record().unwrap();
    let binding = live(&record);
    assert!(!record.terminal && record.admission_served);
    assert_eq!(
        binding.offer_sha256,
        format!("{:x}", Sha256::digest(OFFER.as_bytes()))
    );
    let attached = binding.attached.clone().unwrap();
    assert_eq!(attached.vendor_session_id.as_deref(), Some(SESSION));
    assert_eq!(attached.answer.as_ref().unwrap().expose(), ANSWER);
    assert_eq!(
        record.usage.budget_request_id.as_deref(),
        Some(f.budget.requests.lock().unwrap()[0].request_id.as_str())
    );
    // The offer and answer never show in Debug output.
    let debug = format!("{record:?} {answer:?}");
    assert!(!debug.contains("192.0.2.10") && !debug.contains("198.51.100.7"));
    assert_eq!(f.lane.in_use(), 1);

    // Routing knows the call by the caller and the call id alone.
    let asked = f.routing.calls();
    let (_, asked) = asked
        .iter()
        .find(|(method, _)| method == "route.account_for")
        .unwrap();
    let identity = format!(r#"{{"call_id":"{CALL}","principal":"{PRINCIPAL}"}}"#);
    let key = format!("call:{:x}", Sha256::digest(identity));
    assert_eq!(asked["conversation_key"], key.as_str());
    let admission_id = asked["admission_id"].as_str().unwrap();
    assert!(admission_id.starts_with(&format!("{key}/t/")));
    assert_eq!(admission_id.len(), 104);

    // Routing learns once that the admission's work started.
    until(|| f.routes("admission_started") == 1).await;
    let started = f
        .routing
        .calls()
        .into_iter()
        .find(|(_, body)| body["kind"] == "admission_started")
        .unwrap()
        .1;
    assert_eq!(
        started["admission_id"],
        record.admission.admission.id.as_str()
    );
    assert_eq!(started["run_id"], CALL);

    let watch = f
        .calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Started);
    assert!(watch.replay.is_empty());
    assert!(f.vendor.commands.lock().unwrap().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test]
async fn equal_repeats_return_the_stored_answer_without_a_second_create() {
    let f = Arc::new(LiveFixture::new(BudgetFake::new([allow()])));
    f.vendor.hold_create.store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let f = f.clone();
        async move { f.token(request(Some(OFFER))).await }
    });
    f.vendor.create_entered.notified().await;
    // A repeat sent while the create is in flight waits for its outcome.
    let during = tokio::spawn({
        let f = f.clone();
        async move { f.token(request(Some(OFFER))).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!during.is_finished());
    f.vendor.create_release.notify_one();
    assert_eq!(first.await.unwrap().unwrap(), expected_answer());
    assert_eq!(during.await.unwrap().unwrap(), expected_answer());
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap(),
        expected_answer()
    );
    assert_eq!(f.vendor.creates.lock().unwrap().len(), 1);
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.routes("route.account_for"), 1);
    assert!(!f.record().unwrap().terminal);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn protocol_and_member_repeats_end_nothing() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.token(request(Some(OFFER))).await.unwrap();
    let mut unoffered = request(Some(OTHER_OFFER));
    unoffered.protocols = Some(vec![CallProtocol::GeminiLive]);
    let error = f.token(unoffered).await.unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(
        (
            error.detail.members["protocol"].as_str(),
            error.detail.members["model"].as_str()
        ),
        (Some("openai_live"), Some(MODEL))
    );
    let mut other_agent = request(Some(OTHER_OFFER));
    other_agent.agent_id = "other-agent".into();
    let error = f.token(other_agent).await.unwrap_err();
    assert_eq!(error.code, "call_id_reuse");
    assert!(!f.record().unwrap().terminal);
    assert!(f.vendor.commands.lock().unwrap().is_empty());
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap(),
        expected_answer()
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn a_different_or_absent_offer_ends_the_call_and_its_session() {
    for offer in [Some(OTHER_OFFER), None, Some("not an offer")] {
        let f = LiveFixture::new(BudgetFake::new([allow()]));
        f.token(request(Some(OFFER))).await.unwrap();
        assert_eq!(
            f.token(request(offer)).await.unwrap_err().code,
            "call_id_reuse"
        );
        assert_eq!(*f.vendor.commands.lock().unwrap(), [Command::Close]);
        let record = f.record().unwrap();
        assert!(record.terminal);
        let ended = f
            .calls
            .store
            .call_ended_answer(PRINCIPAL, CALL)
            .unwrap()
            .unwrap();
        assert_eq!(ended.failure, None);
        let usage = f.usage();
        assert_eq!(usage.len(), 1);
        assert!(usage[0].incomplete && usage[0].status == UsageStatus::Ended);
        f.torn_down().await;
        // An ended call refuses every later request, equal offers included.
        assert_eq!(
            f.token(request(Some(OFFER))).await.unwrap_err().code,
            "call_id_reuse"
        );
        assert_eq!(f.vendor.creates.lock().unwrap().len(), 1);
        assert_eq!(*f.vendor.commands.lock().unwrap(), [Command::Close]);
        f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn offer_refusals_hold_nothing_and_leave_the_call_id_free() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let oversized = format!("v=0\r\n{}", "a".repeat(65_536));
    for offer in [
        None,
        Some("o=- 1 2 IN IP4 192.0.2.10"),
        Some(oversized.as_str()),
    ] {
        let error = f.token(request(offer)).await.unwrap_err();
        assert_eq!(
            (error.code.as_str(), field(&error)),
            ("invalid_params", "offer_sdp")
        );
        assert!(!format!("{error:?}").contains("192.0.2.10"));
    }
    let mut unoffered = request(Some(OFFER));
    unoffered.protocols = None;
    let error = f.token(unoffered).await.unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["protocol"], "openai_live");
    assert_eq!(error.detail.members["model"], MODEL);
    assert!(f.budget.requests.lock().unwrap().is_empty());
    assert!(f.runner.calls().is_empty());
    f.nothing_held();
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap(),
        expected_answer()
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn an_approval_counts_for_the_next_attempt_at_the_call() {
    let pending = |card: &str| Verdict::Pending {
        limit: limit(),
        card_id: card.into(),
    };
    let f = LiveFixture::new(BudgetFake::new([
        pending("fixture-card"),
        pending("other-card"),
        allow(),
    ]));
    let mut first = request(Some(OTHER_OFFER));
    first.call_id = "first-attempt".into();
    first.decision_id = "first-decision".into();
    let error = f.token(first.clone()).await.unwrap_err();
    assert_eq!(error.detail.members["card_id"], "fixture-card");
    // A call to another Fonso isn't what the card asks about.
    first.agent_id = "other-agent".into();
    let error = f.token(first).await.unwrap_err();
    assert_eq!(error.detail.members["card_id"], "other-card");

    // An app starts every attempt with a new id, offer and decision.
    f.token(request(Some(OFFER))).await.unwrap();
    let asked = f.budget.asked();
    assert_eq!(asked[2]["request_id"], asked[0]["request_id"]);
    assert_ne!(asked[1]["request_id"], asked[0]["request_id"]);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn refused_spend_fork_slot_or_admission_creates_no_session() {
    // Spend limit: no fork, no admission.
    let f = LiveFixture::new(BudgetFake::new([Verdict::Pending {
        limit: limit(),
        card_id: "fixture-card".into(),
    }]));
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert!(f.runner.calls().is_empty());
    f.nothing_held();

    // The quick-question session is refused: the hold is released.
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.runner.script(
        "session.fork_prepare",
        vec![RunnerReply::Refused(json!({"code": "fork_refused"}))],
    );
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "front_unavailable");
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    f.nothing_held();

    // No call slot: the hold and the quick-question session end.
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let occupied = [f.lane.acquire().unwrap(), f.lane.acquire().unwrap()];
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "realtime_lane_full");
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.runner_calls("session.fork_end"), 1);
    drop(occupied);
    f.nothing_held();

    // Routing refuses the admission: the hold and the quick-question session
    // end, and nothing recorded keeps the call id from a later request.
    let f = LiveFixture::new(BudgetFake::new([allow(), allow()]).with_unused_release());
    f.routing
        .refuse_next(json!({"code":"account_hold", "message":"fixture refusal",
        "detail":{"class":"transient","until_ms":2000}}));
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "routing_refused");
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(
        f.budget.release_params(),
        [json!({"hold_id":HOLD,"nothing_sent":true})]
    );
    assert_eq!(f.runner_calls("session.fork_end"), 1);
    assert!(f.vendor.creates.lock().unwrap().is_empty());
    assert!(f.vault.calls().is_empty());
    assert!(f.record().is_none());
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap(),
        expected_answer()
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn with_several_keys_a_new_call_asks_about_the_chosen_one_before_its_key_is_read() {
    let no_room = Verdict::Refuse {
        limit: key_limit("fixture-credential"),
    };
    let budget = BudgetFake::new([allow(), no_room, Verdict::allow(), allow()]);
    let f = LiveFixture::new(budget.with_several_keys());
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["limit"]["id"], "fixture-credential");
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.runner_calls("session.fork_end"), 1);
    until(|| f.routes("run_finished") == 1).await;
    assert!(f.vendor.creates.lock().unwrap().is_empty());
    assert!(f.vault.calls().is_empty());
    assert!(f.record().is_none());
    assert_eq!(f.lane.in_use(), 0);

    // Nothing keeps the call id from another try. No other limit applies then, so
    // only the question about the key brings the hold.
    f.token(request(Some(OFFER))).await.unwrap();
    let asked = f.budget.asked();
    assert_eq!(asked.len(), 4);
    for pair in asked.chunks(2) {
        assert!(pair[0].get("credential_id").is_none());
        let mut repeat = pair[0].clone();
        repeat["credential_id"] = json!("fixture-credential");
        assert_eq!(pair[1], repeat);
    }
    let record = f.record().unwrap();
    assert_eq!(
        live(&record).hold_id.as_ref().map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    assert_eq!(
        record.usage.budget_request_id.as_deref(),
        asked[2]["request_id"].as_str()
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn budget_other_key_openai_uses_only_the_replacement() {
    let f = LiveFixture::new(
        BudgetFake::new([
            allow(),
            Verdict::Refuse {
                limit: key_limit("fixture-credential"),
            },
            allow(),
        ])
        .with_several_keys(),
    );
    f.routing_fake.offer_other_key();
    f.vault.allow_default_for("second-reference");
    let req = request(Some(OFFER));
    f.token(req.clone()).await.unwrap();
    let record = f.record().unwrap();
    assert_eq!(
        record.usage.credential_ref.as_deref(),
        Some("second-reference")
    );
    let asked = f.budget.asked();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[2]["credential_id"], "second-reference");
    assert_eq!(asked[0]["request_id"], asked[2]["request_id"]);
    let first = f
        .routing
        .calls()
        .into_iter()
        .find(|(method, _)| method == "route.account_for")
        .unwrap()
        .1;
    until(|| f.routing_fake.unused_admissions().len() == 1).await;
    assert_eq!(
        f.routing_fake.unused_admissions(),
        [first["admission_id"].as_str().unwrap()]
    );
    let reads = f.vault.calls();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|read| matches!(read,
        crate::peers::fake::VaultCall::GetScoped { credential_id } if credential_id == "second-reference"
    )));
    assert_eq!(f.vendor.creates.lock().unwrap().len(), 1);
    f.token(req).await.unwrap();
    assert_eq!(f.budget.asked(), asked);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn budget_other_key_openai_stops_on_exhaustion_wider_limit_or_pending() {
    use crate::budget::tests::OtherKeyDenial as Denial;
    let mut baseline = None;
    for (offered, denial) in Denial::CASES {
        let script = std::iter::once(allow()).chain(denial.verdicts("fixture-credential"));
        let f = LiveFixture::new(BudgetFake::new(script).with_several_keys());
        if offered {
            f.routing_fake.offer_other_key();
        }
        let error = f.token(request(Some(OFFER))).await.unwrap_err();
        let (routes, checks) = denial.questions(offered);
        assert_eq!(f.routes("route.account_for"), routes);
        assert_eq!(f.budget.asked().len(), checks + 1);
        match (offered, denial) {
            (false, _) => baseline = Some(serde_json::to_vec(&error).unwrap()),
            (true, Denial::Exhausted) => {
                assert_eq!(Some(serde_json::to_vec(&error).unwrap()), baseline)
            }
            (_, Denial::Wider) => assert_eq!(error.detail.members["limit"]["scope"], "overall"),
            (_, Denial::Pending) => assert_eq!(error.detail.members["card_id"], "fixture-card"),
        }
        assert!(f.vault.calls().is_empty());
        assert!(f.vendor.creates.lock().unwrap().is_empty());
        f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn a_store_write_failing_after_the_create_gives_storage_unavailable() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.vendor.break_store_on_create.store(true, Ordering::SeqCst);
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "storage_unavailable");
    assert_eq!(f.vendor.creates.lock().unwrap().len(), 1);
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 0);
    f.calls.shutdown().await;
}

/// The ended answer and watch of a call that ended after its create.
async fn ended_after_create(f: &LiveFixture, failure: &str) {
    let record = f.record().unwrap();
    assert!(record.terminal);
    assert!(live(&record).attached.is_some());
    let ended = f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.failure.as_ref().map(|f: &Failure| f.code.as_str()),
        Some(failure)
    );
    let usage = f.usage();
    assert_eq!(usage.len(), 1);
    assert!(usage[0].incomplete && usage[0].status == UsageStatus::Ended);
    assert!(usage[0].failure.is_none());
    let watch = f
        .calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Started);
    assert_eq!(watch.replay.len(), 1);
    assert_eq!(watch.replay[0].event_type, WatchType::Ended);
    assert_eq!(
        watch.replay[0].failure.as_ref().map(|f| f.code.as_str()),
        Some(failure)
    );
    f.torn_down().await;
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap_err().code,
        "call_id_reuse"
    );
    assert_eq!(f.vendor.creates.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_unknown_create_outcome_ends_the_call_and_consumes_the_call_id() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    *f.vendor.create_reply.lock().unwrap() =
        Some(CreateError::Unknown(vendor_error(Outcome::MalformedReply)));
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "vendor_unavailable");
    assert_eq!(
        live(&f.record().unwrap()).attached,
        Some(OpenaiLiveAttach {
            vendor_session_id: None,
            answer: None
        })
    );
    assert!(!f.record().unwrap().admission_served);
    ended_after_create(&f, "vendor_unavailable").await;
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 0);
    assert!(f.vendor.commands.lock().unwrap().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_join_still_failing_after_five_seconds_ends_the_call() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.vendor.join_failures.store(usize::MAX, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "vendor_unavailable");
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(3) && waited <= Duration::from_secs(5));
    assert!(f.vendor.joins.load(Ordering::SeqCst) > 1);
    // Without a server connection there is no way to close the session.
    assert!(f.vendor.commands.lock().unwrap().is_empty());
    ended_after_create(&f, "vendor_unavailable").await;
    f.calls.shutdown().await;
}

#[tokio::test]
async fn a_join_that_recovers_within_five_seconds_answers() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.vendor.join_failures.store(1, Ordering::SeqCst);
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap(),
        expected_answer()
    );
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 2);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn a_refused_create_ends_the_reserved_call_without_usage() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    *f.vendor.create_reply.lock().unwrap() =
        Some(CreateError::Refused(vendor_error(Outcome::Refused)));
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_ne!(error.code, "vendor_unavailable");
    let record = f.record().unwrap();
    assert!(record.terminal && live(&record).attached.is_none());
    assert!(f.usage().is_empty());
    assert_eq!(
        f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .err()
            .unwrap()
            .code,
        "unknown_call"
    );
    f.torn_down().await;
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap_err().code,
        "call_id_reuse"
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn the_phone_ending_a_joined_call_closes_its_session_once() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = f
        .calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap();
    let end = CallEndedRequest::new(CALL.into());
    let answer = f.calls.ended(PRINCIPAL, end.clone()).await.unwrap();
    assert_eq!(answer, CallEndedAnswer::new(CALL.into(), CallStatus::Ended));
    let event = watch.events.recv().await.unwrap();
    assert_eq!((event.event_type, event.failure), (WatchType::Ended, None));
    assert_eq!(f.calls.ended(PRINCIPAL, end).await.unwrap(), answer);
    assert_eq!(*f.vendor.commands.lock().unwrap(), [Command::Close]);
    let usage = f.usage();
    assert_eq!(usage.len(), 1);
    assert!(usage[0].incomplete);
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test]
async fn gpt_live_call_without_a_known_price_asks_without_an_estimate() {
    let f = LiveFixture::new(BudgetFake::new([allow()]).taking_unpriced());
    crate::budget::tests::forget_price(&f.calls.inputs.store.lock().unwrap(), "openai", MODEL);
    f.token(request(Some(OFFER))).await.unwrap();
    crate::budget::tests::assert_unpriced(&f.budget, 1);
    f.calls.shutdown().await;
}
