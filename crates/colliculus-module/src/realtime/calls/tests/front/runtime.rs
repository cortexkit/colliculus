use super::*;
use colliculus_engines::engine::realtime::{CallSender, ClientEvent, FunctionCall, VendorError};

mod ending;
mod handoffs;
mod logging;

#[tokio::test]
async fn bus_context_wakes_match_live_head_and_coalesce_one_pending_rebuild() {
    use crate::peers::{
        bus::{BusSession, Delivery},
        fake::bus::{RecordingBus, RecordingSettlement},
    };
    let fixture = FrontFixture::new();
    let _updates = fixture.attach_runtime().await;
    let boards = || fixture.directory.count("board");
    let recents = || fixture.directory.count("recent");
    fixture
        .handler
        .bus_wake(&board_event("not-this-agent", 1))
        .await
        .unwrap();
    turns().await;
    assert_eq!((boards(), recents()), (0, 0));
    let agent = fixture.request().agent_id;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *fixture.directory.read_gate.lock().unwrap() = Some(gate.clone());
    let session = Arc::new(BusSession::default());
    let fake = Arc::new(RecordingBus::default());
    session.install(fake.clone());
    let receipt = Arc::new(RecordingSettlement::default());
    fake.push(Delivery {
        event: Ok(board_event(&agent, 2)),
        settlement: Box::new(receipt.clone()),
    });
    let task = tokio::spawn({
        let session = session.clone();
        let handler = fixture.handler.clone();
        async move { session.run_reader(&handler).await }
    });
    // A board wake reads the board only.
    until(|| boards() == 1).await;
    assert_eq!(receipt.acks.load(Ordering::Acquire), 1);
    // Wakes during a read coalesce into one more read, of the newest change.
    for seq in 3..13 {
        fixture
            .handler
            .bus_wake(&board_event(&agent, seq))
            .await
            .unwrap();
    }
    turns().await;
    assert_eq!(boards(), 1);
    gate.add_permits(2);
    until(|| boards() == 2).await;
    turns().await;
    assert_eq!(boards(), 2);
    *fixture.directory.read_gate.lock().unwrap() = None;
    // A change the call already asked about is not read again.
    fixture
        .handler
        .bus_wake(&board_event(&agent, 12))
        .await
        .unwrap();
    turns().await;
    assert_eq!((boards(), recents()), (2, 0));
    let mut event = board_event(&agent, 0);
    for (module, name) in [("thalamus-harness", "turn_ended"), ("broca", "run.ended")] {
        event.module = module.into();
        event.event = name.into();
        event.body = br#"{"session_ref":"wrong-body"}"#.to_vec();
        event
            .headers
            .insert("session_ref".into(), "wrong-head".into());
        let count = recents();
        fixture.handler.bus_wake(&event).await.unwrap();
        turns().await;
        assert_eq!(recents(), count);
        event
            .headers
            .insert("session_ref".into(), fixture.head_reference().await);
        fixture.handler.bus_wake(&event).await.unwrap();
        until(|| recents() == count + 1).await;
        turns().await;
    }
    // The voice holds no memories, so a memory change reads nothing.
    event.module = "magic-context".into();
    event.event = "memory_changed".into();
    event.body.clear();
    event.headers = [
        ("level".into(), "project".into()),
        ("owner_id".into(), "invented-owner".into()),
        ("revision".into(), "9".into()),
    ]
    .into();
    let counts = (boards(), recents());
    fixture.handler.bus_wake(&event).await.unwrap();
    turns().await;
    assert_eq!((boards(), recents()), counts);
    task.abort();
    let _ = task.await;
    assert_eq!(
        fixture.handler.shutdown().await.unwrap_err().message,
        "context.shutdown is not implemented"
    );
}

#[derive(Default)]
pub(super) struct Sender {
    events: Mutex<Vec<(String, ClientEvent)>>,
    blocked: AtomicBool,
    fail: AtomicBool,
    entered: AtomicUsize,
    cancelled: AtomicUsize,
    gate: Notify,
}
struct Cancel<'a>(&'a Sender, bool);
impl Drop for Cancel<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
}
#[async_trait]
impl CallSender for Sender {
    async fn send(&self, event: ClientEvent) -> Result<String, EngineFailure> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let mut cancel = Cancel(self, true);
        if self.blocked.load(Ordering::SeqCst) {
            self.gate.notified().await;
        }
        cancel.1 = false;
        if self.fail.load(Ordering::SeqCst) {
            return Err(EngineFailure::Passthrough(outcome::refusal(unavailable())));
        }
        let mut events = self.events.lock().unwrap();
        let id = format!("event-{}", events.len() + 1);
        events.push((id.clone(), event));
        Ok(id)
    }
}
pub(super) struct VoiceSession {
    pub updates: mpsc::UnboundedReceiver<CallUpdate>,
    pub sender: Arc<Sender>,
}
#[async_trait]
impl CallSession for VoiceSession {
    fn sender(&self) -> Arc<dyn CallSender> {
        self.sender.clone()
    }
    async fn next_update(&mut self) -> Option<CallUpdate> {
        self.updates.recv().await
    }
    fn report(&self) -> CallReport {
        CallReport::default()
    }
    async fn hangup(&mut self) -> Result<(), EngineFailure> {
        unreachable!()
    }
}

impl FrontFixture {
    pub(super) async fn attach_runtime(&self) -> mpsc::UnboundedSender<CallUpdate> {
        let token = self.token("reader", self.request()).await.unwrap();
        self.f
            .calls
            .started(
                "reader",
                CallStartedRequest::new(
                    self.request().call_id,
                    token.token_ref,
                    "runtime-vendor".into(),
                ),
            )
            .await
            .unwrap();
        self.adapter.calls.lock().unwrap().last().unwrap().2.clone()
    }
    fn outputs(&self) -> Vec<(String, String)> {
        self.adapter
            .sender
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, event)| match event {
                ClientEvent::FunctionOutput { call_id, output } => {
                    Some((call_id.clone(), output.clone()))
                }
                _ => None,
            })
            .collect()
    }
    fn creates(&self) -> Vec<String> {
        self.adapter
            .sender
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, event)| matches!(event, ClientEvent::ResponseCreate))
            .map(|(id, _)| id.clone())
            .collect()
    }
    fn contexts(&self) -> Vec<String> {
        self.adapter
            .sender
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, event)| matches!(event, ClientEvent::SessionUpdate { .. }))
            .map(|(id, _)| id.clone())
            .collect()
    }
    /// System messages appended to the conversation, with their event ids.
    pub(super) fn appends(&self) -> Vec<(String, String)> {
        self.adapter
            .sender
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(id, event)| match event {
                ClientEvent::SystemMessage { text } => Some((id.clone(), text.clone())),
                _ => None,
            })
            .collect()
    }
    /// The session reference turn-end events carry for the agent's head.
    async fn head_reference(&self) -> String {
        let head = self
            .directory
            .locate_head(&self.request().agent_id)
            .await
            .unwrap()
            .unwrap();
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: &head.runner_module,
            harness: &head.harness,
            session: &head.session,
        })
    }
    /// The bus wake the agent's head sends when one of its turns ends.
    pub(super) async fn turn_wake(&self) {
        let reference = self.head_reference().await;
        self.handler
            .bus_wake(&crate::peers::bus::Event {
                module: "thalamus-harness".into(),
                event: "turn_ended".into(),
                version: 1,
                body: vec![],
                headers: [("session_ref".into(), reference)].into(),
            })
            .await
            .unwrap();
    }
    async fn board_wake(&self, seq: u64) {
        self.handler
            .bus_wake(&board_event(&self.request().agent_id, seq))
            .await
            .unwrap();
    }
    pub(super) fn script_recent(&self, text: &str, through: u64) {
        self.directory.recent.lock().unwrap().push_back(Ok(
            colliculus_core::context::RecentLines {
                text: text.into(),
                from_message: Some(1),
                through_message: Some(through),
                tokens: 10,
                summarized_through: Some(6),
                cut: false,
            },
        ));
    }
    fn asks(&self) -> Vec<Value> {
        self.runner
            .calls()
            .into_iter()
            .filter(|call| call.method == "session.fork_ask")
            .map(|call| call.params)
            .collect()
    }
    pub(super) async fn end_runtime(&self) {
        self.f
            .calls
            .ended("reader", CallEndedRequest::new(self.request().call_id))
            .await
            .unwrap();
    }
}
fn board_event(agent: &str, seq: u64) -> crate::peers::bus::Event {
    crate::peers::bus::Event {
        module: "prefrontal-core".into(),
        event: "board_changed".into(),
        version: 1,
        body: serde_json::to_vec(&json!({"agent_id":agent,"seq":seq})).unwrap(),
        headers: Default::default(),
    }
}
fn function(id: &str, name: &str, arguments: &str) -> CallUpdate {
    CallUpdate::FunctionCall(FunctionCall {
        response_id: "response-1".into(),
        call_id: id.into(),
        name: name.into(),
        arguments: arguments.into(),
    })
}
fn done() -> CallUpdate {
    CallUpdate::ResponseDone {
        response_id: "response-1".into(),
        usage: None,
    }
}
fn error(id: Option<&str>) -> CallUpdate {
    CallUpdate::VendorError(VendorError {
        event_id: id.map(str::to_owned),
        error_type: Some("invalid_request_error".into()),
        code: Some("invented-code".into()),
    })
}
fn answer(text: &str, finish: &str) -> RunnerReply {
    RunnerReply::Answer(
        json!({"answer":text,"finish":finish,"usage":{"steps":0,"unreported_steps":0}}),
    )
}
pub(super) async fn turns() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}
pub(super) async fn until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if predicate() {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        predicate(),
        "fake boundary did not reach the expected state"
    );
}

#[tokio::test]
async fn dispatch_deduplicates_answers_invalid_calls_and_waits_for_done() {
    let fixture = FrontFixture::new();
    fixture
        .runner
        .script("session.fork_ask", vec![answer("Looked up", "end_turn")]);
    let updates = fixture.attach_runtime().await;
    let mut watch = fixture
        .f
        .calls
        .watch("reader", WatchRequest::new(fixture.request().call_id))
        .unwrap();
    let ask = function("tool-1", "ask", r#"{"question":"What changed?"}"#);
    updates.send(ask.clone()).unwrap();
    updates.send(ask).unwrap();
    updates.send(function("tool-2", "unknown", "{}")).unwrap();
    updates
        .send(function("tool-3", "ask", r#"{"question":4}"#))
        .unwrap();
    updates
        .send(function("tool-4", "hand_off", r#"{"urgent":true}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 4).await;
    assert!(fixture.creates().is_empty());
    assert_eq!(fixture.asks().len(), 1);
    assert_eq!(
        fixture.asks()[0]["ask_id"],
        format!("{}/1", fixture.request().call_id)
    );
    assert!(fixture
        .outputs()
        .contains(&("tool-1".into(), "Looked up".into())));
    assert!(fixture
        .outputs()
        .contains(&("tool-2".into(), "could not do that".into())));
    assert!(fixture
        .outputs()
        .contains(&("tool-4".into(), "nothing new to pass on".into())));
    assert_eq!(watch.events.try_recv().unwrap().tool, Some(WatchTool::Ask));
    assert_eq!(
        watch.events.try_recv().unwrap().tool,
        Some(WatchTool::HandOff)
    );
    assert!(watch.events.try_recv().is_err());
    assert!(!fixture
        .runner
        .calls()
        .iter()
        .any(|c| c.method == "session.send"));
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;
    updates.send(done()).unwrap();
    turns().await;
    assert_eq!(fixture.creates().len(), 1);
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn handoff_does_not_wait_behind_serial_asks() {
    let fixture = FrontFixture::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    fixture.runner.script(
        "session.fork_ask",
        vec![
            RunnerReply::Held {
                entered: entered.clone(),
                release: release.clone(),
                reply: Box::new(answer("one", "end_turn")),
            },
            answer("two", "max_tokens"),
        ],
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"one"}"#))
        .unwrap();
    entered.notified().await;
    updates
        .send(function("two", "ask", r#"{"question":"two"}"#))
        .unwrap();
    updates
        .send(function("handoff", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 1).await;
    assert_eq!(fixture.outputs()[0].0, "handoff");
    assert_eq!(fixture.asks().len(), 1);
    release.notify_one();
    until(|| fixture.outputs().len() == 3).await;
    assert_eq!(
        fixture.asks()[1]["ask_id"],
        format!("{}/2", fixture.request().call_id)
    );
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn vendor_event_errors_preserve_outputs_and_retry_create_only_once() {
    let fixture = FrontFixture::new();
    let updates = fixture.attach_runtime().await;
    updates.send(function("one", "unknown", "{}")).unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;
    let first = fixture.creates()[0].clone();
    updates.send(error(Some("phone-event"))).unwrap();
    updates.send(error(Some(&first))).unwrap();
    until(|| fixture.creates().len() == 2).await;
    updates.send(error(Some(&fixture.creates()[1]))).unwrap();
    updates.send(error(Some(&first))).unwrap();
    turns().await;
    assert_eq!(fixture.creates().len(), 2);
    assert_eq!(fixture.outputs().len(), 1);
    assert!(
        !fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    );
    updates.send(error(None)).unwrap();
    turns().await;
    assert!(
        !fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    );
    updates.send(CallUpdate::Finished(None)).unwrap();
    until(|| {
        fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    })
    .await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn create_waits_for_other_active_response_and_skips_redundant_retry() {
    let fixture = FrontFixture::new();
    let updates = fixture.attach_runtime().await;
    updates
        .send(CallUpdate::ResponseCreated {
            response_id: "other".into(),
        })
        .unwrap();
    updates.send(function("one", "unknown", "{}")).unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.outputs().len() == 1).await;
    turns().await;
    assert!(fixture.creates().is_empty());
    updates
        .send(CallUpdate::ResponseDone {
            response_id: "other".into(),
            usage: None,
        })
        .unwrap();
    until(|| fixture.creates().len() == 1).await;
    updates
        .send(CallUpdate::ResponseCreated {
            response_id: "carrying-outputs".into(),
        })
        .unwrap();
    updates.send(error(Some(&fixture.creates()[0]))).unwrap();
    updates
        .send(CallUpdate::ResponseDone {
            response_id: "carrying-outputs".into(),
            usage: None,
        })
        .unwrap();
    turns().await;
    assert_eq!(fixture.creates().len(), 1);
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn turn_wake_appends_only_new_lines_once_and_never_rewrites_instructions() {
    let fixture = FrontFixture::new();
    // The call starts holding the summaries and lines 7-8 of the head session.
    fixture.directory.sections.store(true, Ordering::SeqCst);
    let updates = fixture.attach_runtime().await;
    let held = "[2-6] A: Covered.\n[7] U: Invented line\n[8] A: Invented reply";
    fixture.script_recent(
        &format!("{held}\n[9] U: New question\n[10] A: New\nanswer"),
        10,
    );
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 1).await;
    assert_eq!(
        fixture.appends()[0].1,
        "[your full self, since the call started]\n[9] U: New question\n[10] A: New\nanswer"
    );
    // Nothing newer than message 10: the read appends nothing.
    fixture.script_recent(&format!("{held}\n[9] U: New question\n[10] A: New"), 10);
    fixture.turn_wake().await;
    until(|| fixture.directory.count("recent") == 2).await;
    turns().await;
    assert_eq!(fixture.appends().len(), 1);
    // A rejected item is offered again by the next read.
    fixture.script_recent("[11] U: Later", 11);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 2).await;
    updates.send(error(Some(&fixture.appends()[1].0))).unwrap();
    turns().await;
    fixture.script_recent("[11] U: Later", 11);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 3).await;
    assert_eq!(fixture.appends()[2].1, fixture.appends()[1].1);
    // The 120-second backstop reads too, and a failed read appends nothing.
    updates.send(CallUpdate::SpeechStarted).unwrap();
    fixture.f.peers.now.0.store(121_000, Ordering::SeqCst);
    updates.send(CallUpdate::TranscriptionActivity).unwrap();
    until(|| fixture.directory.count("recent") == 5).await;
    turns().await;
    assert_eq!(fixture.appends().len(), 3);
    fixture.script_recent("[11] U: Later\n[12] A: Backstop", 12);
    fixture.f.peers.now.0.store(241_000, Ordering::SeqCst);
    updates.send(CallUpdate::TranscriptionActivity).unwrap();
    until(|| fixture.appends().len() == 4).await;
    assert_eq!(
        fixture.appends()[3].1,
        "[your full self, since the call started]\n[12] A: Backstop"
    );
    // The instructions were set once, at mint, and never sent again.
    assert!(fixture.contexts().is_empty());
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stalled_client_write_times_out_but_closing_cancels_without_waiting() {
    for closing in [false, true] {
        let fixture = FrontFixture::new();
        let updates = fixture.attach_runtime().await;
        fixture.adapter.sender.blocked.store(true, Ordering::SeqCst);
        updates
            .send(function("one", "hand_off", r#"{"urgent":false}"#))
            .unwrap();
        until(|| fixture.adapter.sender.entered.load(Ordering::SeqCst) == 1).await;
        updates
            .send(CallUpdate::ItemOpened("input".into()))
            .unwrap();
        updates
            .send(CallUpdate::ItemClosed("input".into()))
            .unwrap();
        turns().await;
        let start = tokio::time::Instant::now();
        if closing {
            fixture.end_runtime().await;
            assert_eq!(tokio::time::Instant::now(), start);
        } else {
            tokio::time::advance(fixture.f.calls.timeout()).await;
            turns().await;
            assert!(
                fixture
                    .f
                    .calls
                    .store
                    .call("reader", &fixture.request().call_id)
                    .unwrap()
                    .unwrap()
                    .terminal
            );
        }
        assert_eq!(fixture.adapter.sender.cancelled.load(Ordering::SeqCst), 1);
        assert!(fixture.outputs().is_empty());
        fixture.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn client_write_failure_is_terminal() {
    let fixture = FrontFixture::new();
    let updates = fixture.attach_runtime().await;
    fixture.adapter.sender.fail.store(true, Ordering::SeqCst);
    updates.send(function("one", "unknown", "{}")).unwrap();
    until(|| {
        fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    })
    .await;
    assert!(fixture.creates().is_empty());
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn closing_drain_never_dispatches_or_sends_deferred_client_events() {
    let fixture = FrontFixture::new();
    let updates = fixture.attach_runtime().await;
    let mut watch = fixture
        .f
        .calls
        .watch("reader", WatchRequest::new(fixture.request().call_id))
        .unwrap();
    updates
        .send(CallUpdate::ItemOpened("input".into()))
        .unwrap();
    updates.send(function("one", "unknown", "{}")).unwrap();
    until(|| fixture.outputs().len() == 1).await;
    let calls = fixture.f.calls.clone();
    let call_id = fixture.request().call_id;
    let ending =
        tokio::spawn(async move { calls.ended("reader", CallEndedRequest::new(call_id)).await });
    turns().await;
    fixture.directory.version.store(2, Ordering::SeqCst);
    fixture.f.peers.now.0.store(121_000, Ordering::SeqCst);
    updates.send(done()).unwrap();
    updates
        .send(function("two", "ask", r#"{"question":"late"}"#))
        .unwrap();
    updates
        .send(CallUpdate::ItemClosed("input".into()))
        .unwrap();
    ending.await.unwrap().unwrap();
    assert_eq!(fixture.outputs().len(), 1);
    assert!(fixture.creates().is_empty());
    assert!(fixture.contexts().is_empty());
    assert!(fixture.asks().is_empty());
    assert_eq!(
        watch.events.try_recv().unwrap().event_type,
        WatchType::Ended
    );
    assert!(watch.events.try_recv().is_err());
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn ask_finishes_and_tool_refused_fork_is_never_ended() {
    for (finish, text, expected) in [
        ("end_turn", "answer", "answer"),
        ("max_tokens", "partial", "partial"),
        ("tool_call_refused", "answer", "answer"),
        ("step_limit", "answer", "answer"),
        ("model_error", "hidden", "could not look that up"),
        ("future-finish", "hidden", "could not look that up"),
        ("end_turn", "", "could not look that up"),
    ] {
        let fixture = FrontFixture::new();
        fixture
            .runner
            .script("session.fork_ask", vec![answer(text, finish)]);
        let updates = fixture.attach_runtime().await;
        updates
            .send(function("one", "ask", r#"{"question":"question"}"#))
            .unwrap();
        until(|| fixture.outputs().len() == 1).await;
        assert_eq!(fixture.outputs()[0].1, expected);
        // The full half is told who asks and how to answer, then the question.
        assert_eq!(
            fixture.asks()[0]["question"],
            "You are answering your own voice on a live call. Answer in one to three plain spoken sentences, from what you know; don't run tools.\nquestion"
        );
        fixture.end_runtime().await;
        turns().await;
        assert_eq!(
            fixture.ends().contains(&"fork-1".into()),
            finish != "tool_call_refused"
        );
        fixture.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn fork_ask_requests_low_effort_when_declared() {
    let asks = ask_with_effort(true, vec![answer("looked up", "end_turn")]).await;
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["effort"], "low");
}

#[tokio::test]
async fn fork_ask_omits_effort_when_undeclared() {
    let asks = ask_with_effort(false, vec![answer("looked up", "end_turn")]).await;
    assert_eq!(asks.len(), 1);
    assert!(!asks[0].as_object().unwrap().contains_key("effort"));
}

#[tokio::test]
async fn fork_ask_retries_preserve_original_effort() {
    for declared in [true, false] {
        let asks = ask_with_effort(
            declared,
            vec![
                RunnerReply::Unavailable,
                RunnerReply::Unavailable,
                answer("looked up", "end_turn"),
            ],
        )
        .await;
        assert_eq!(asks.len(), 3);
        if declared {
            assert_eq!(asks[0]["effort"], "low");
        } else {
            assert!(!asks[0].as_object().unwrap().contains_key("effort"));
        }
        assert_eq!(asks[0], asks[1]);
        assert_eq!(asks[0], asks[2]);
    }
}

async fn ask_with_effort(declared: bool, replies: Vec<RunnerReply>) -> Vec<Value> {
    let asked = ask_on(declared, false, replies).await;
    assert_eq!(asked.output, "looked up");
    asked.asks
}

struct Asked {
    asks: Vec<Value>,
    output: String,
    ends: Vec<String>,
}

/// Asks one question of a runner declaring the chosen fork groups, then ends
/// the call so the fork ids it ends can be checked.
async fn ask_on(effort: bool, tools: bool, replies: Vec<RunnerReply>) -> Asked {
    let fixture = FrontFixture::new();
    handoffs::describe_fork_runner(&fixture.runner, true, effort, tools);
    fixture.runner.script("session.fork_ask", replies);
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"question"}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 1).await;
    let output = fixture.outputs()[0].1.clone();
    let asks = fixture.asks();
    fixture.end_runtime().await;
    turns().await;
    let ends = fixture.ends();
    fixture.f.calls.shutdown().await;
    Asked { asks, output, ends }
}

fn tools_request(effort: bool) -> Value {
    let mut request = json!({
        "fork_id": "fork-1",
        "question": "question",
        "framing": "You are answering your own voice on a live call. You may look things up with the read-only tools available; keep it quick. Answer in one to three plain spoken sentences.",
        "allowed_tools": [
            "ctx_search", "ctx_expand", "read", "grep", "glob", "aft_search",
            "aft_outline", "aft_zoom", "aft_callgraph", "ast_grep_search"
        ],
    });
    if effort {
        request["effort"] = json!("low");
    }
    request
}

#[tokio::test]
async fn tools_runner_gets_bare_question_with_separate_framing_and_tool_list() {
    for effort in [true, false] {
        let asked = ask_on(effort, true, vec![answer("looked up", "end_turn")]).await;
        assert_eq!(asked.output, "looked up");
        assert_eq!(asked.asks.len(), 1);
        let mut expected = tools_request(effort);
        expected["ask_id"] = asked.asks[0]["ask_id"].clone();
        assert_eq!(asked.asks[0], expected);
    }
}

#[tokio::test]
async fn runner_without_tools_gets_the_framed_question_and_no_new_members() {
    for effort in [true, false] {
        let asked = ask_on(effort, false, vec![answer("looked up", "end_turn")]).await;
        let mut expected = json!({
            "fork_id": "fork-1",
            "ask_id": asked.asks[0]["ask_id"].clone(),
            "question": "You are answering your own voice on a live call. Answer in one to three plain spoken sentences, from what you know; don't run tools.\nquestion",
        });
        if effort {
            expected["effort"] = json!("low");
        }
        assert_eq!(asked.asks, vec![expected]);
    }
}

#[tokio::test]
async fn retries_after_lost_replies_resend_byte_identical_requests() {
    for (effort, tools) in [(true, true), (false, true), (true, false), (false, false)] {
        let asked = ask_on(
            effort,
            tools,
            vec![
                RunnerReply::Unavailable,
                RunnerReply::Unavailable,
                answer("looked up", "end_turn"),
            ],
        )
        .await;
        assert_eq!(asked.output, "looked up");
        assert_eq!(asked.asks.len(), 3);
        assert_eq!(
            asked.asks[0]
                .as_object()
                .unwrap()
                .contains_key("allowed_tools"),
            tools
        );
        let bytes: Vec<String> = asked.asks.iter().map(Value::to_string).collect();
        assert_eq!(bytes[0], bytes[1]);
        assert_eq!(bytes[0], bytes[2]);
    }
}

#[tokio::test]
async fn tools_step_limit_answer_is_spoken_and_the_fork_stays_open() {
    let asked = ask_on(false, true, vec![answer("found it", "step_limit")]).await;
    assert_eq!(asked.output, "found it");
    // The fork was not retired, so ending the call still ends it.
    assert!(asked.ends.contains(&"fork-1".into()));
}

#[tokio::test]
async fn tools_refused_tool_call_does_not_retire_the_fork() {
    // With a tool list the runner keeps the fork open on a refused call, so
    // the call's end must still end it.
    let asked = ask_on(false, true, vec![answer("answer", "tool_call_refused")]).await;
    assert_eq!(asked.output, "answer");
    assert!(asked.ends.contains(&"fork-1".into()));
}

#[tokio::test]
async fn gone_fork_prepares_once_and_lost_replies_keep_each_ask_id() {
    for code in ["fork_ended", "unknown_fork", "fork_base_unavailable"] {
        let fixture = FrontFixture::new();
        fixture.runner.script(
            "session.fork_ask",
            vec![
                RunnerReply::Unavailable,
                RunnerReply::Refused(json!({"code":code})),
                RunnerReply::Unavailable,
                RunnerReply::Unavailable,
                answer("recovered", "end_turn"),
            ],
        );
        let updates = fixture.attach_runtime().await;
        updates
            .send(function("one", "ask", r#"{"question":"question"}"#))
            .unwrap();
        until(|| fixture.outputs().len() == 1).await;
        let asks = fixture.asks();
        assert_eq!(asks.len(), 5);
        assert_eq!(asks[0]["ask_id"], asks[1]["ask_id"]);
        assert_eq!(asks[2]["ask_id"], asks[4]["ask_id"]);
        assert_ne!(asks[0]["ask_id"], asks[2]["ask_id"]);
        assert_eq!(asks[2]["fork_id"], "fork-2");
        assert_eq!(fixture.outputs()[0].1, "recovered");
        fixture.end_runtime().await;
        fixture.f.calls.shutdown().await;
    }
    let fixture = FrontFixture::new();
    fixture.runner.script(
        "session.fork_ask",
        (0..3)
            .map(|_| RunnerReply::Refused(json!({"code":"unknown_fork"})))
            .collect(),
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"question"}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 1).await;
    assert_eq!(fixture.asks().len(), 2);
    assert_eq!(
        fixture
            .runner
            .calls()
            .iter()
            .filter(|c| c.method == "session.fork_prepare")
            .count(),
        2
    );
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn third_lost_reply_stops_before_a_fourth_attempt() {
    let fixture = FrontFixture::new();
    fixture.runner.script(
        "session.fork_ask",
        vec![
            RunnerReply::Unavailable,
            RunnerReply::Unavailable,
            RunnerReply::Unavailable,
            answer("must not appear", "end_turn"),
        ],
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"question"}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 1).await;
    assert_eq!(fixture.outputs()[0].1, "could not look that up");
    let asks = fixture.asks();
    assert_eq!(asks.len(), 3);
    assert!(asks.iter().all(|a| a["ask_id"] == asks[0]["ask_id"]));
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn ask_deadline_is_45_seconds_and_busy_after_abandonment_recovers() {
    let fixture = FrontFixture::new();
    let mut replies = vec![RunnerReply::Delayed(
        Duration::from_secs(60),
        Box::new(answer("too late", "end_turn")),
    )];
    replies.extend((0..15).map(|_| RunnerReply::Refused(json!({"code":"fork_busy"}))));
    replies.push(RunnerReply::Refused(json!({"code":"fork_busy"})));
    replies.push(answer("new fork", "end_turn"));
    fixture.runner.script("session.fork_ask", replies);
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"question"}"#))
        .unwrap();
    until(|| fixture.asks().len() == 1).await;
    tokio::time::advance(Duration::from_secs(30)).await;
    turns().await;
    assert!(fixture.outputs().is_empty());
    for _ in 0..14 {
        tokio::time::advance(Duration::from_secs(1)).await;
        turns().await;
    }
    assert!(fixture.outputs().is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    until(|| fixture.outputs().len() == 1).await;
    assert_eq!(fixture.outputs()[0].1, "I couldn't get that in time");
    updates
        .send(function("two", "ask", r#"{"question":"next"}"#))
        .unwrap();
    until(|| fixture.outputs().len() == 2).await;
    assert_eq!(fixture.outputs()[1].1, "new fork");
    assert_eq!(fixture.asks().last().unwrap()["fork_id"], "fork-2");
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn pending_tool_and_front_speech_hold_silence_until_their_end() {
    let fixture = FrontFixture::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    fixture.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("done", "end_turn")),
        }],
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("one", "ask", r#"{"question":"question"}"#))
        .unwrap();
    entered.notified().await;
    fixture.f.peers.now.0.store(91_000, Ordering::SeqCst);
    updates.send(CallUpdate::ItemClosed("wake".into())).unwrap();
    turns().await;
    assert!(
        !fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    );
    release.notify_one();
    until(|| fixture.outputs().len() == 1).await;
    fixture.f.peers.now.0.store(150_999, Ordering::SeqCst);
    updates
        .send(CallUpdate::FrontSpeechStarted {
            response_id: "speech".into(),
        })
        .unwrap();
    turns().await;
    fixture.f.peers.now.0.store(250_000, Ordering::SeqCst);
    updates.send(CallUpdate::ItemClosed("wake".into())).unwrap();
    turns().await;
    assert!(
        !fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    );
    updates
        .send(CallUpdate::FrontSpeechStopped {
            response_id: "speech".into(),
        })
        .unwrap();
    turns().await;
    fixture.f.peers.now.0.store(309_999, Ordering::SeqCst);
    updates.send(CallUpdate::ItemClosed("wake".into())).unwrap();
    turns().await;
    assert!(
        !fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    );
    fixture.f.peers.now.0.store(310_000, Ordering::SeqCst);
    updates.send(CallUpdate::ItemClosed("wake".into())).unwrap();
    until(|| {
        fixture
            .f
            .calls
            .store
            .call("reader", &fixture.request().call_id)
            .unwrap()
            .unwrap()
            .terminal
    })
    .await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn dictation_still_ends_on_correlated_and_uncorrelated_errors() {
    for id in [Some("phone-event"), None] {
        let fixture = Fixture::new();
        fixture.attach().await;
        fixture.updates.send(error(id)).unwrap();
        until(|| {
            fixture
                .calls
                .store
                .call("reader", &fixture.request().call_id)
                .unwrap()
                .unwrap()
                .terminal
        })
        .await;
        fixture.calls.shutdown().await;
    }
}

#[tokio::test]
async fn update_after_handoff_creates_one_response_deferred_while_speaking_or_responding() {
    let fixture = FrontFixture::new();
    fixture.directory.sections.store(true, Ordering::SeqCst);
    let updates = fixture.attach_runtime().await;
    let created = |id: &str| CallUpdate::ResponseCreated {
        response_id: id.into(),
    };
    let finished = |id: &str| CallUpdate::ResponseDone {
        response_id: id.into(),
        usage: None,
    };
    // Without a hand-off, an update is appended but starts no response.
    fixture.script_recent("[9] U: Unprompted", 9);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 1).await;
    turns().await;
    assert!(fixture.creates().is_empty());
    // A hand-off; its tool output is followed by the usual continuation.
    updates
        .send(function("pass-1", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;
    // A response is running when the agent's answer arrives: wait for its end.
    updates.send(created("response-2")).unwrap();
    turns().await;
    fixture.script_recent("[10] A: Answer one", 10);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 2).await;
    turns().await;
    assert_eq!(fixture.creates().len(), 1);
    updates.send(finished("response-2")).unwrap();
    until(|| fixture.creates().len() == 2).await;
    // Only the first update after a hand-off is spoken unprompted.
    fixture.script_recent("[11] A: More", 11);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 3).await;
    turns().await;
    assert_eq!(fixture.creates().len(), 2);
    // A second hand-off, and the person is speaking when the answer arrives.
    updates
        .send(function("pass-2", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 3).await;
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    fixture.script_recent("[12] A: Answer two", 12);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 4).await;
    turns().await;
    assert_eq!(fixture.creates().len(), 3);
    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| fixture.creates().len() == 4).await;
    // A rejected readback is not retried: another response already speaks.
    updates
        .send(error(Some(fixture.creates().last().unwrap())))
        .unwrap();
    updates.send(CallUpdate::TranscriptionActivity).unwrap();
    turns().await;
    assert_eq!(fixture.creates().len(), 4);
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn handoff_readback_waits_for_ask_output_and_uses_its_continuation() {
    let fixture = FrontFixture::new();
    fixture.directory.sections.store(true, Ordering::SeqCst);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    fixture.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("Looked up", "end_turn")),
        }],
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("pass", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;

    updates
        .send(CallUpdate::ResponseCreated {
            response_id: "response-2".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::FunctionCall(FunctionCall {
            response_id: "response-2".into(),
            call_id: "check".into(),
            name: "ask".into(),
            arguments: r#"{"question":"What changed?"}"#.into(),
        }))
        .unwrap();
    updates
        .send(CallUpdate::ResponseDone {
            response_id: "response-2".into(),
            usage: None,
        })
        .unwrap();
    entered.notified().await;
    fixture.script_recent("[9] A: Hand-off answer", 9);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 1).await;
    turns().await;
    assert_eq!(fixture.outputs().len(), 1);
    assert_eq!(fixture.creates().len(), 1, "ask is still pending");

    release.notify_one();
    until(|| fixture.creates().len() >= 2).await;
    turns().await;
    assert_eq!(fixture.outputs()[1], ("check".into(), "Looked up".into()));
    assert_eq!(fixture.creates().len(), 2, "only the ask continuation");
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn only_session_lines_trigger_handoff_readback() {
    let fixture = FrontFixture::new();
    fixture.directory.sections.store(true, Ordering::SeqCst);
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("pass", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;

    fixture
        .directory
        .board
        .lock()
        .unwrap()
        .push_back(Ok(colliculus_core::context::Board {
            board_seq: 3,
            lanes: vec![],
        }));
    fixture.board_wake(3).await;
    until(|| fixture.appends().len() == 1).await;
    turns().await;
    assert!(fixture.appends()[0].1.contains("Your board now:"));
    assert_eq!(fixture.creates().len(), 1, "board is not a hand-off answer");

    fixture.script_recent("[9] A: Hand-off answer", 9);
    fixture.turn_wake().await;
    until(|| fixture.creates().len() >= 2).await;
    turns().await;
    assert!(fixture.appends()[1].1.contains("[9] A: Hand-off answer"));
    assert_eq!(fixture.creates().len(), 2);
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn rejected_session_lines_leave_handoff_pending_for_the_next_append() {
    let fixture = FrontFixture::new();
    fixture.directory.sections.store(true, Ordering::SeqCst);
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("pass", "hand_off", r#"{"urgent":false}"#))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.creates().len() == 1).await;

    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    fixture.script_recent("[9] A: Hand-off answer", 9);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 1).await;
    turns().await;
    updates.send(error(Some(&fixture.appends()[0].0))).unwrap();
    updates.send(CallUpdate::SpeechStopped).unwrap();
    turns().await;
    assert_eq!(
        fixture.creates().len(),
        1,
        "rejected lines cannot be read back"
    );

    fixture.script_recent("[9] A: Hand-off answer", 9);
    fixture.turn_wake().await;
    until(|| fixture.appends().len() == 2).await;
    until(|| fixture.creates().len() >= 2).await;
    turns().await;
    assert_eq!(fixture.appends()[0].1, fixture.appends()[1].1);
    assert_eq!(fixture.creates().len(), 2);
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}

#[tokio::test]
async fn wait_for_user_is_answered_empty_and_starts_no_response() {
    let fixture = FrontFixture::new();
    let updates = fixture.attach_runtime().await;
    updates
        .send(function("quiet", "wait_for_user", "{}"))
        .unwrap();
    updates.send(done()).unwrap();
    until(|| fixture.outputs().len() == 1).await;
    turns().await;
    assert_eq!(fixture.outputs(), [("quiet".to_owned(), String::new())]);
    assert!(fixture.creates().is_empty());
    fixture.end_runtime().await;
    fixture.f.calls.shutdown().await;
}
