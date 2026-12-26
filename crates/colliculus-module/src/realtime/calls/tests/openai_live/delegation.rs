//! Requests for help on a GPT-Live call, driven through a fake server
//! connection whose events follow OpenAI's Live docs:
//! `session.delegation.created` (`offset_ms`, `delegation.id`; live-delegation.md,
//! "Receive a client delegation"), transcript deltas (`delta`, `start_ms`,
//! `end_ms`; live-conv.md, "Transcript deltas") and `error` naming the
//! rejected command in `error.client_event_id` (live-conv.md, "Handle
//! rejected commands"). Ids and words are invented.

use super::super::*;
use super::token::{allow, request, script_describe, LiveFixture, AGENT, CALL, OFFER, PRINCIPAL};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{bus::wakes::Wake, fake::RunnerReply},
};
use colliculus_engines::openai_live::{Command, LiveEvent, LiveUsage};
use cortexkit_role_llm_runner::{session_ref, SessionIdentity};
use cortexkit_role_media::handoff::hand_off_send_id;

const NOTHING_NEW: &str = "Nothing new to pass on.";
const LOOKUP_FAILED: &str = "I couldn't look that up just now.";
const REPLY_IN_CHAT: &str = "The reply is in the chat.";
pub(in crate::realtime::calls::tests) const PASSED: &str = "Passed on to Aster. Not done yet.";
pub(in crate::realtime::calls::tests) const NOT_PASSED: &str = "I couldn't pass that on just now.";
const NOT_CONFIRMED: &str = "Not confirmed as passed on. Don't say it has started.";
const HEADER: &str = "[your full self, since the call started]";

#[derive(Debug, Clone, PartialEq)]
pub(in crate::realtime::calls::tests) enum Sent {
    Thinking(Option<String>, String),
    Commentary(Option<String>, String),
    Close,
}

pub(super) fn thinking(id: Option<&str>, text: &str) -> Sent {
    Sent::Thinking(id.map(str::to_owned), text.into())
}

pub(super) fn commentary(id: &str, text: &str) -> Sent {
    Sent::Commentary(Some(id.into()), text.into())
}

pub(super) async fn joined() -> LiveFixture {
    join(LiveFixture::new(BudgetFake::new([allow()]))).await
}

pub(in crate::realtime::calls::tests) async fn join(f: LiveFixture) -> LiveFixture {
    f.token(request(Some(OFFER))).await.unwrap();
    f
}

/// Sends an event with an `event_id` of its own, as OpenAI gives every
/// event; [`send_raw`] keeps the id, as a replay does.
pub(super) fn send_event(f: &LiveFixture, mut event: Value) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    if let Some(id) = event["event_id"].as_str() {
        event["event_id"] = json!(format!("{id}-{}", NEXT.fetch_add(1, Ordering::Relaxed)));
    }
    send_raw(f, event);
}

pub(super) fn send_raw(f: &LiveFixture, event: Value) {
    let kind = event["type"].as_str().unwrap().to_owned();
    connection(f)
        .send(LiveEvent::Other { kind, event })
        .unwrap();
}

/// `session.closed`, with OpenAI's reason and the final usage it carried.
pub(super) fn vendor_closed(f: &LiveFixture, reason: &str, usage: Option<LiveUsage>) {
    connection(f)
        .send(LiveEvent::Closed {
            reason: Some(reason.into()),
            usage,
        })
        .unwrap();
}

fn connection(f: &LiveFixture) -> tokio::sync::mpsc::UnboundedSender<LiveEvent> {
    f.vendor.live_events.lock().unwrap().clone().unwrap()
}

pub(in crate::realtime::calls::tests) fn heard(
    f: &LiveFixture,
    text: &str,
    start_ms: u64,
    end_ms: u64,
) {
    send_event(
        f,
        json!({"type": "session.input_transcript.delta", "event_id": "invented-in",
            "delta": text, "start_ms": start_ms, "end_ms": end_ms}),
    );
}

pub(super) fn voice_said(f: &LiveFixture, text: &str, start_ms: u64, end_ms: u64) {
    send_event(
        f,
        json!({"type": "session.output_transcript.delta", "event_id": "invented-out",
            "delta": text, "start_ms": start_ms, "end_ms": end_ms}),
    );
}

pub(in crate::realtime::calls::tests) fn delegation(f: &LiveFixture, id: &str, offset_ms: u64) {
    send_event(
        f,
        json!({"type": "session.delegation.created", "event_id": "invented-delegation",
            "offset_ms": offset_ms,
            "delegation": {"id": id, "type": "delegation", "target": "client"}}),
    );
}

/// Rejects the command at `index` (0-based) in the order the fake saw it;
/// the fake names its n-th command `invented-event-n`.
pub(super) fn reject(f: &LiveFixture, index: usize) {
    send_event(
        f,
        json!({"type": "error", "event_id": "invented-error", "error": {
            "type": "invalid_request_error", "code": "invented_code",
            "message": "invented", "client_event_id": format!("invented-event-{}", index + 1)}}),
    );
}

pub(in crate::realtime::calls::tests) fn sent(f: &LiveFixture) -> Vec<Sent> {
    f.vendor
        .commands
        .lock()
        .unwrap()
        .iter()
        .map(|command| match command {
            Command::Close => Sent::Close,
            Command::Thinking {
                delegation_id,
                content,
            } => Sent::Thinking(delegation_id.clone(), content.clone()),
            Command::Commentary {
                delegation_id,
                content,
            } => Sent::Commentary(delegation_id.clone(), content.clone()),
        })
        .collect()
}

pub(in crate::realtime::calls::tests) fn answer(text: &str) -> RunnerReply {
    RunnerReply::Answer(
        json!({"answer": text, "finish": "end_turn", "usage": {"steps": 0, "unreported_steps": 0}}),
    )
}

pub(in crate::realtime::calls::tests) fn receipt(state: &str) -> RunnerReply {
    RunnerReply::Answer(json!({"state": state, "run_id": "invented-run"}))
}

pub(super) fn runner_params(f: &LiveFixture, method: &str) -> Vec<Value> {
    f.runner
        .calls()
        .into_iter()
        .filter(|call| call.method == method)
        .map(|call| call.params)
        .collect()
}

fn questions(f: &LiveFixture) -> Vec<String> {
    runner_params(f, "session.fork_ask")
        .iter()
        .map(|params| params["question"].as_str().unwrap().to_owned())
        .collect()
}

pub(super) fn watch(f: &LiveFixture) -> CallWatch {
    f.calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap()
}

pub(super) fn tools(watch: &mut CallWatch) -> Vec<WatchTool> {
    let mut tools = Vec::new();
    while let Ok(event) = watch.events.try_recv() {
        assert_eq!(event.event_type, WatchType::ToolCall);
        tools.push(event.tool.unwrap());
    }
    tools
}

pub(super) fn reply(
    send_id: &str,
    call_key: &str,
    progress: bool,
    text: &str,
) -> reply::VoiceReply {
    let mut reply = json!({
        "agent_id": AGENT, "session": "invented-head", "send_id": send_id,
        "mid": "invented-mid", "call_key": call_key, "text": text,
        "has_media": false, "level": "chat"
    });
    if progress {
        reply["key"] = json!("invented-progress");
    } else {
        reply["done"] = json!(true);
    }
    serde_json::from_value(reply).unwrap()
}

/// How the voice gets a progress note.
pub(super) fn progressed(text: &str) -> String {
    format!("[your full self sent progress on the request you passed on]\n{text}")
}

fn recent(text: &str, through: u64) -> Vec<Result<Value, crate::peers::PeerError>> {
    vec![Ok(json!({"result": {
        "text": text, "tokens": 12, "from_message": 8,
        "through_message": through, "summarized_through": 7
    }}))]
}

pub(in crate::realtime::calls::tests) fn turn_wake() -> Wake {
    Wake::Turn(session_ref(&SessionIdentity {
        runner: "invented-runner",
        harness: "invented-harness",
        session: "invented-head",
    }))
}

fn tokens(text: &str) -> u64 {
    cortexkit_tokens::count(cortexkit_tokens::Family::O200k, text).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_request_waits_for_the_persons_words_and_its_answer_is_said_in_appends() {
    let f = joined().await;
    let mut watch = watch(&f);
    let lines: Vec<String> = (1..=3)
        .map(|n| format!("{n}{}", " word".repeat(300)))
        .collect();
    f.runner
        .script("session.fork_ask", vec![answer(&lines.join("\n"))]);
    heard(&f, "restart the", 1_000, 1_400);
    heard(&f, " build", 1_400, 1_800);
    tokio::time::sleep(Duration::from_millis(300)).await;
    delegation(&f, "item_one", 2_100);
    // No word reaches the request's offset yet, so its text waits 500 ms.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(questions(&f).is_empty());
    until(|| questions(&f).len() == 1).await;
    let question = &questions(&f)[0];
    assert!(question.ends_with("\nrestart the build"), "{question}");
    assert!(question.contains("reply with exactly NEEDS_FONSO"));

    // Each line is over 300 tokens, so two never fit one 500-token append.
    until(|| sent(&f).len() == 3).await;
    let expected: Vec<Sent> = lines
        .iter()
        .map(|line| commentary("item_one", line))
        .collect();
    assert_eq!(sent(&f), expected);
    assert!(lines.iter().all(|line| tokens(line) <= 500));
    assert_eq!(tools(&mut watch), [WatchTool::Ask]);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn words_reaching_the_offset_gather_at_once_and_later_words_join_the_next_request() {
    let f = joined().await;
    f.runner.script(
        "session.fork_ask",
        vec![answer("The deploy is green."), answer("The tests pass.")],
    );
    heard(&f, "Check", 0, 400);
    delegation(&f, "item_a", 900);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(questions(&f).is_empty());
    heard(&f, " the deploy", 500, 950);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        questions(&f).len(),
        1,
        "gathered as soon as words reached it"
    );
    assert!(questions(&f)[0].ends_with("\nCheck the deploy"));

    // Started before the first request's offset, but arrived after its text
    // was gathered: it belongs to the next request.
    heard(&f, " please", 800, 1_000);
    heard(&f, "and the tests", 2_500, 3_100);
    delegation(&f, "item_b", 3_000);
    until(|| questions(&f).len() == 2).await;
    assert!(questions(&f)[1].ends_with("\nplease\nand the tests"));
    until(|| sent(&f).len() == 2).await;
    assert_eq!(
        sent(&f),
        [
            commentary("item_a", "The deploy is green."),
            commentary("item_b", "The tests pass.")
        ]
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_with_no_new_words_sends_one_quiet_note() {
    let f = joined().await;
    let mut watch = watch(&f);
    delegation(&f, "item_empty", 500);
    until(|| !sent(&f).is_empty()).await;
    // A replayed request is acted on once.
    delegation(&f, "item_empty", 500);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(sent(&f), [thinking(Some("item_empty"), NOTHING_NEW)]);
    assert!(questions(&f).is_empty());
    assert!(tools(&mut watch).is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn quick_questions_run_one_at_a_time_in_arrival_order() {
    let f = joined().await;
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    f.runner.script(
        "session.fork_ask",
        vec![
            RunnerReply::Held {
                entered: entered.clone(),
                release: release.clone(),
                reply: Box::new(answer("First answer.")),
            },
            answer("Second answer."),
        ],
    );
    heard(&f, "first question", 0, 500);
    delegation(&f, "item_1", 500);
    entered.notified().await;
    voice_said(&f, "Let me check.", 600, 900);
    heard(&f, "second question", 1_000, 1_500);
    delegation(&f, "item_2", 1_500);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(questions(&f).len(), 1);
    release.notify_one();
    until(|| sent(&f).len() == 2).await;
    assert_eq!(
        sent(&f),
        [
            commentary("item_1", "First answer."),
            commentary("item_2", "Second answer.")
        ]
    );
    assert!(questions(&f)[1].ends_with("\nsecond question"));
    f.calls.shutdown().await;
}

/// The chat shows the person's words under the id of the message that
/// follows. Failing to write them never holds the message back.
#[tokio::test(start_paused = true)]
async fn a_hand_off_writes_the_persons_words_first_and_is_sent_even_if_that_fails() {
    enum Write {
        Stored,
        Refused,
        Unanswered,
    }
    for write in [Write::Stored, Write::Refused, Write::Unanswered] {
        let f = joined().await;
        let release = Arc::new(Notify::new());
        let reply = match write {
            Write::Refused => RunnerReply::Refused(json!({"code": "module_warming"})),
            Write::Stored | Write::Unanswered => RunnerReply::Held {
                entered: Arc::new(Notify::new()),
                release: release.clone(),
                reply: Box::new(RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec())),
            },
        };
        f.display.script("display.write", vec![reply]);
        f.runner
            .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
        f.runner.script("session.send", vec![receipt("pending")]);
        voice_said(&f, "Good morning.", 0, 500);
        heard(&f, "please check the café build", 600, 1_600);
        delegation(&f, "item_n", 1_600);
        until(|| f.display.calls().len() == 1).await;
        match write {
            Write::Stored => {
                assert!(runner_params(&f, "session.send").is_empty());
                release.notify_one();
            }
            Write::Unanswered => assert!(runner_params(&f, "session.send").is_empty()),
            Write::Refused => {}
        }
        until(|| sent(&f) == [thinking(Some("item_n"), PASSED)]).await;

        let sends = runner_params(&f, "session.send");
        assert_eq!(sends.len(), 1);
        let notice = &f.display.calls()[0];
        assert_eq!(notice.method, "display.write");
        assert_eq!(notice.params["kind"], "notice");
        assert_eq!(notice.params["send_id"], sends[0]["send_id"]);
        assert_eq!(notice.params["body"]["view"], "hand_off:1");
        assert_eq!(
            notice.params["body"]["data"],
            json!({"said": "please check the café build"})
        );
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn needs_fonso_hands_off_and_each_reply_is_said_on_the_same_request() {
    let f = joined().await;
    let mut watch = watch(&f);
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    f.runner
        .script("session.fork_ask", vec![answer("  NEEDS_FONSO\n")]);
    f.runner.script(
        "session.send",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(receipt("active")),
        }],
    );
    heard(&f, "please restart the build", 0, 1_000);
    delegation(&f, "item_h", 1_000);
    entered.notified().await;
    let send_id = hand_off_send_id(CALL, PRINCIPAL, 1);
    let sends = runner_params(&f, "session.send");
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["send_id"], send_id);
    assert!(sends[0].to_string().contains("please restart the build"));
    assert_eq!(tools(&mut watch), [WatchTool::Ask, WatchTool::HandOff]);
    // Not said to be passed on until the runner accepts the send.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(sent(&f).is_empty());
    release.notify_one();
    until(|| sent(&f) == [thinking(Some("item_h"), PASSED)]).await;

    // Progress and the final answer are both said, on the request's id.
    let calls = &f.calls;
    assert_eq!(
        calls.voice_reply(reply(&send_id, "key-1", true, "Working on it.")),
        "accepted"
    );
    assert_eq!(
        calls.voice_reply(reply(&send_id, "key-1", true, "Working on it.")),
        "duplicate"
    );
    until(|| sent(&f).len() == 2).await;
    assert_eq!(
        calls.voice_reply(reply("invented-other-send", "key-2", false, "Done.")),
        "no_call"
    );
    let done = "Restarted; the build passed.";
    assert_eq!(
        calls.voice_reply(reply(&send_id, "key-2", false, done)),
        "accepted"
    );
    until(|| sent(&f).len() == 3).await;
    assert_eq!(
        sent(&f)[1..],
        [
            commentary("item_h", &progressed("Working on it.")),
            commentary("item_h", done)
        ]
    );

    // A reply rejected twice is replaced by a pointer to the chat.
    reject(&f, 2);
    until(|| sent(&f).len() == 5).await;
    assert_eq!(
        sent(&f)[3..],
        [
            commentary("item_h", "Restarted; the"),
            commentary("item_h", "build passed.")
        ]
    );
    reject(&f, 3);
    until(|| sent(&f).len() == 6).await;
    assert_eq!(sent(&f)[5], commentary("item_h", REPLY_IN_CHAT));

    // The Fonso's newer turn leaves out the stretch the voice already said.
    f.inputs.script(
        "context.recent",
        recent(
            "[9] A: Working on it.\n[10] U: please restart the build\n[11] A: Restarted;\nthe build   passed.\n[12] U: Thanks.",
            12,
        ),
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    calls.bus_wake(&turn_wake());
    until(|| sent(&f).len() == 7).await;
    assert_eq!(
        sent(&f)[6],
        thinking(
            None,
            &format!("{HEADER}\n[10] U: please restart the build\n[12] U: Thanks.")
        )
    );
    assert_eq!(tools(&mut watch), []);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_reply_holding_the_marker_or_a_failed_question_is_passed_on() {
    let f = joined().await;
    let mut watch = watch(&f);
    f.runner.script(
        "session.fork_ask",
        vec![
            answer("Sure. NEEDS_FONSO"),
            RunnerReply::Refused(json!({"code": "invented_refusal"})),
        ],
    );
    f.runner
        .script("session.send", vec![receipt("active"), receipt("active")]);
    heard(&f, "what changed", 0, 500);
    delegation(&f, "item_x", 500);
    until(|| sent(&f).len() == 1).await;
    heard(&f, "and since then", 1_000, 1_500);
    delegation(&f, "item_y", 1_500);
    until(|| sent(&f).len() == 2).await;
    assert_eq!(
        sent(&f),
        [
            thinking(Some("item_x"), PASSED),
            thinking(Some("item_y"), PASSED)
        ]
    );
    let sends = runner_params(&f, "session.send");
    assert_eq!(sends.len(), 2);
    assert!(sends[0].to_string().contains("what changed"));
    assert!(sends[1].to_string().contains("and since then"));
    assert_eq!(
        tools(&mut watch),
        [
            WatchTool::Ask,
            WatchTool::HandOff,
            WatchTool::Ask,
            WatchTool::HandOff
        ]
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_and_unconfirmed_deliveries_send_their_fixed_lines() {
    let f = joined().await;
    let mut watch = watch(&f);
    f.runner.script(
        "session.fork_ask",
        vec![answer("NEEDS_FONSO"), answer("NEEDS_FONSO")],
    );
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Refused(json!({"code": "not_allowed"})),
            receipt("invented_state"),
        ],
    );
    heard(&f, "deploy it", 0, 500);
    delegation(&f, "item_f", 500);
    until(|| sent(&f).len() == 1).await;
    heard(&f, "and tag it", 1_000, 1_500);
    delegation(&f, "item_u", 1_500);
    until(|| sent(&f).len() == 2).await;
    assert_eq!(
        sent(&f),
        [
            commentary("item_f", NOT_PASSED),
            thinking(Some("item_u"), NOT_CONFIRMED)
        ]
    );
    assert_eq!(
        tools(&mut watch),
        [
            WatchTool::Ask,
            WatchTool::HandOff,
            WatchTool::Ask,
            WatchTool::HandOff
        ]
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn only_the_newest_progress_is_said_and_none_after_the_answer() {
    let f = joined().await;
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script("session.send", vec![receipt("active")]);
    heard(&f, "please restart the build", 0, 1_000);
    delegation(&f, "item_h", 1_000);
    until(|| sent(&f) == [thinking(Some("item_h"), PASSED)]).await;
    let send_id = hand_off_send_id(CALL, PRINCIPAL, 1);
    let say = |key, progress, text| {
        let outcome = f.calls.voice_reply(reply(&send_id, key, progress, text));
        assert_eq!(outcome, "accepted");
    };
    // Nothing yields in between, so the first note still waits when the second comes.
    say("key-1", true, "Starting.");
    say("key-2", true, "Half done.");
    until(|| sent(&f).len() == 2).await;
    say("key-3", true, "Nearly done.");
    let done = json!({
        "agent_id": AGENT, "session": "invented-head", "send_id": send_id, "mid": "invented-mid",
        "call_key": "key-4", "text": "Restarted.", "has_media": true, "level": "chat"
    });
    let done = f.calls.voice_reply(serde_json::from_value(done).unwrap());
    assert_eq!(done, "accepted");
    say("key-5", true, "Too late.");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let rest = "The rest of the answer is in the chat; say so briefly.";
    assert_eq!(
        sent(&f)[1..],
        [
            commentary("item_h", &progressed("Half done.")),
            commentary("item_h", &format!("Restarted.\n{rest}")),
        ]
    );
    f.calls.shutdown().await;
}

/// How a runner says that a message it took never got in: its answer about the
/// message, that about the run, and whether the account's room is the reason.
pub(in crate::realtime::calls::tests) fn never_got_in() -> [(Value, Option<Value>, bool); 7] {
    let finished = json!({"state": "finished", "run_id": "invented-run", "reason": "error"});
    let refused =
        json!({"state": "not_delivered", "run_id": "invented-run", "reason": "start_refused"});
    let run = |class: &str, code: &str| {
        Some(
            json!({"state": "error", "error": {"class": class, "message": "invented",
            "provider_code": code}}),
        )
    };
    [
        (
            json!({"state": "not_delivered", "reason": "routing_refused", "run_id": "invented-run"}),
            None,
            true,
        ),
        (
            finished.clone(),
            run("transient", "account_pool_exhausted"),
            true,
        ),
        (
            finished.clone(),
            run("auth_required", "auth_required"),
            false,
        ),
        // The run can't be read.
        (finished, None, false),
        (
            refused.clone(),
            run("transient", "account_pool_exhausted"),
            true,
        ),
        (refused, run("auth_required", "auth_required"), false),
        (
            json!({"state": "not_delivered", "reason": "spend_limit_reached", "run_id": "invented-run"}),
            None,
            false,
        ),
    ]
}

#[tokio::test(start_paused = true)]
async fn a_request_that_never_got_in_is_taken_back_and_not_repeated() {
    for (status, run, no_room) in never_got_in() {
        let f = LiveFixture::new(BudgetFake::new([allow()]));
        script_describe(&f.runner, &["run_ops", "run_status"]);
        let f = join(f).await;
        f.runner
            .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
        f.runner.script("session.send", vec![receipt("pending")]);
        f.runner
            .script("session.send_status", vec![RunnerReply::Answer(status)]);
        f.runner.script(
            "run.status",
            run.into_iter().map(RunnerReply::Answer).collect(),
        );
        heard(&f, "please restart the build", 0, 1_000);
        delegation(&f, "item_h", 1_000);
        until(|| sent(&f).len() == 2).await;
        let why = if no_room {
            ", because its account has no room right now"
        } else {
            ""
        };
        let correction = format!("That request didn't reach Aster{why}. Please ask again later.");
        assert_eq!(
            sent(&f),
            [
                thinking(Some("item_h"), PASSED),
                commentary("item_h", &correction)
            ]
        );
        tokio::time::sleep(Duration::from_secs(50)).await;
        assert_eq!(runner_params(&f, "session.send").len(), 1);
        assert_eq!(sent(&f).len(), 2, "the call goes on");
        // Nothing waits for an answer any more, so a minute of silence ends it.
        tokio::time::sleep(Duration::from_secs(15)).await;
        assert_eq!(sent(&f)[2..], [Sent::Close]);
        f.calls.shutdown().await;
    }
}

/// A call whose one request the runner took with `receipt`, so the voice said it
/// was passed on. Asked again, the runner doesn't know what became of it.
async fn passed_on_then_lost(receipt: RunnerReply) -> LiveFixture {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    script_describe(&f.runner, &["run_ops", "run_status"]);
    let f = join(f).await;
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script("session.send", vec![receipt]);
    let lost = json!({"state": "active", "run_id": "invented-run", "delivered": {"as": "unknown"}});
    f.runner
        .script("session.send_status", vec![RunnerReply::Answer(lost)]);
    heard(&f, "please restart the build", 0, 1_000);
    delegation(&f, "item_h", 1_000);
    until(|| sent(&f) == [thinking(Some("item_h"), PASSED)]).await;
    f
}

#[tokio::test(start_paused = true)]
async fn the_voice_is_told_once_when_a_request_it_passed_on_may_not_have_arrived() {
    let f = passed_on_then_lost(receipt("pending")).await;
    until(|| sent(&f).len() == 2).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    let doubt = "That request may not have reached Aster. I can't tell for certain.";
    assert_eq!(sent(&f)[1..], [commentary("item_h", doubt)]);
    assert_eq!(runner_params(&f, "session.send").len(), 1);
    f.calls.shutdown().await;

    // One that arrived stays passed on, although its run can't be read.
    let f = passed_on_then_lost(receipt("active")).await;
    until(|| runner_params(&f, "session.send_status").len() == 1).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(sent(&f).len(), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_reply_from_the_fonso_proves_that_the_request_arrived() {
    for (progress, text, said) in [
        (true, "Working on it.", progressed("Working on it.")),
        (false, "Restarted.", "Restarted.".to_owned()),
    ] {
        let f = passed_on_then_lost(receipt("pending")).await;
        assert!(runner_params(&f, "session.send_status").is_empty());
        let send_id = hand_off_send_id(CALL, PRINCIPAL, 1);
        let outcome = f
            .calls
            .voice_reply(reply(&send_id, "key-1", progress, text));
        assert_eq!(outcome, "accepted");
        until(|| runner_params(&f, "session.send_status").len() == 1).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(sent(&f)[1..], [commentary("item_h", &said)]);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_rejected_answer_is_retried_once_in_halves_then_replaced_once() {
    let f = joined().await;
    f.runner
        .script("session.fork_ask", vec![answer("alpha beta gamma delta")]);
    heard(&f, "spell it", 0, 500);
    delegation(&f, "item_r", 500);
    until(|| sent(&f).len() == 1).await;
    reject(&f, 0);
    until(|| sent(&f).len() == 3).await;
    assert_eq!(
        sent(&f)[1..],
        [
            commentary("item_r", "alpha beta"),
            commentary("item_r", "gamma delta")
        ]
    );
    reject(&f, 1);
    until(|| sent(&f).len() == 4).await;
    assert_eq!(sent(&f)[3], commentary("item_r", LOOKUP_FAILED));
    // The other half and the replacement are not retried or replaced again,
    // and an error naming no append changes nothing.
    reject(&f, 2);
    reject(&f, 3);
    reject(&f, 99);
    // A rejected fixed line is dropped.
    delegation(&f, "item_n", 2_000);
    until(|| sent(&f).len() == 5).await;
    assert_eq!(sent(&f)[4], thinking(Some("item_n"), NOTHING_NEW));
    reject(&f, 4);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(sent(&f).len(), 5);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn nothing_is_retried_once_session_close_was_sent() {
    let f = joined().await;
    f.vendor.quiet_close.store(true, Ordering::SeqCst);
    f.runner
        .script("session.fork_ask", vec![answer("alpha beta")]);
    heard(&f, "spell it", 0, 500);
    delegation(&f, "item_c", 500);
    until(|| sent(&f).len() == 1).await;
    let calls = f.calls.clone();
    let ended = tokio::spawn(async move {
        calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
    });
    // The phone's end waits for `session.closed` while the connection is
    // still read; a rejection arriving meanwhile is not retried.
    until(|| sent(&f).len() == 2).await;
    assert_eq!(sent(&f)[1], Sent::Close);
    reject(&f, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(sent(&f).len(), 2);
    assert!(!ended.is_finished());
    vendor_closed(&f, "close_requested", None);
    ended.await.unwrap().unwrap();
    assert_eq!(sent(&f).len(), 2);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_board_change_right_after_a_request_waits_out_its_acknowledgement() {
    let f = joined().await;
    f.inputs.script(
        "head_reader.board",
        vec![Ok(json!({"result": {"board_seq": 7, "lanes": [{
            "title": "Talk", "status": "active", "done": 1,
            "items": [{"text": "Ship the talk", "state": "open"}]
        }]}}))],
    );
    delegation(&f, "item_w", 0);
    tokio::time::sleep(Duration::from_millis(100)).await;
    f.calls.bus_wake(&Wake::Board {
        agent: AGENT.into(),
        seq: 7,
    });
    // The request's own quiet note is not held back.
    tokio::time::sleep(Duration::from_millis(1_800)).await;
    assert_eq!(sent(&f), [thinking(Some("item_w"), NOTHING_NEW)]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    until(|| sent(&f).len() == 2).await;
    let Sent::Thinking(None, note) = &sent(&f)[1] else {
        panic!("{:?}", sent(&f));
    };
    assert!(
        note.starts_with(&format!("{HEADER}\nYour board now:\n")),
        "{note}"
    );
    assert!(note.contains("Ship the talk"));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_long_note_is_cut_to_one_append_and_points_to_the_chat() {
    let f = joined().await;
    let lines: Vec<String> = (10..300)
        .map(|n| format!("[{n}] A: finished step {n} of the plan"))
        .collect();
    f.inputs
        .script("context.recent", recent(&lines.join("\n"), 299));
    f.calls.bus_wake(&turn_wake());
    until(|| sent(&f).len() == 1).await;
    let Sent::Thinking(None, note) = &sent(&f)[0] else {
        panic!("{:?}", sent(&f));
    };
    assert!(tokens(note) <= 500);
    assert!(note.starts_with(&format!("{HEADER}\n[10] A: finished step 10")));
    assert!(note.ends_with("of the plan\n(more in the chat)"), "{note}");
    f.calls.shutdown().await;
}
