use super::*;
use crate::realtime::calls::{handoffs, transcript::Transcript, Live};
use cortexkit_role_media::handoff::{hand_off_message, hand_off_send_id};
use cortexkit_role_tool_display::NoticeBody;

fn full_description(fixture: &FrontFixture) {
    describe_runner(&fixture.runner, true);
}
pub(super) fn describe_runner(runner: &RunnerFake, forks: bool) {
    describe_runner_with_effort(runner, forks, false);
}
pub(super) fn describe_runner_with_effort(runner: &RunnerFake, forks: bool, effort: bool) {
    describe_fork_runner(runner, forks, effort, false);
}
/// Describes a runner that declares the chosen fork groups. Declaring
/// `fork_tools` also needs its per-provider framing placement map.
pub(super) fn describe_fork_runner(runner: &RunnerFake, forks: bool, effort: bool, tools: bool) {
    describe_with_groups(runner, forks, effort, tools, &[]);
}

fn describe_yield_runner(runner: &RunnerFake) {
    use cortexkit_role_llm_runner::capabilities::*;
    describe_with_groups(
        runner,
        true,
        false,
        false,
        &[
            NOTICE_YIELD,
            CALL_YIELD,
            PLANS,
            NOTICES,
            MESSAGE_MARKS,
            READ_DISPLAY_FACTS,
            HISTORY_DISPLAY,
            LIVE_EVENTS,
        ],
    );
}

fn describe_with_groups(
    runner: &RunnerFake,
    forks: bool,
    effort: bool,
    tools: bool,
    extra_groups: &[&str],
) {
    use cortexkit_role_llm_runner::{
        capabilities,
        describe::{Major, RoleDescribe},
        fork_answer::FramingPlacement,
        PROVIDES, REQUIRED_OPS,
    };
    let mut groups = vec![
        "steer",
        "queue",
        "delivery_order",
        "run_ops",
        "run_status",
        "send_status",
    ];
    if forks {
        groups.push("fork_answer");
    }
    if effort {
        groups.push("fork_effort");
    }
    if tools {
        groups.push("fork_tools");
    }
    groups.extend_from_slice(extra_groups);
    let mut ops: Vec<String> = REQUIRED_OPS.iter().map(|s| (*s).into()).collect();
    for (group, methods) in capabilities::GROUPS {
        if groups.contains(group) {
            ops.extend(methods.iter().map(|s| (*s).into()));
        }
    }
    let mut description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "invented-runner")
            .with_capabilities(groups.iter().map(|s| (*s).into()).collect())
            .with_delivery_order_modes(vec!["steer".into(), "idle_start".into()])
            .with_session_capabilities_from("admission");
    if forks {
        description = description.with_fork_idle_s(120);
    }
    if tools {
        description = description
            .with_fork_tools([("anthropic-messages".to_owned(), FramingPlacement::System)].into());
    }
    runner.script(
        "role.describe",
        (0..8)
            .map(|_| RunnerReply::Answer(serde_json::to_value(&description).unwrap()))
            .collect(),
    );
}
pub(super) fn live(f: &FrontFixture) -> Arc<Live> {
    f.f.calls
        .live
        .lock()
        .unwrap()
        .get(&("reader".into(), f.request().call_id))
        .unwrap()
        .clone()
}
pub(super) fn sends(f: &FrontFixture) -> Vec<Value> {
    f.runner
        .calls()
        .iter()
        .filter(|call| call.method == "session.send")
        .map(|call| call.params.clone())
        .collect()
}
pub(super) fn spoken(updates: &mpsc::UnboundedSender<CallUpdate>, id: &str, text: &str) {
    updates.send(CallUpdate::ItemOpened(id.into())).unwrap();
    updates
        .send(CallUpdate::InputTranscript {
            item_id: id.into(),
            text: text.into(),
        })
        .unwrap();
    updates.send(CallUpdate::ItemClosed(id.into())).unwrap();
}
fn handoff(updates: &mpsc::UnboundedSender<CallUpdate>, id: &str) {
    updates.send(function(id, "hand_off", "{}")).unwrap();
}
pub(super) fn receipt(state: &str) -> RunnerReply {
    RunnerReply::Answer(json!({"state":state,"run_id":"run-one"}))
}

fn card(text: &str) -> NoticeBody {
    let data = serde_json::Map::from_iter([("invented".into(), json!(text))]);
    NoticeBody::new("call:1", None, data)
}

fn not_delivered_vector(file: &str, reason: &str) -> Value {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner_conformance::wire::vectors::file(file).unwrap(),
    )
    .unwrap();
    vectors["replies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["reply"]["reason"] == reason)
        .unwrap()["reply"]
        .clone()
}

fn plan_lag_refusal() -> RunnerReply {
    RunnerReply::Refused(json!({"code":"invalid_params","detail":{"field":"yield"}}))
}

#[tokio::test(start_paused = true)]
async fn notice_yield_runner_gets_yield_with_ordered_delivery() {
    let f = FrontFixture::new();
    describe_yield_runner(&f.runner);
    f.runner.script("session.send", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| f.outputs().len() == 1).await;
    let sent = sends(&f);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["yield"], true);
    assert_eq!(sent[0]["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(f.outputs()[0].1, "passed on");
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn yield_plan_lag_resends_with_a_notice_and_reply_id_then_skips_yield() {
    use cortexkit_role_tool_display::NoticeWrite;

    let f = FrontFixture::new();
    describe_yield_runner(&f.runner);
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.send",
        vec![
            plan_lag_refusal(),
            RunnerReply::Held {
                entered: Arc::new(Notify::new()),
                release: release.clone(),
                reply: Box::new(receipt("pending")),
            },
            receipt("pending"),
        ],
    );
    f.display.script(
        "display.write",
        (0..3)
            .map(|_| RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec()))
            .collect(),
    );
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| !sends(&f).is_empty()).await;
    let first = sends(&f).remove(0);
    let original = hand_off_send_id(&f.request().call_id, "reader", 1);
    assert_eq!(first["send_id"], original);
    assert_eq!(first["yield"], true);
    until(|| sends(&f).len() >= 2 || !f.outputs().is_empty()).await;
    let retry_id = format!("{original}-r2");
    let mut retry = first;
    retry.as_object_mut().unwrap().remove("yield");
    retry["send_id"] = json!(retry_id);
    assert_eq!(sends(&f)[1..], [retry]);
    let writes = f.display.calls();
    assert_eq!(writes.len(), 2);
    for (write, id) in writes.iter().zip([&original, &retry_id]) {
        assert_eq!(write.method, "display.write");
        let write: NoticeWrite = serde_json::from_value(write.params.clone()).unwrap();
        assert_eq!(&write.send_id, id);
        assert_eq!(write.session, "invented-head");
        assert_eq!(json!(write.body.data), json!({"said":"invented request"}));
    }

    // A reply can arrive before the send receipt does.
    for (id, call_key, outcome) in [
        (&retry_id, "answer-one", "accepted"),
        (&original, "answer-two", "duplicate"),
    ] {
        let reply = serde_json::from_value(json!({
            "agent_id": f.request().agent_id, "session": "invented-head", "send_id": id,
            "mid": "invented-mid", "call_key": call_key, "text": "invented answer",
            "has_media": false, "level": "chat"
        }))
        .unwrap();
        assert_eq!(f.f.calls.voice_reply(reply), outcome);
    }
    release.notify_one();
    until(|| f.outputs().len() == 1).await;
    assert_eq!(f.outputs()[0].1, "passed on");

    spoken(&updates, "two", "invented follow-up");
    handoff(&updates, "pass-again");
    until(|| f.outputs().len() == 2).await;
    assert_eq!(f.outputs()[1].1, "passed on");
    let sent = sends(&f);
    assert_eq!(sent.len(), 3);
    assert_eq!(
        sent[2]["send_id"],
        hand_off_send_id(&f.request().call_id, "reader", 2)
    );
    assert!(sent[2].get("yield").is_none());
    assert_eq!(sent[2]["delivery"], json!(["steer", "idle_start"]));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn yield_fallback_and_ordinary_delivery_each_get_one_resend() {
    for plan_lag_first in [true, false] {
        let f = FrontFixture::new();
        describe_yield_runner(&f.runner);
        let mut replies = vec![
            plan_lag_refusal(),
            RunnerReply::Answer(json!({"state":"not_delivered","reason":"withdrawn"})),
            receipt("pending"),
        ];
        if !plan_lag_first {
            replies.swap(0, 1);
        }
        f.runner.script("session.send", replies);
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "invented request");
        handoff(&updates, "pass");
        until(|| f.outputs().len() == 1).await;
        assert_eq!(f.outputs()[0].1, "passed on");
        let sent = sends(&f);
        assert_eq!(sent.len(), 3);
        let original = hand_off_send_id(&f.request().call_id, "reader", 1);
        assert_eq!(sent[0]["send_id"], original);
        assert_eq!(sent[1]["send_id"], format!("{original}-r2"));
        assert_eq!(sent[2]["send_id"], format!("{original}-r3"));
        assert_eq!(sent[0]["yield"], true);
        if plan_lag_first {
            assert!(sent[1].get("yield").is_none());
        } else {
            assert_eq!(sent[1]["yield"], true);
        }
        assert!(sent[2].get("yield").is_none());
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_direct_yield_refusal_allows_the_fallback() {
    for (code, field) in [("invalid_params", "delivery"), ("send_id_reuse", "yield")] {
        let f = FrontFixture::new();
        describe_yield_runner(&f.runner);
        f.runner.script(
            "session.send",
            vec![
                RunnerReply::Refused(json!({"code":code,"detail":{"field":field}})),
                receipt("pending"),
            ],
        );
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "invented request");
        handoff(&updates, "pass");
        until(|| f.outputs().len() == 1).await;
        assert_eq!(f.outputs()[0].1, "could not pass it on");
        let sent = sends(&f);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["yield"], true);
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn host_refused_send_fails_without_resending() {
    let f = FrontFixture::new();
    let reply = not_delivered_vector("send.json", "host_refused");
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Answer(reply.clone()),
            RunnerReply::Answer(reply),
        ],
    );
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| f.outputs().len() == 1).await;
    assert_eq!(f.outputs()[0].1, "could not pass it on");
    assert_eq!(sends(&f).len(), 1);
    assert!(!f
        .runner
        .calls()
        .iter()
        .any(|call| matches!(call.method.as_str(), "session.send_status" | "run.status")));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn host_refused_status_clears_passed_marker_without_resending() {
    let f = FrontFixture::new();
    full_description(&f);
    let reply = not_delivered_vector("send-status.json", "host_refused");
    f.runner.script(
        "session.send",
        vec![receipt("pending"), RunnerReply::Answer(reply.clone())],
    );
    f.runner
        .script("session.send_status", vec![RunnerReply::Answer(reply)]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| f.outputs().len() == 1).await;
    assert_eq!(f.outputs()[0].1, "passed on");
    tokio::time::advance(Duration::from_secs(2)).await;
    until(|| {
        f.runner
            .calls()
            .iter()
            .any(|call| call.method == "session.send_status")
    })
    .await;
    turns().await;
    assert_eq!(sends(&f).len(), 1);
    f.f.calls
        .ended("reader", CallEndedRequest::new(f.request().call_id))
        .await
        .unwrap();
    until(|| sends(&f).len() == 2).await;
    assert!(sends(&f)[1]["send_id"].as_str().unwrap().ends_with("-end"));
    let message = sends(&f)[1]["prompt"].as_str().unwrap().to_owned();
    assert!(message.contains("invented request"));
    assert!(!message.contains("[passed to you]"));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn windows_wait_claim_pending_turns_and_carry_late_turns_in_item_order() {
    let f = FrontFixture::new();
    f.runner.script(
        "session.send",
        vec![receipt("pending"), receipt("pending"), receipt("pending")],
    );
    let updates = f.attach_runtime().await;
    updates
        .send(CallUpdate::ItemOpened("early".into()))
        .unwrap();
    handoff(&updates, "first");
    turns().await;
    assert!(sends(&f).is_empty());
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "early".into(),
            text: "Please build it\nnot model words".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::ItemClosed("early".into()))
        .unwrap();
    until(|| f.outputs().len() == 1).await;
    assert_eq!(f.outputs()[0].1, "passed on");
    let first = sends(&f)[0].clone();
    assert_eq!(
        first["send_id"],
        hand_off_send_id(&f.request().call_id, "reader", 1)
    );
    assert_eq!(first["delivery"], json!(["steer", "idle_start"]));
    assert!(first.get("yield").is_none());
    assert_eq!(first["prompt"], hand_off_message("The person is on a live call with your voice and hears your reply. Answer with say, reply_to this message, in one to three sentences, then carry on. These are their spoken words, transcribed. Talking something over is not approval for something hard to undo: ask first. If these words correct or cancel something they asked earlier on this call, follow the latest. Put links, commands and anything long in the chat, and keep the spoken answer short. If it will take more than a minute, first send a short say with a key saying what you're doing, then answer with the same key and done: true.", &["Please build it\nnot model words".into()]));
    updates.send(CallUpdate::ItemOpened("late".into())).unwrap();
    spoken(&updates, "next", "second request");
    handoff(&updates, "second");
    turns().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| sends(&f).len() == 2).await;
    assert!(!sends(&f)[1]["prompt"]
        .as_str()
        .unwrap()
        .contains("Please build"));
    assert_eq!(sends(&f)[1]["delivery"], json!(["steer", "idle_start"]));
    assert!(sends(&f)[1]["prompt"]
        .as_str()
        .unwrap()
        .contains("second request"));
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "late".into(),
            text: "late request".into(),
        })
        .unwrap();
    updates.send(CallUpdate::ItemClosed("late".into())).unwrap();
    handoff(&updates, "third");
    until(|| sends(&f).len() == 3).await;
    assert!(sends(&f)[2]["prompt"]
        .as_str()
        .unwrap()
        .contains("late request"));
    assert!(!sends(&f)[2]["prompt"]
        .as_str()
        .unwrap()
        .contains("second request"));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn ordered_handoff_never_waits_for_ask() {
    let f = FrontFixture::new();
    full_description(&f);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("looked up", "end_turn")),
        }],
    );
    f.runner.script("session.send", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    updates
        .send(function("ask", "ask", r#"{"question":"status?"}"#))
        .unwrap();
    entered.notified().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| sends(&f).len() == 1).await;
    assert_eq!(sends(&f)[0]["delivery"], json!(["steer", "idle_start"]));
    until(|| f.outputs().len() == 1).await;
    assert_eq!(f.outputs()[0], ("pass".into(), "passed on".into()));
    release.notify_one();
    until(|| f.outputs().len() == 2).await;
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn handoff_refuses_without_ordered_steer_and_idle_start() {
    for order in [
        None,
        Some(["steer"].as_slice()),
        Some(["idle_start"].as_slice()),
    ] {
        let f = FrontFixture::new();
        f.describe_delivery(true, order);
        f.runner.script("session.send", vec![receipt("pending")]);
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "invented request");
        handoff(&updates, "pass");
        until(|| f.outputs().len() == 1).await;
        assert_eq!(
            f.outputs()[0],
            ("pass".into(), "could not pass it on".into())
        );
        assert!(sends(&f).is_empty());
        assert!(f.display.calls().is_empty());
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn handoff_writes_only_spoken_words_before_send_under_same_id() {
    use cortexkit_role_tool_display::NoticeWrite;

    let f = FrontFixture::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.display.script(
        "display.write",
        vec![RunnerReply::Held {
            entered,
            release: release.clone(),
            reply: Box::new(RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec())),
        }],
    );
    f.runner.script("session.send", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "Is the release ready?\nPlease check.");
    updates
        .send(CallUpdate::FrontTranscript {
            item_id: "voice".into(),
            text: "I will check for you.".into(),
        })
        .unwrap();
    spoken(&updates, "two", "And the café build?");
    handoff(&updates, "pass");
    until(|| !f.display.calls().is_empty() || !sends(&f).is_empty()).await;
    assert!(sends(&f).is_empty(), "notice must precede the send");
    let calls = f.display.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].method, "display.write");
    let write: NoticeWrite = serde_json::from_value(calls[0].params.clone()).unwrap();
    assert_eq!(write.kind, "notice");
    assert_eq!(
        write.runner,
        subc_protocol::Principal::Reserved {
            module_id: "invented-runner".into()
        }
    );
    assert_eq!(write.session, "invented-head");
    assert_eq!(write.body.view, "hand_off:1");
    assert!(write.body.key.is_none());
    assert_eq!(
        json!(write.body.data),
        json!({"said":"Is the release ready?\nPlease check.\nAnd the café build?"})
    );
    release.notify_one();
    until(|| f.outputs().len() == 1).await;
    assert_eq!(sends(&f)[0]["send_id"], write.send_id);
    assert_eq!(f.outputs()[0].1, "passed on");
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_call_card_has_both_sides_and_the_hand_off_that_arrived() {
    let f = FrontFixture::new();
    full_description(&f);
    f.runner
        .script("session.fork_ask", vec![answer("looked up", "end_turn")]);
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Answer(json!({"state":"not_delivered","reason":"withdrawn"})),
            receipt("pending"),
            receipt("pending"),
        ],
    );
    let updates = f.attach_runtime().await;
    updates
        .send(function("ask", "ask", r#"{"question":"status?"}"#))
        .unwrap();
    until(|| f.outputs().len() == 1).await;
    spoken(&updates, "one", "Restart the build.");
    handoff(&updates, "pass");
    until(|| f.outputs().len() == 2).await;
    updates
        .send(CallUpdate::FrontTranscript {
            item_id: "voice".into(),
            text: "I passed it on.".into(),
        })
        .unwrap();
    turns().await;
    f.end_runtime().await;
    until(|| sends(&f).len() == 3).await;
    let sent = sends(&f);
    assert_eq!(
        sent[1]["send_id"],
        json!(format!("{}-r2", sent[0]["send_id"].as_str().unwrap()))
    );
    let write = f.display.calls().pop().unwrap().params;
    assert_eq!(write["send_id"], sent[2]["send_id"]);
    assert_eq!(write["body"]["view"], "call:1");
    let data = &write["body"]["data"];
    assert_eq!(
        data["lines"],
        json!([
            {"who": "person", "text": "Restart the build."},
            {"who": "fonso", "text": "I passed it on."},
        ])
    );
    assert_eq!(data["passed_on"], json!([sent[1]["send_id"]]));
    assert_eq!(data["call_id"], f.request().call_id);
    assert!(data.get("camera").is_none());
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn handoff_sends_after_notice_refusal_or_short_deadline() {
    for hangs in [false, true] {
        let f = FrontFixture::new();
        let refusal = RunnerReply::Refused(json!({"code":"module_warming"}));
        let reply = if hangs {
            RunnerReply::Held {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
                reply: Box::new(refusal),
            }
        } else {
            refusal
        };
        f.display.script("display.write", vec![reply]);
        f.runner.script("session.send", vec![receipt("pending")]);
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "invented request");
        handoff(&updates, "pass");
        until(|| !f.display.calls().is_empty() || !sends(&f).is_empty()).await;
        if hangs {
            assert!(sends(&f).is_empty());
            tokio::time::advance(Duration::from_millis(750)).await;
        }
        until(|| f.outputs().len() == 1).await;
        assert_eq!(f.outputs()[0].1, "passed on");
        assert_eq!(sends(&f).len(), 1);
        assert_eq!(f.display.calls().len(), 1);
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn send_unknown_retries_same_id_and_deadline_never_releases_ambiguous_turns() {
    for ambiguous in [false, true] {
        let f = FrontFixture::new();
        let mut replies = Vec::new();
        if ambiguous {
            replies.push(RunnerReply::Unavailable);
        }
        replies
            .extend((0..30).map(|_| RunnerReply::Refused(json!({"code":"scope_owner_mismatch"}))));
        f.runner.script("session.send", replies);
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "request");
        handoff(&updates, "pass");
        until(|| sends(&f).len() == 1).await;
        for _ in 0..25 {
            tokio::time::advance(Duration::from_secs(5)).await;
            turns().await;
        }
        assert!(sends(&f).iter().all(|send| send == &sends(&f)[0]));
        f.runner.script("session.send", vec![receipt("pending")]);
        handoff(&updates, "again");
        until(|| f.outputs().len() == 2).await;
        assert_eq!(
            f.outputs()[1].1,
            if ambiguous {
                "nothing new to pass on"
            } else {
                "passed on"
            }
        );
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn lost_reply_then_other_refusal_checks_status_before_unclaiming() {
    let f = FrontFixture::new();
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Unavailable,
            RunnerReply::Refused(json!({"code":"invalid_params"})),
        ],
    );
    f.runner
        .script("session.send_status", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "request");
    handoff(&updates, "pass");
    until(|| sends(&f).len() == 1).await;
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| f.outputs().len() == 1).await;
    assert_eq!(sends(&f)[0], sends(&f)[1]);
    handoff(&updates, "again");
    until(|| f.outputs().len() == 2).await;
    assert_eq!(f.outputs()[1].1, "nothing new to pass on");
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn lost_yield_reply_then_plan_lag_refusal_reconciles_the_original_id() {
    let f = FrontFixture::new();
    describe_yield_runner(&f.runner);
    f.runner.script(
        "session.send",
        vec![RunnerReply::Unavailable, plan_lag_refusal()],
    );
    f.runner
        .script("session.send_status", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "invented request");
    handoff(&updates, "pass");
    until(|| !sends(&f).is_empty()).await;
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| f.outputs().len() == 1).await;
    let sent = sends(&f);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0]["yield"], true);
    assert_eq!(sent[0], sent[1]);
    let status = f
        .runner
        .calls()
        .into_iter()
        .find(|call| call.method == "session.send_status")
        .unwrap();
    assert_eq!(status.params["send_id"], sent[0]["send_id"]);
    assert_eq!(f.outputs()[0].1, "passed on");
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn retryable_not_delivered_and_handover_run_error_resend_once_then_fail() {
    for reason in [
        "withdrawn",
        "future-reason",
        "handover_failed",
        "host_unavailable",
        "handover-run-error",
    ] {
        let f = FrontFixture::new();
        full_description(&f);
        if reason == "handover-run-error" {
            f.runner
                .script("session.send", vec![receipt("active"), receipt("active")]);
            f.runner.script("run.status", (0..2).map(|_| RunnerReply::Answer(json!({"state":"error", "error":{"class":"handover_failed","message":"invented failure","provider_code":"invented"}}))).collect());
        } else {
            f.runner.script(
                "session.send",
                (0..2)
                    .map(|_| RunnerReply::Answer(json!({"state":"not_delivered","reason":reason})))
                    .collect(),
            );
        }
        let updates = f.attach_runtime().await;
        spoken(&updates, "one", "request");
        handoff(&updates, "pass");
        until(|| f.outputs().len() == 1).await;
        assert_eq!(f.outputs()[0].1, "could not pass it on");
        let sends = sends(&f);
        assert_eq!(sends.len(), 2);
        assert_eq!(
            sends[1]["send_id"],
            format!("{}-r2", sends[0]["send_id"].as_str().unwrap())
        );
        assert_eq!(sends[0]["prompt"], sends[1]["prompt"]);
        assert_eq!(
            f.runner
                .calls()
                .iter()
                .filter(|call| call.method == "session.fork_prepare")
                .count(),
            1
        );
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn clean_run_rebuilds_pack_and_replaces_fork_only_after_inflight_ask_finishes() {
    let f = FrontFixture::new();
    full_description(&f);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.fork_ask",
        vec![
            RunnerReply::Held {
                entered: entered.clone(),
                release: release.clone(),
                reply: Box::new(answer("old answer", "end_turn")),
            },
            answer("new answer", "end_turn"),
        ],
    );
    f.runner.script("session.send", vec![receipt("active")]);
    f.runner.script(
        "run.status",
        vec![
            RunnerReply::Unavailable,
            RunnerReply::Answer(json!({"state":"completed"})),
        ],
    );
    f.runner
        .script("session.send_status", vec![receipt("finished")]);
    let updates = f.attach_runtime().await;
    updates
        .send(function("ask-old", "ask", r#"{"question":"old?"}"#))
        .unwrap();
    entered.notified().await;
    // The clean run's end reads the session again; its new line is appended.
    f.script_recent("[9] A: Done", 9);
    spoken(&updates, "one", "request");
    handoff(&updates, "pass");
    until(|| sends(&f).len() == 1).await;
    tokio::time::advance(Duration::from_secs(2)).await;
    until(|| {
        f.runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_prepare")
            .count()
            == 2
    })
    .await;
    until(|| f.appends().len() == 1).await;
    assert!(!f
        .runner
        .calls()
        .iter()
        .any(|call| call.method == "session.fork_end"));
    updates
        .send(function("ask-new", "ask", r#"{"question":"new?"}"#))
        .unwrap();
    turns().await;
    assert_eq!(f.asks().len(), 1);
    release.notify_one();
    until(|| f.asks().len() == 2).await;
    assert_eq!(f.asks()[0]["fork_id"], "fork-1");
    assert_eq!(f.asks()[1]["fork_id"], "fork-2");
    until(|| {
        f.runner
            .calls()
            .iter()
            .any(|call| call.method == "session.fork_end" && call.params["fork_id"] == "fork-1")
    })
    .await;
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_transcript_refused_at_the_next_step_waits_for_the_next_turn() {
    let f = FrontFixture::new();
    let _updates = f.attach_runtime().await;
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Refused(
                json!({"code": "invalid_params", "detail": {"field": "delivery"}}),
            ),
            receipt("finished"),
        ],
    );
    let task = tokio::spawn(handoffs::end(
        live(&f),
        f.request().call_id.clone(),
        "reader".into(),
        "quoted transcript".into(),
        card("fallback"),
    ));
    until(|| sends(&f).len() == 2).await;
    let sent = sends(&f);
    assert_eq!(sent[0]["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(sent[1]["delivery"], "queue");
    assert_eq!(sent[1]["prompt"], sent[0]["prompt"]);
    assert_ne!(sent[1]["send_id"], sent[0]["send_id"]);
    let records = f.display.calls();
    assert_eq!(records.len(), 2);
    for (record, send) in records.iter().zip(&sent) {
        assert_eq!(record.params["send_id"], send["send_id"]);
        assert_eq!(record.params["body"], json!(card("fallback")));
    }
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn transcript_end_follows_pending_resend_run_failure_and_ninety_second_bound() {
    for run_failure in [false, true] {
        let f = FrontFixture::new();
        describe_yield_runner(&f.runner);
        let _updates = f.attach_runtime().await;
        f.runner
            .script("session.send", vec![receipt("pending"), receipt("active")]);
        f.runner.script(
            "session.send_status",
            vec![if run_failure {
                receipt("active")
            } else {
                RunnerReply::Answer(json!({"state":"not_delivered","reason":"withdrawn"}))
            }],
        );
        f.runner.script("run.status", if run_failure { vec![RunnerReply::Answer(json!({"state":"error","error":{"class":"handover_failed","message":"invented","provider_code":"invented"}})), RunnerReply::Answer(json!({"state":"completed"}))] } else { vec![RunnerReply::Answer(json!({"state":"completed"}))] });
        let task = tokio::spawn(handoffs::end(
            live(&f),
            f.request().call_id.clone(),
            "reader".into(),
            "quoted transcript".into(),
            card("resend"),
        ));
        until(|| sends(&f).len() == 1).await;
        tokio::time::advance(Duration::from_secs(2)).await;
        task.await.unwrap();
        let ids: Vec<_> = sends(&f)
            .iter()
            .map(|send| send["send_id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(ids.len(), 2);
        assert!(ids[0].ends_with("-end"));
        assert_eq!(ids[1], format!("{}-r2", ids[0]));
        assert!(sends(&f)
            .iter()
            .all(|send| send["delivery"] == json!(["steer", "idle_start"])
                && send.get("yield").is_none()));
        let records: Vec<_> = f
            .display
            .calls()
            .iter()
            .map(|write| write.params["send_id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(records, ids, "each send id has its card's record");
        f.runner.script("session.send", vec![receipt("pending")]);
        let start = tokio::time::Instant::now();
        handoffs::end(
            live(&f),
            f.request().call_id,
            "reader".into(),
            "transcript".into(),
            card("bound"),
        )
        .await;
        assert_eq!(
            tokio::time::Instant::now().duration_since(start),
            Duration::from_secs(90)
        );
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[test]
fn transcript_keeps_order_answers_markers_whole_entries_and_utf8_cap() {
    let mut transcript = Transcript::default();
    assert!(transcript.message(&Default::default()).is_none());
    transcript.observe(&CallUpdate::ItemOpened("one".into()));
    transcript.ask("lookup", "question");
    transcript.observe(&CallUpdate::FrontTranscript {
        item_id: "front".into(),
        text: "spoken answer".into(),
    });
    transcript.observe(&CallUpdate::InputTranscript {
        item_id: "one".into(),
        text: "person words".into(),
    });
    transcript.handoff("passed");
    transcript.handoff("failed");
    let message = transcript
        .message(&std::collections::HashSet::from(["passed".into()]))
        .unwrap();
    assert!(message.contains("> the person: person words\n> ask: question\n> answer: no answer\n> voice front: spoken answer\n> [passed to you]\n"));
    assert_eq!(message.matches("[passed to you]").count(), 1);
    assert!(!message.contains("earlier entries"));
    transcript.answer("lookup", Some("found it".into()));
    assert!(transcript
        .message(&Default::default())
        .unwrap()
        .contains("> answer: found it"));
    transcript.observe(&CallUpdate::FrontTranscript {
        item_id: "huge".into(),
        text: "é\n".repeat(40_000),
    });
    let message = transcript.message(&Default::default()).unwrap();
    assert!(message.len() <= 80_000);
    assert!(message.ends_with("é\n"));
    assert!(message.contains("[3 earlier entries left out]"));
}

#[tokio::test(start_paused = true)]
async fn relocation_keeps_retries_and_polls_on_old_target_but_resend_uses_new_target() {
    let b = RunnerFake::new();
    describe_runner(&b, true);
    b.script(
        "session.fork_prepare",
        vec![RunnerReply::Answer(json!({"fork_id":"fork-b"}))],
    );
    b.script("session.fork_ask", vec![answer("new target", "end_turn")]);
    b.script("session.send", vec![receipt("pending")]);
    let f = FrontFixture::with_relocation(Some(b.clone()));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("old target", "end_turn")),
        }],
    );
    f.runner.script(
        "session.send",
        vec![RunnerReply::Unavailable, receipt("pending")],
    );
    f.runner.script(
        "session.send_status",
        vec![RunnerReply::Answer(
            json!({"state":"not_delivered","reason":"withdrawn"}),
        )],
    );
    let updates = f.attach_runtime().await;
    updates
        .send(function("ask-a", "ask", r#"{"question":"old?"}"#))
        .unwrap();
    entered.notified().await;
    spoken(&updates, "one", "request");
    handoff(&updates, "pass");
    until(|| sends(&f).len() == 1).await;
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| sends(&f).len() == 2).await;
    assert_eq!(sends(&f)[0], sends(&f)[1]);
    f.directory.locate.store(4, Ordering::SeqCst);
    crate::realtime::calls::front::refresh(f.f.calls.clone(), live(&f), f.request().agent_id)
        .await
        .unwrap();
    assert!(!f
        .runner
        .calls()
        .iter()
        .any(|call| call.method == "session.fork_end"));
    tokio::time::advance(Duration::from_secs(2)).await;
    until(|| b.calls().iter().any(|call| call.method == "session.send")).await;
    let resend = b
        .calls()
        .into_iter()
        .find(|call| call.method == "session.send")
        .unwrap()
        .params;
    assert_eq!(
        resend["send_id"],
        format!("{}-r2", sends(&f)[0]["send_id"].as_str().unwrap())
    );
    assert_eq!(sends(&f)[0]["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(resend["delivery"], json!(["steer", "idle_start"]));
    let display = f.display.calls();
    assert_eq!(display.len(), 2, "only new send identities get a notice");
    assert_eq!(display[0].params["send_id"], sends(&f)[0]["send_id"]);
    assert_eq!(display[0].params["session"], "invented-head");
    assert_eq!(display[1].params["send_id"], resend["send_id"]);
    assert_eq!(display[1].params["session"], "relocated-head");
    assert_eq!(display[0].params["body"], display[1].params["body"]);
    assert!(f
        .runner
        .calls()
        .iter()
        .any(|call| call.method == "session.send_status"));
    release.notify_one();
    until(|| f.outputs().len() == 2).await;
    updates
        .send(function("ask-b", "ask", r#"{"question":"new?"}"#))
        .unwrap();
    until(|| f.outputs().len() == 3).await;
    assert_eq!(f.asks()[0]["fork_id"], "fork-1");
    assert!(b
        .calls()
        .iter()
        .any(|call| call.method == "session.fork_ask" && call.params["fork_id"] == "fork-b"));
    assert!(f
        .runner
        .calls()
        .iter()
        .any(|call| call.method == "session.fork_end" && call.params["fork_id"] == "fork-1"));
    assert!(!b
        .calls()
        .iter()
        .any(|call| call.method == "session.fork_end" && call.params["fork_id"] == "fork-1"));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn failed_or_unsupported_relocation_keeps_old_fork_and_send_target() {
    for supported in [false, true] {
        let b = RunnerFake::new();
        describe_runner(&b, supported);
        b.script(
            "session.fork_prepare",
            vec![RunnerReply::Refused(json!({"code":"unavailable"}))],
        );
        let f = FrontFixture::with_relocation(Some(b.clone()));
        f.runner
            .script("session.fork_ask", vec![answer("old target", "end_turn")]);
        f.runner.script("session.send", vec![receipt("pending")]);
        let updates = f.attach_runtime().await;
        f.directory.locate.store(4, Ordering::SeqCst);
        assert!(crate::realtime::calls::front::refresh(
            f.f.calls.clone(),
            live(&f),
            f.request().agent_id
        )
        .await
        .is_none());
        updates
            .send(function("ask", "ask", r#"{"question":"still old?"}"#))
            .unwrap();
        spoken(&updates, "one", "request");
        handoff(&updates, "pass");
        until(|| f.outputs().len() == 2).await;
        assert_eq!(f.asks()[0]["fork_id"], "fork-1");
        assert_eq!(sends(&f).len(), 1);
        assert!(!b
            .calls()
            .iter()
            .any(|call| matches!(call.method.as_str(), "session.fork_ask" | "session.send")));
        f.end_runtime().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn clean_run_during_gone_fork_recovery_shares_one_prepare_and_closing_ends_returned_fork() {
    for closing in [false, true] {
        let f = FrontFixture::new();
        full_description(&f);
        let updates = f.attach_runtime().await;
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        f.runner.script(
            "session.fork_prepare",
            vec![RunnerReply::Held {
                entered: entered.clone(),
                release: release.clone(),
                reply: Box::new(RunnerReply::Answer(json!({"fork_id":"recovered"}))),
            }],
        );
        f.runner.script(
            "session.fork_ask",
            vec![
                RunnerReply::Refused(json!({"code":"unknown_fork"})),
                answer("recovered", "end_turn"),
            ],
        );
        f.runner.script("session.send", vec![receipt("active")]);
        f.runner.script(
            "run.status",
            vec![RunnerReply::Answer(json!({"state":"completed"}))],
        );
        updates
            .send(function("ask", "ask", r#"{"question":"recover?"}"#))
            .unwrap();
        entered.notified().await;
        spoken(&updates, "one", "request");
        handoff(&updates, "pass");
        until(|| {
            f.runner
                .calls()
                .iter()
                .any(|call| call.method == "run.status")
        })
        .await;
        turns().await;
        assert_eq!(
            f.runner
                .calls()
                .iter()
                .filter(|call| call.method == "session.fork_prepare")
                .count(),
            2
        );
        if closing {
            f.end_runtime().await;
        }
        release.notify_one();
        if closing {
            until(|| {
                f.runner.calls().iter().any(|call| {
                    call.method == "session.fork_end" && call.params["fork_id"] == "recovered"
                })
            })
            .await;
            assert_eq!(f.asks().len(), 1);
        } else {
            until(|| f.outputs().len() == 2).await;
            assert_eq!(f.asks()[1]["fork_id"], "recovered");
            f.end_runtime().await;
        }
        assert_eq!(
            f.runner
                .calls()
                .iter()
                .filter(|call| call.method == "session.fork_prepare")
                .count(),
            2
        );
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn latest_failed_resend_removes_passed_marker_and_final_read_keeps_words() {
    let f = FrontFixture::new();
    f.runner.script(
        "session.send",
        vec![
            receipt("pending"),
            RunnerReply::Refused(json!({"code":"invalid_params"})),
            receipt("pending"),
        ],
    );
    f.runner.script(
        "session.send_status",
        vec![RunnerReply::Answer(
            json!({"state":"not_delivered","reason":"future-reason"}),
        )],
    );
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "request");
    handoff(&updates, "pass");
    until(|| f.outputs().len() == 1).await;
    tokio::time::advance(Duration::from_secs(2)).await;
    until(|| sends(&f).len() == 2).await;
    turns().await;
    updates.send(CallUpdate::ItemOpened("last".into())).unwrap();
    turns().await;
    let service = f.f.calls.clone();
    let call = f.request().call_id;
    let ending =
        tokio::spawn(async move { service.ended("reader", CallEndedRequest::new(call)).await });
    turns().await;
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "last".into(),
            text: "last words".into(),
        })
        .unwrap();
    updates.send(CallUpdate::ItemClosed("last".into())).unwrap();
    ending.await.unwrap().unwrap();
    until(|| sends(&f).len() == 3).await;
    let message = sends(&f)[2]["prompt"].as_str().unwrap().to_owned();
    assert!(message.contains("> the person: last words"));
    assert!(!message.contains("[passed to you]"));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn closing_transcript_preserves_pending_marker_and_abandoned_ask_positions() {
    let f = FrontFixture::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release,
            reply: Box::new(answer("unused answer", "end_turn")),
        }],
    );
    f.runner
        .script("session.send", vec![receipt("pending"), receipt("pending")]);
    let updates = f.attach_runtime().await;
    spoken(&updates, "one", "request");
    updates
        .send(function("ask-one", "ask", r#"{"question":"first lookup"}"#))
        .unwrap();
    entered.notified().await;
    handoff(&updates, "pass");
    updates
        .send(function(
            "ask-two",
            "ask",
            r#"{"question":"queued lookup"}"#,
        ))
        .unwrap();
    updates
        .send(CallUpdate::FrontTranscript {
            item_id: "front".into(),
            text: "I am checking".into(),
        })
        .unwrap();
    until(|| f.outputs().len() == 1).await;
    f.end_runtime().await;
    until(|| sends(&f).len() == 2).await;
    let message = sends(&f)[1]["prompt"].as_str().unwrap().to_owned();
    assert!(message.contains("> the person: request\n> ask: first lookup\n> answer: no answer\n> [passed to you]\n> ask: queued lookup\n> answer: no answer\n> voice front: I am checking\n"));
    assert!(!message.contains("unused answer"));
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn closing_without_spoken_turns_sends_no_transcript() {
    let f = FrontFixture::new();
    let updates = f.attach_runtime().await;
    updates
        .send(function("ask", "ask", r#"{"question":"unanswered"}"#))
        .unwrap();
    until(|| f.outputs().len() == 1).await;
    f.end_runtime().await;
    turns().await;
    assert!(sends(&f).is_empty());
    f.f.calls.shutdown().await;
}

#[test]
fn transcript_cap_keeps_newest_whole_entries_and_failed_transcription_is_not_a_window() {
    let mut transcript = Transcript::default();
    transcript.observe(&CallUpdate::ItemOpened("failed".into()));
    transcript.observe(&CallUpdate::InputTranscriptionFailed {
        item_id: "failed".into(),
    });
    transcript.observe(&CallUpdate::ItemClosed("failed".into()));
    assert!(transcript.window(&Default::default()).is_empty());
    transcript.observe(&CallUpdate::FrontTranscript {
        item_id: "old".into(),
        text: "a".repeat(50_000),
    });
    transcript.observe(&CallUpdate::FrontTranscript {
        item_id: "new".into(),
        text: "b".repeat(50_000),
    });
    let message = transcript.message(&Default::default()).unwrap();
    assert!(message.contains("[1 earlier entries left out]"));
    assert!(message.ends_with(&format!("> voice front: {}\n", "b".repeat(50_000))));
    assert!(!message.contains(&"a".repeat(50_000)));
}
