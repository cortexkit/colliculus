//! The agent's answers on Duplex, which the voice fetches with `check_replies`.

use super::{
    binding::binding,
    front::{LiveFixture, AGENT, CALL, PRINCIPAL},
    reports::attach,
    token::{allow, TokenFixture, NOW},
    tools::runner,
    transcript::restart,
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::fake::{RunnerFake, RunnerReply},
    realtime::calls::*,
};
use colliculus_core::{
    realtime::{GeminiHandOffAttempt, GeminiReply},
    store::Store,
};
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_media::handoff::hand_off_send_id;
use serde_json::{json, Value};

const PASSED: &str =
    "Passed on. The person can ask for the answer at any time, and it will also be in the chat.";
const NOTHING_PASSED: &str = "Nothing was passed on during this call.";
const NO_ANSWER: &str = "No answer yet.";
const ALL_ANSWERED: &str = "Nothing new. Every request passed on has been answered.";
const MORE: &str = "More is waiting: call check_replies again.";
const RESULT_LIMIT: usize = 16_384;

async fn fixture_on(model: LiveModel) -> TokenFixture {
    prepared(TokenFixture::for_model(
        model,
        1,
        BudgetFake::new([allow()]),
    ))
    .await
    .0
}

async fn prepared(mut f: TokenFixture) -> (TokenFixture, RunnerFake) {
    let runner = runner(&mut f, vec![], true);
    runner.script(
        "session.send",
        (0..4)
            .map(|_| RunnerReply::Answer(json!({"state":"pending","run_id":"run-one"})))
            .collect(),
    );
    attach(&f).await;
    (f, runner)
}

fn say_line(f: &TokenFixture, seq: u64) {
    f.f.calls
        .gemini_call_report(
            PRINCIPAL,
            CallReportRequest::new(
                CALL.into(),
                seq,
                vec![],
                vec![TranscriptLine::new(
                    format!("line-{seq}"),
                    TranscriptSpeaker::Person,
                    "Please do the work.".into(),
                )],
                vec![],
            ),
        )
        .unwrap();
}

async fn tool(
    calls: &Arc<Calls>,
    id: &str,
    name: &str,
    args: Value,
    elapsed: u64,
) -> ToolCallAnswer {
    calls
        .gemini_tool_call(
            PRINCIPAL,
            ToolCallRequest::new(CALL.into(), id.into(), WatchTool::new(name), args, elapsed),
        )
        .await
        .unwrap()
}

async fn check(f: &TokenFixture, id: &str) -> String {
    let answer = tool(&f.f.calls, id, "check_replies", json!({}), 0).await;
    answer.validate().unwrap();
    assert!(!answer.is_error, "{}", answer.result);
    answer.result
}

/// Passes the call's `n`th request on and gives the id its answers name.
async fn pass_on(f: &TokenFixture, n: u64) -> String {
    say_line(f, n);
    let answer = tool(
        &f.f.calls,
        &format!("hand-off-{n}"),
        "hand_off",
        json!({}),
        0,
    )
    .await;
    assert_eq!(answer, ToolCallAnswer::new(PASSED.into(), false));
    hand_off_send_id(CALL, PRINCIPAL, n)
}

/// `progress` marks a note about work still going on.
fn reply(f: &TokenFixture, send_id: &str, key: &str, progress: bool, text: &str) -> &'static str {
    let mut reply = json!({
        "agent_id":AGENT, "session":"invented-head", "send_id":send_id, "mid":"invented-mid",
        "call_key":key, "text":text, "has_media":false, "level":"chat"
    });
    if progress {
        reply["key"] = json!("invented-key");
    }
    f.f.calls
        .voice_reply(serde_json::from_value(reply).unwrap())
}

fn answered(text: &str) -> String {
    format!(
        "[your full self answered the request you passed on; the person didn't say this and \
         hasn't heard it: tell them now]\n{text}"
    )
}

fn progressed(text: &str) -> String {
    format!(
        "[your full self sent progress on the request you passed on; the person didn't say this \
         and hasn't heard it: tell them now]\n{text}"
    )
}

fn watch(f: &TokenFixture) -> CallWatch {
    f.f.calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap()
}

fn replies(f: &TokenFixture) -> Vec<GeminiReply> {
    binding(&f.vendor.row()).replies.clone()
}

#[tokio::test(start_paused = true)]
async fn duplex_gives_each_message_out_once_on_request_and_never_says_it() {
    let f = fixture_on(LiveModel::Duplex1).await;
    let mut events = watch(&f).events;
    assert_eq!(check(&f, "before").await, NOTHING_PASSED);

    let first = pass_on(&f, 1).await;
    assert_eq!(check(&f, "open").await, NO_ANSWER);
    assert_eq!(reply(&f, &first, "key-1", true, "Reading it."), "accepted");
    assert_eq!(reply(&f, &first, "key-1", true, "Reading it."), "duplicate");
    assert_eq!(reply(&f, "invented-send", "key-1", false, "?"), "no_call");
    let progress = format!("{}\n\n{NO_ANSWER}", progressed("Reading it."));
    assert_eq!(check(&f, "progress").await, progress);
    // The note was given out, so it isn't repeated under another id.
    assert_eq!(check(&f, "still-open").await, NO_ANSWER);

    reply(&f, &first, "key-2", true, "Half done.");
    reply(&f, &first, "key-3", true, "Nearly done.");
    assert_eq!(replies(&f).len(), 3);
    assert_eq!(reply(&f, &first, "key-4", false, "It is done."), "accepted");
    assert_eq!(check(&f, "final").await, answered("It is done."));
    assert_eq!(check(&f, "after").await, ALL_ANSWERED);
    // The first result of an id stands, whatever happened since.
    assert_eq!(check(&f, "final").await, answered("It is done."));
    assert_eq!(check(&f, "open").await, NO_ANSWER);
    assert_eq!(check(&f, "progress").await, progress);

    // Google may put its prefix in front of the name. It's the same tool, and the
    // same call when the phone repeats it without the prefix.
    reply(&f, &first, "key-6", false, "By the way.");
    let prefixed = tool(
        &f.f.calls,
        "prefixed",
        "thinker:check_replies",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        prefixed,
        ToolCallAnswer::new(answered("By the way."), false)
    );
    assert_eq!(check(&f, "prefixed").await, answered("By the way."));

    // One request is answered and one is open.
    let second = pass_on(&f, 2).await;
    let both = "Requests answered: 1. Requests without an answer yet: 1.";
    assert_eq!(check(&f, "mixed").await, format!("Nothing new. {both}"));
    // A further message about an answered request is given out like any other,
    // in the order the messages came.
    reply(&f, &second, "key-1", true, "Started.");
    reply(&f, &first, "key-5", false, "One more thing.");
    assert_eq!(
        check(&f, "several").await,
        [&progressed("Started."), &answered("One more thing."), both].join("\n\n")
    );
    reply(&f, &second, "key-2", false, "Done too.");
    assert_eq!(check(&f, "last").await, answered("Done too."));
    assert_eq!(check(&f, "nothing-new").await, ALL_ANSWERED);
    assert!(replies(&f).iter().all(|reply| reply.text.is_none()));

    let mut tools = Vec::new();
    while let Ok(event) = events.try_recv() {
        assert_ne!(event.event_type, WatchType::Say);
        tools.extend(event.tool);
    }
    // Like `wait_for_user`, a check isn't announced: it's over at once.
    assert_eq!(tools, [WatchTool::HandOff, WatchTool::HandOff]);
    assert!(watch(&f).replay.is_empty());
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn live_1_says_the_answer_and_has_no_replies_to_check() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let runner = runner(&mut f, vec![], true);
    runner.script(
        "session.send",
        vec![RunnerReply::Answer(
            json!({"state":"pending","run_id":"run-one"}),
        )],
    );
    attach(&f).await;
    let mut events = watch(&f).events;
    say_line(&f, 1);
    assert_eq!(
        tool(&f.f.calls, "hand-off", "hand_off", json!({}), 0).await,
        ToolCallAnswer::new(
            "Passed on. The answer will be read out on this call when it comes.".into(),
            false
        )
    );
    let send_id = hand_off_send_id(CALL, PRINCIPAL, 1);
    assert_eq!(reply(&f, &send_id, "key-1", false, "Done."), "accepted");
    assert_eq!(
        tool(&f.f.calls, "check", "check_replies", json!({}), 0).await,
        ToolCallAnswer::new("could not do that".into(), true)
    );
    assert!(replies(&f).is_empty());
    // A Live 1 record keeps the shape older builds wrote.
    let record = serde_json::to_value(binding(&f.vendor.row())).unwrap();
    assert!(record.get("replies").is_none());
    assert_eq!(events.try_recv().unwrap().tool, Some(WatchTool::HandOff));
    let say = events.try_recv().unwrap();
    assert_eq!(say.event_type, WatchType::Say);
    assert_eq!(say.text, Some(answered("Done.")));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn long_answers_are_cut_and_what_does_not_fit_waits_for_the_next_check() {
    let f = fixture_on(LiveModel::Duplex1).await;
    let send_id = pass_on(&f, 1).await;
    // Two bytes per character, so a careless cut would split one.
    let long = "é".repeat(RESULT_LIMIT);
    reply(&f, &send_id, "long", false, &long);
    reply(&f, &send_id, "short-1", false, "Short one.");
    reply(&f, &send_id, "short-2", false, "Short two.");

    let first = check(&f, "first").await;
    assert!(first.len() <= RESULT_LIMIT);
    assert!(first.len() > RESULT_LIMIT - 1_000);
    assert!(first.starts_with(&answered("ééé")));
    assert!(first.ends_with(&format!("é\n\n{MORE}")));
    assert!(!first.contains("Short"));
    let rest = [answered("Short one."), answered("Short two.")].join("\n\n");
    assert_eq!(check(&f, "second").await, rest);
    assert_eq!(check(&f, "third").await, ALL_ANSWERED);
    assert_eq!(check(&f, "first").await, first);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_check_never_calls_an_unconfirmed_request_passed_on() {
    let f = fixture_on(LiveModel::Duplex1).await;
    let store = &f.f.calls.store;
    let row = f.vendor.row();
    let id = &row.usage.record_id;
    say_line(&f, 1);
    let (send_id, _) = store.claim_gemini_handoff(id, NOW).unwrap().unwrap();
    let attempt = GeminiHandOffAttempt {
        send_id: send_id.clone(),
        agent: AGENT.into(),
        head: row.forks[0].target.clone(),
        accepted: false,
        on_its_way: false,
        failure: None,
    };
    store
        .register_gemini_handoff_attempt(id, &send_id, attempt, NOW)
        .unwrap();
    assert_eq!(
        check(&f, "unconfirmed").await,
        format!("{NO_ANSWER} It isn't confirmed that the request was passed on.")
    );
    // A delivery that failed passed nothing on.
    store
        .observe_gemini_handoff_attempt(id, &send_id, &send_id, Some("host_refused"), NOW)
        .unwrap();
    assert_eq!(check(&f, "failed").await, NOTHING_PASSED);
    // An answer proves that the request arrived after all.
    store
        .hold_gemini_reply(id, &send_id, true, answered("Done."), NOW)
        .unwrap();
    assert_eq!(check(&f, "answered").await, answered("Done."));
    assert_eq!(check(&f, "later").await, ALL_ANSWERED);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_check_that_cannot_give_messages_out_keeps_them() {
    let f = fixture_on(LiveModel::Duplex1).await;
    let send_id = pass_on(&f, 1).await;
    let sql = |statement| {
        f.f.calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(statement)
            .unwrap()
    };
    let block = "CREATE TRIGGER reject_replies BEFORE UPDATE ON realtime_records
        BEGIN SELECT RAISE(ABORT, 'fixture write failed'); END;";
    sql(block);
    assert_eq!(reply(&f, &send_id, "key", false, "Done."), "no_call");
    sql("DROP TRIGGER reject_replies;");
    // A message that couldn't be saved can be sent again.
    assert_eq!(reply(&f, &send_id, "key", false, "Done."), "accepted");

    sql(block);
    assert_eq!(
        tool(&f.f.calls, "blocked", "check_replies", json!({}), 0).await,
        ToolCallAnswer::new(
            "The check failed. The answer will also be in the chat.".into(),
            true
        )
    );
    sql("DROP TRIGGER reject_replies;");
    // The phone gives the voice its own time-out by then, so this result is lost.
    assert_eq!(
        tool(&f.f.calls, "late", "check_replies", json!({}), 15_000).await,
        ToolCallAnswer::new(
            "The check took too long. Call check_replies again.".into(),
            true
        )
    );
    assert_eq!(
        tool(&f.f.calls, "bad", "check_replies", json!({"x":1}), 0).await,
        ToolCallAnswer::new("could not do that".into(), true)
    );
    assert_eq!(check(&f, "good").await, answered("Done."));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn after_the_end_nothing_is_held_or_given_out_and_the_texts_are_deleted() {
    let (f, runner) = prepared(TokenFixture::for_model(
        LiveModel::Duplex1,
        1,
        BudgetFake::new([allow()]),
    ))
    .await;
    let send_id = pass_on(&f, 1).await;
    reply(&f, &send_id, "key-1", false, "Told answer.");
    assert_eq!(check(&f, "told").await, answered("Told answer."));
    reply(&f, &send_id, "key-2", false, "Untold answer.");
    runner.script(
        "session.send",
        vec![RunnerReply::Answer(json!({"state":"active"}))],
    );
    // The check and the end take the same lock, so a check that starts while
    // the call ends either gives the message out before the end or none after.
    let end =
        f.f.calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()));
    let late = tool(&f.f.calls, "late", "check_replies", json!({}), 0);
    let (ended, late) = tokio::join!(end, late);
    ended.unwrap();
    let call_ended = ToolCallAnswer::new("Call ended.".into(), true);
    assert_eq!(late, call_ended);
    assert_eq!(reply(&f, &send_id, "key-3", false, "Too late."), "no_call");
    for id in ["told", "new"] {
        assert_eq!(
            tool(&f.f.calls, id, "check_replies", json!({}), 0).await,
            call_ended
        );
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while binding(&f.vendor.row()).voice_cleanup.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let blob = serde_json::to_string(&f.vendor.row()).unwrap();
    assert!(!blob.contains("Told answer.") && !blob.contains("Untold answer."));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn held_messages_survive_a_restart_which_ends_the_call() {
    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let path = directory.path().join("replies.sqlite");
    let budget = BudgetFake::new([allow()]);
    let live = LiveFixture::for_model(
        LiveModel::Duplex1,
        Some(13),
        budget.client(),
        Store::open(&path).unwrap(),
    );
    let (f, _) = prepared(TokenFixture::from_live(1, budget, live)).await;
    let send_id = pass_on(&f, 1).await;
    reply(&f, &send_id, "key-1", false, "First answer.");
    check(&f, "told").await;
    reply(&f, &send_id, "key-2", false, "Second answer.");

    let calls = restart(&f, Arc::new(Mutex::new(Store::open(&path).unwrap())));
    let held = calls
        .store
        .gemini_binding(PRINCIPAL, CALL)
        .unwrap()
        .unwrap();
    assert_eq!(
        binding(&held).replies,
        [
            GeminiReply {
                send_id: send_id.clone(),
                is_final: true,
                text: None,
            },
            GeminiReply {
                send_id,
                is_final: true,
                text: Some(answered("Second answer.")),
            },
        ]
    );
    calls.recover().await.unwrap();
    for id in ["told", "new"] {
        assert_eq!(
            tool(&calls, id, "check_replies", json!({}), 0).await,
            ToolCallAnswer::new("Call ended.".into(), true)
        );
    }
    calls.shutdown().await;
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn the_log_names_a_held_answer_without_quoting_it() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::the_log_names_a_held_answer_without_quoting_it",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let f = fixture_on(LiveModel::Duplex1).await;
    let send_id = pass_on(&f, 1).await;
    reply(&f, &send_id, "key", false, "Invented private answer.");
    assert_eq!(
        check(&f, "check").await,
        answered("Invented private answer.")
    );
    f.f.calls.shutdown().await;
    let logs = capture.0.lock().unwrap().clone();
    assert!(logs.iter().any(|entry| {
        entry
            .get("message")
            .is_some_and(|m| m == "voice reply received")
            && entry
                .get("outcome")
                .is_some_and(|outcome| outcome == "accepted")
    }));
    assert!(logs
        .iter()
        .flat_map(|entry| entry.values())
        .all(|value| !value.contains("private answer")));
}
