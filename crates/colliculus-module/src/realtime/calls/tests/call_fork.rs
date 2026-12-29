//! What a call does when its quick-question fork can't answer any more or knows
//! less than the agent: every scenario runs on both protocols.

use super::{
    gemini::{reports::attach, token::TokenFixture},
    openai_live::{
        delegation::{
            answer, delegation, heard, join, receipt, sent, turn_wake, Sent, NOT_PASSED, PASSED,
        },
        token::{allow, script_runner, LiveFixture, AGENT, PRINCIPAL},
    },
    *,
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{
        fake::{RecordingContextInputs, RunnerFake, RunnerReply},
        PeerError,
    },
    realtime::calls::call_fork::CallFork,
};
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_media::handoff::hand_off_send_id;
use tokio::time::Instant;

const CALL: &str = "invented-call";
const FIRST: &str = "fixture-fork-1";
const SECOND: &str = "fixture-fork-2";
const MOVED: &str = "moved-fork-1";
/// What the voice was told instead of an answer.
const FAILED: Result<String, &str> = Err("failed");

enum Vendor {
    GptLive(LiveFixture),
    Gemini(Box<TokenFixture>),
}

/// A call that has just started, with one runner for each of [`HEADS`].
struct Call {
    vendor: Vendor,
    calls: Arc<Calls>,
    inputs: Arc<RecordingContextInputs>,
    old: RunnerFake,
    moved: RunnerFake,
}

impl Call {
    async fn start(gemini: bool) -> Self {
        Self::start_on(gemini.then_some(LiveModel::Live1)).await
    }

    /// On this Google model, or else on GPT-Live.
    async fn start_on(google: Option<LiveModel>) -> Self {
        let (old, moved) = (RunnerFake::new(), RunnerFake::new());
        script_runner(&old);
        script_runner(&moved);
        moved.script("session.fork_prepare", vec![prepared(MOVED)]);
        for runner in [&old, &moved] {
            runner.script("session.send", vec![refused("not_allowed")]);
        }
        let budget = BudgetFake::new([allow()]);
        let (vendor, calls, inputs) = if let Some(model) = google {
            let mut f = TokenFixture::for_model(model, 1, budget);
            two_heads(&mut f.f.calls, [&old, &moved]);
            attach(&f).await;
            let (calls, inputs) = (f.f.calls.clone(), f.f.inputs.clone());
            (Vendor::Gemini(Box::new(f)), calls, inputs)
        } else {
            let mut f = LiveFixture::new(budget);
            two_heads(&mut f.calls, [&old, &moved]);
            let f = join(f).await;
            let (calls, inputs) = (f.calls.clone(), f.inputs.clone());
            (Vendor::GptLive(f), calls, inputs)
        };
        let call = Self {
            vendor,
            calls,
            inputs,
            old,
            moved,
        };
        call.agent_is_in(&[]);
        call
    }

    /// The head sessions the directory names from now on, one by one; then it
    /// stays with the last, or with the first of [`HEADS`].
    fn agent_is_in(&self, sessions: &[&str]) {
        let last = *sessions.last().unwrap_or(&HEADS[0]);
        let sessions = sessions.iter().copied();
        let replies = sessions.chain(std::iter::repeat_n(last, 40)).map(located);
        self.inputs.script("runner_head.locate", replies.collect());
    }

    fn turn_ended(&self) {
        self.calls.bus_wake(&turn_wake());
    }

    /// The person's words, then the voice's question about them.
    async fn ask(&self, n: u64) -> Result<String, &'static str> {
        let words = format!("question {n}");
        match &self.vendor {
            Vendor::GptLive(f) => {
                let id = format!("item_{n}");
                heard(f, &words, n * 10_000, n * 10_000 + 500);
                delegation(f, &id, n * 10_000 + 500);
                match self.said(f, &id).await {
                    // A question nobody could answer is passed on, which the
                    // runner refuses unless a test scripts it otherwise.
                    Sent::Commentary(_, text) if text == NOT_PASSED => FAILED,
                    Sent::Commentary(_, text) | Sent::Thinking(_, text) => Ok(text),
                    Sent::Close => Err("closed"),
                }
            }
            Vendor::Gemini(_) => {
                let answer = self.tool(n, "ask", json!({"question": words})).await;
                if answer.is_error {
                    FAILED
                } else {
                    Ok(answer.result)
                }
            }
        }
    }

    /// Asks the person's agent to do something; true once it is passed on. On
    /// GPT-Live the voice asks its fork first, so `runner` is where that is.
    async fn hand_off(&self, runner: &RunnerFake) -> bool {
        match &self.vendor {
            Vendor::GptLive(_) => {
                runner.script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
                self.ask(9).await.is_ok_and(|said| said == PASSED)
            }
            Vendor::Gemini(_) => self.gemini_hand_off(9).await,
        }
    }

    async fn gemini_hand_off(&self, n: u64) -> bool {
        let line = TranscriptLine::new(
            format!("line-{n}"),
            TranscriptSpeaker::Person,
            format!("question {n}"),
        );
        let report = CallReportRequest::new(CALL.into(), n, vec![], vec![line], vec![]);
        self.calls.gemini_call_report(PRINCIPAL, report).unwrap();
        !self.tool(n, "hand_off", json!({})).await.is_error
    }

    /// The agent's answer to the send with this id, from the session that got it.
    fn agent_answers(&self, session: &str, send_id: &Value, text: &str) -> &'static str {
        let reply = json!({
            "agent_id": AGENT, "session": session, "send_id": send_id,
            "mid": "invented-mid", "call_key": "invented-key", "text": text,
            "done": true, "has_media": false, "level": "chat"
        });
        self.calls
            .voice_reply(serde_json::from_value(reply).unwrap())
    }

    async fn tool(&self, n: u64, name: &str, arguments: Value) -> ToolCallAnswer {
        let id = format!("tool-{n}");
        let tool = WatchTool::new(name);
        let request = ToolCallRequest::new(CALL.into(), id, tool, arguments, 0);
        let answer = self.calls.gemini_tool_call(PRINCIPAL, request).await;
        answer.unwrap()
    }

    async fn said(&self, f: &LiveFixture, item: &str) -> Sent {
        loop {
            let about = |said: &Sent| match said {
                Sent::Thinking(id, _) | Sent::Commentary(id, _) => id.as_deref() == Some(item),
                Sent::Close => true,
            };
            if let Some(said) = sent(f).into_iter().find(about) {
                return said;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn record(&self) -> Record {
        match &self.vendor {
            Vendor::GptLive(f) => f.record().unwrap(),
            Vendor::Gemini(f) => f.vendor.row(),
        }
    }

    fn recorded(&self) -> Vec<String> {
        let forks = self.record().forks.into_iter();
        forks.map(|fork| fork.fork_id).collect()
    }

    async fn end(&self) {
        let end = CallEndedRequest::new(CALL.into());
        self.calls.ended(PRINCIPAL, end).await.unwrap();
    }

    fn sql(&self, sql: &str) {
        let store = self.calls.inputs.store.lock().unwrap();
        store.connection().execute_batch(sql).unwrap();
    }
}

fn prepared(fork_id: &str) -> RunnerReply {
    RunnerReply::Answer(json!({"fork_id": fork_id}))
}

fn refused(code: &str) -> RunnerReply {
    RunnerReply::Refused(json!({"code": code}))
}

/// A reply that comes only once `release` is notified.
fn held(reply: RunnerReply) -> (RunnerReply, Arc<Notify>, Arc<Notify>) {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let held = RunnerReply::Held {
        entered: entered.clone(),
        release: release.clone(),
        reply: Box::new(reply),
    };
    (held, entered, release)
}

fn asked(runner: &RunnerFake) -> Vec<String> {
    fork_ids(runner, "session.fork_ask")
}

fn ended(runner: &RunnerFake) -> Vec<String> {
    fork_ids(runner, "session.fork_end")
}

fn prepares(runner: &RunnerFake) -> usize {
    runner_calls(runner, "session.fork_prepare").len()
}

fn sends(runner: &RunnerFake) -> Vec<Value> {
    runner_calls(runner, "session.send")
}

#[tokio::test(start_paused = true)]
async fn a_question_after_the_runner_ended_the_fork_is_asked_once_more_in_a_new_one() {
    for gemini in [false, true] {
        for code in ["fork_ended", "unknown_fork", "fork_base_unavailable"] {
            let call = Call::start(gemini).await;
            call.old.script(
                "session.fork_ask",
                vec![
                    refused(code),
                    answer("It is green."),
                    answer("Still green."),
                ],
            );
            assert_eq!(call.ask(1).await, Ok("It is green.".into()), "{code}");
            assert_eq!(asked(&call.old), [FIRST, SECOND]);
            let questions = runner_calls(&call.old, "session.fork_ask");
            for member in ["ask_id", "question"] {
                assert_eq!(questions[0][member], questions[1][member]);
            }
            until(|| call.recorded() == [SECOND]).await;
            assert_eq!(ended(&call.old), [FIRST]);

            // The new fork stays for the next question.
            assert_eq!(call.ask(2).await, Ok("Still green.".into()));
            assert_eq!(asked(&call.old), [FIRST, SECOND, SECOND]);
            assert_eq!(prepares(&call.old), 2);
            call.calls.shutdown().await;
        }

        // A new fork that is gone too isn't replaced for the same question, and
        // other refusals replace nothing.
        for (codes, forks) in [
            (vec!["fork_ended"; 2], 2),
            (vec!["fork_account_blocked"], 1),
        ] {
            let call = Call::start(gemini).await;
            let refusals = codes.into_iter().map(refused).collect();
            call.old.script("session.fork_ask", refusals);
            assert_eq!(call.ask(1).await, FAILED);
            assert_eq!(asked(&call.old).len(), forks);
            assert_eq!(prepares(&call.old), forks);
            call.calls.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_held_question_reuses_its_ask_only_when_the_hold_fits_its_deadline() {
    for (detail, retries) in [
        (json!({"retry_after_s": 1}), true),
        (json!({"retry_after_secs": 0.5}), true),
        (json!({"retry_after_s": 3600}), false),
        (json!({"retry_after_secs": -1}), false),
        (json!({}), false),
    ] {
        let call = Call::start(false).await;
        let held = RunnerReply::Refused(json!({"code": "fork_account_held", "detail": detail}));
        call.old
            .script("session.fork_ask", vec![held, answer("It is green.")]);
        let result = call.ask(1).await;
        let requests = runner_calls(&call.old, "session.fork_ask");
        if retries {
            assert_eq!(result, Ok("It is green.".into()), "{detail}");
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0], requests[1]);
        } else {
            assert_eq!(result, FAILED, "{detail}");
            assert_eq!(requests.len(), 1);
        }
        assert_eq!(prepares(&call.old), 1);
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_question_after_a_finished_turn_asks_a_new_fork_and_ends_the_old_one() {
    for gemini in [false, true] {
        let call = Call::start(gemini).await;
        let answers = ["before", "after", "same"].map(answer);
        call.old.script("session.fork_ask", answers.into());
        assert_eq!(call.ask(1).await, Ok("before".into()));
        call.turn_ended();
        call.turn_ended();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(prepares(&call.old), 1, "prepared before a question came");

        assert_eq!(call.ask(2).await, Ok("after".into()));
        until(|| call.recorded() == [SECOND]).await;
        assert_eq!(ended(&call.old), [FIRST]);
        assert_eq!(call.ask(3).await, Ok("same".into()));
        assert_eq!(asked(&call.old), [FIRST, SECOND, SECOND]);
        assert_eq!(prepares(&call.old), 2);
        call.calls.shutdown().await;
    }
}

#[tokio::test]
async fn a_turn_that_ends_while_a_fork_is_prepared_makes_it_outdated() {
    let mut f = LiveFixture::new(BudgetFake::new([allow()]));
    let runner = RunnerFake::new();
    script_runner(&runner);
    two_heads(&mut f.calls, [&runner, &runner]);
    let (reply, entered, release) = held(prepared(FIRST));
    runner.script("session.fork_prepare", vec![reply, prepared(SECOND)]);
    let turn = async {
        entered.notified().await;
        f.calls.bus_wake(&turn_wake());
        release.notify_one();
    };
    let (first, ()) = tokio::join!(f.calls.prepare_fork(AGENT), turn);
    let fork = CallFork::new("invented-record", CALL, first.unwrap());
    // No record is kept in this test, so the new fork is prepared and ended.
    let question =
        |fork: &front::Fork| super::super::quick_question::quick_question(fork, "ask", "question");
    let deadline = Instant::now() + Duration::from_secs(5);
    runner.script("session.fork_ask", vec![answer("answered")]);
    assert!(Arc::new(fork)
        .ask(&f.calls, deadline, question)
        .await
        .is_some());
    assert_eq!(prepares(&runner), 2);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn when_no_new_fork_can_be_prepared_the_old_one_answers() {
    for gemini in [false, true] {
        for case in ["locate", "describe", "refused", "lost", "record"] {
            let call = Call::start(gemini).await;
            call.old.script("session.fork_ask", vec![answer("old")]);
            let prepare = |reply| call.old.script("session.fork_prepare", vec![reply]);
            match case {
                "locate" => {
                    let unavailable = vec![Err(PeerError::Unavailable)];
                    call.inputs.script("runner_head.locate", unavailable);
                }
                "describe" => call.old.script("role.describe", vec![]),
                "refused" => prepare(refused("fork_base_unavailable")),
                "lost" => prepare(RunnerReply::Unavailable),
                _ => call.sql(
                    "CREATE TRIGGER reject_fork BEFORE UPDATE ON realtime_records
                     WHEN instr(CAST(NEW.body AS TEXT), 'fixture-fork-2') > 0
                     BEGIN SELECT RAISE(ABORT, 'fixture write failed'); END;",
                ),
            }
            call.turn_ended();
            assert_eq!(call.ask(1).await, Ok("old".into()), "{case}");
            assert_eq!(asked(&call.old), [FIRST]);
            assert_eq!(call.recorded(), [FIRST]);
            // A fork that couldn't be recorded is ended, not used.
            let unrecorded: &[&str] = if case == "record" { &[SECOND] } else { &[] };
            assert_eq!(ended(&call.old), unrecorded, "{case}");
            call.calls.shutdown().await;
        }

        // A prepare that hangs holds the question for five seconds. The fork that
        // it still brings serves the next one.
        let call = Call::start(gemini).await;
        call.old
            .script("session.fork_ask", vec![answer("old"), answer("new")]);
        let (reply, _, release) = held(prepared(SECOND));
        call.old.script("session.fork_prepare", vec![reply]);
        call.turn_ended();
        let began = Instant::now();
        assert_eq!(call.ask(1).await, Ok("old".into()));
        let took = began.elapsed().as_secs();
        assert_eq!(took, 5);
        release.notify_one();
        until(|| call.recorded() == [SECOND]).await;
        assert_eq!(call.ask(2).await, Ok("new".into()));
        assert_eq!(asked(&call.old), [FIRST, SECOND]);
        assert_eq!(prepares(&call.old), 2);
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_is_fetched_with_the_same_question_id() {
    for gemini in [false, true] {
        let call = Call::start(gemini).await;
        call.old.script(
            "session.fork_ask",
            vec![
                RunnerReply::Unavailable,
                refused("fork_busy"),
                RunnerReply::Unavailable,
                answer("kept"),
            ],
        );
        assert_eq!(call.ask(1).await, Ok("kept".into()));
        let asked = runner_calls(&call.old, "session.fork_ask");
        assert_eq!(asked.len(), 4);
        assert!(asked.iter().all(|request| request == &asked[0]));

        // The third lost reply is the last.
        let lost = (0..4).map(|_| RunnerReply::Unavailable).collect();
        call.old.script("session.fork_ask", lost);
        assert_eq!(call.ask(2).await, FAILED);
        assert_eq!(runner_calls(&call.old, "session.fork_ask").len(), 7);

        // A reply that never comes is given up after two thirds of the time.
        let (hanging, _, _) = held(answer("never"));
        let replies = vec![hanging, answer("fetched")];
        call.old.script("session.fork_ask", replies);
        let began = Instant::now();
        assert_eq!(call.ask(3).await, Ok("fetched".into()));
        let limit = if gemini { 10 } else { 30 };
        assert_eq!(began.elapsed().as_secs(), limit + 1);
        assert_eq!(prepares(&call.old), 1);
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_question_and_later_hand_offs_follow_the_agent_to_another_session() {
    for gemini in [false, true] {
        let call = Call::start(gemini).await;
        call.moved.script("session.fork_ask", vec![answer("moved")]);
        call.moved.script("session.send", vec![receipt("pending")]);
        call.agent_is_in(&HEADS[1..]);
        assert_eq!(call.ask(1).await, Ok("moved".into()));
        assert_eq!(asked(&call.moved), [MOVED]);
        assert!(asked(&call.old).is_empty());
        until(|| call.recorded() == [MOVED]).await;
        assert_eq!(call.record().forks[0].target.session, HEADS[1]);
        // Each fork is ended where it was prepared.
        assert_eq!(ended(&call.old), [FIRST]);
        assert!(ended(&call.moved).is_empty());

        assert!(call.hand_off(&call.moved).await);
        assert!(sends(&call.old).is_empty());
        assert_eq!(sends(&call.moved).len(), 1);
        call.calls.shutdown().await;

        // A new session that can't be forked leaves both where they were.
        let call = Call::start(gemini).await;
        let refusal = vec![refused("fork_unsupported")];
        call.moved.script("session.fork_prepare", refusal);
        call.old.script("session.fork_ask", vec![answer("old")]);
        call.old.script("session.send", vec![receipt("pending")]);
        call.agent_is_in(&HEADS[1..]);
        assert_eq!(call.ask(1).await, Ok("old".into()));
        assert!(call.hand_off(&call.old).await);
        assert_eq!(sends(&call.old).len(), 1);
        assert!(sends(&call.moved).is_empty());
        call.calls.shutdown().await;
    }
}

/// A call whose agent moves between the voice's question and its hand-off.
async fn moving(gemini: bool, old_sends: Vec<RunnerReply>) -> Call {
    let call = Call::start(gemini).await;
    call.old.script("session.send", old_sends);
    call.moved.script("session.send", vec![receipt("pending")]);
    call.agent_is_in(if gemini { &HEADS[1..] } else { &HEADS });
    call
}

#[tokio::test(start_paused = true)]
async fn a_hand_off_the_old_session_refuses_is_sent_once_to_the_new_one() {
    for gemini in [false, true] {
        for reply in [
            refused("scope_owner_mismatch"),
            refused("session_held_elsewhere"),
            RunnerReply::Answer(json!({"state": "not_delivered", "reason": "session_moved"})),
        ] {
            let call = moving(gemini, vec![reply]).await;
            assert!(call.hand_off(&call.old).await);
            let (old, new) = (sends(&call.old), sends(&call.moved));
            assert_eq!((old.len(), new.len()), (1, 1));
            let id = hand_off_send_id(CALL, PRINCIPAL, 1);
            assert_eq!(old[0]["send_id"], id);
            assert_eq!(new[0]["send_id"], format!("{id}-r2"));
            assert_eq!(old[0]["prompt"], new[0]["prompt"]);
            // The agent answers from the session that got the words.
            let answered = call.agent_answers(HEADS[1], &new[0]["send_id"], "Done.");
            assert_eq!(answered, "accepted");
            call.calls.shutdown().await;
        }

        // The new session refuses too: the words aren't sent around.
        let call = moving(gemini, vec![refused("session_held_elsewhere")]).await;
        let refusal = vec![refused("session_held_elsewhere")];
        call.moved.script("session.send", refusal);
        assert!(!call.hand_off(&call.old).await);
        assert_eq!((sends(&call.old).len(), sends(&call.moved).len()), (1, 1));
        call.calls.shutdown().await;

        // A session that is just being moved is asked again until it has moved.
        let call = moving(
            gemini,
            vec![refused("session_moving"), refused("session_moving")],
        )
        .await;
        let sessions = [HEADS[0], HEADS[0], HEADS[1]];
        call.agent_is_in(&sessions[usize::from(gemini)..]);
        assert!(call.hand_off(&call.old).await);
        assert_eq!((sends(&call.old).len(), sends(&call.moved).len()), (2, 1));
        call.calls.shutdown().await;
    }
}

/// Duplex holds the answers in the call's record, which a renewal and a new fork
/// rewrite while the answers wait.
#[tokio::test(start_paused = true)]
async fn duplex_finds_the_answers_from_both_sessions_after_the_agent_moved() {
    let call = Call::start_on(Some(LiveModel::Duplex1)).await;
    let Vendor::Gemini(f) = &call.vendor else {
        unreachable!()
    };
    let id = |n| Value::from(hand_off_send_id(CALL, PRINCIPAL, n));
    let refusal = refused("session_held_elsewhere");
    call.old
        .script("session.send", vec![receipt("pending"), refusal]);
    call.moved.script("session.send", vec![receipt("pending")]);
    assert!(call.gemini_hand_off(1).await);
    let first = call.agent_answers(HEADS[0], &id(1), "Done here.");
    assert_eq!(first, "accepted");

    // The old session refuses the second request, so it follows the agent.
    call.agent_is_in(&HEADS[1..]);
    assert!(call.gemini_hand_off(2).await);
    let resent = &sends(&call.moved)[0]["send_id"];
    assert_eq!(*resent, format!("{}-r2", id(2).as_str().unwrap()));
    let waiting = "Requests answered: 1. Requests without an answer yet: 1.";
    assert_eq!(
        call.agent_answers(HEADS[0], resent, "Not from here."),
        "no_call"
    );

    // Its one question moves the fork, and a repeated token renews the admission.
    call.moved.script("session.fork_ask", vec![answer("moved")]);
    assert_eq!(call.ask(3).await, Ok("moved".into()));
    until(|| call.recorded() == [MOVED]).await;
    f.token(f.request()).await.unwrap();
    assert_eq!(call.record().renewal_sequence, 1);

    let check = async |n| call.tool(n, "check_replies", json!({})).await.result;
    let label = "[your full self answered the request you passed on; the person didn't say \
                 this and hasn't heard it: tell them now]";
    assert_eq!(check(4).await, format!("{label}\nDone here.\n\n{waiting}"));
    let second = call.agent_answers(HEADS[1], resent, "Done there.");
    assert_eq!(second, "accepted");
    f.token(f.request()).await.unwrap();
    assert_eq!(check(5).await, format!("{label}\nDone there."));
    let nothing = "Nothing new. Every request passed on has been answered.";
    assert_eq!(check(6).await, nothing);

    call.end().await;
    let late = call.tool(7, "check_replies", json!({})).await;
    assert_eq!(late, ToolCallAnswer::new("Call ended.".into(), true));
    assert_eq!(call.agent_answers(HEADS[1], resent, "Too late."), "no_call");
    call.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_hand_off_that_may_have_arrived_in_the_old_session_is_not_sent_twice() {
    for gemini in [false, true] {
        for (status, new_sends, known) in [
            (receipt("pending"), 0, true),
            (refused("unknown_send"), 1, true),
            // After a restore the runner may only know that it once took the id.
            (refused("outcome_unknown"), 0, false),
            (RunnerReply::Unavailable, 0, false),
        ] {
            let lost_then_refused = std::iter::once(RunnerReply::Unavailable)
                .chain((0..40).map(|_| refused("scope_owner_mismatch")))
                .collect();
            let call = moving(gemini, lost_then_refused).await;
            call.old.script("session.send_status", vec![status]);
            let passed = tokio::time::timeout(Duration::from_secs(60), call.hand_off(&call.old));
            assert_eq!(passed.await.unwrap_or(false), known);
            assert_eq!(sends(&call.moved).len(), new_sends);
            let old = sends(&call.old);
            assert!(old.len() >= 2 && old.iter().all(|send| send == &old[0]));
            call.calls.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_hand_off_that_the_runner_took_before_a_restore_is_not_sent_under_a_new_id() {
    for gemini in [false, true] {
        let call = moving(gemini, vec![refused("outcome_unknown")]).await;
        assert!(!call.hand_off(&call.old).await);
        assert_eq!(sends(&call.old).len(), 1);
        assert!(sends(&call.moved).is_empty());
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn two_questions_at_once_share_one_new_fork_one_after_the_other() {
    for gemini in [false, true] {
        let call = Call::start(gemini).await;
        call.turn_ended();
        let (first, entered, release) = held(answer("first"));
        call.old
            .script("session.fork_ask", vec![first, answer("second")]);
        let one_at_a_time = async {
            entered.notified().await;
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(asked(&call.old), [SECOND]);
            release.notify_one();
        };
        let (one, two, ()) = tokio::join!(call.ask(1), call.ask(2), one_at_a_time);
        assert_eq!(one, Ok("first".into()));
        assert_eq!(two, Ok("second".into()));
        assert_eq!(asked(&call.old), [SECOND, SECOND]);
        assert_eq!(prepares(&call.old), 2);
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_end_of_the_call_and_a_restart_end_every_fork() {
    for gemini in [false, true] {
        for restart in [false, true] {
            let call = Call::start(gemini).await;
            call.old.script("session.fork_ask", vec![answer("new")]);
            // The old fork can't be ended while the call runs.
            let unknown = || refused("unknown_fork");
            let ends = vec![RunnerReply::Unavailable, unknown(), unknown()];
            call.old.script("session.fork_end", ends);
            call.turn_ended();
            assert_eq!(call.ask(1).await, Ok("new".into()));
            until(|| ended(&call.old) == [FIRST]).await;
            assert_eq!(call.recorded(), [FIRST, SECOND]);
            if restart {
                call.calls.shutdown().await;
                call.calls.recover().await.unwrap();
            }
            call.end().await;
            until(|| call.recorded().is_empty()).await;
            assert_eq!(ended(&call.old), [FIRST, FIRST, SECOND]);
            call.calls.shutdown().await;
        }

        // The runner prepares a fork only after the call has ended.
        let call = Call::start(gemini).await;
        let (reply, entered, release) = held(prepared(SECOND));
        call.old.script("session.fork_prepare", vec![reply]);
        call.turn_ended();
        let ending = async {
            entered.notified().await;
            call.end().await;
            until(|| call.recorded().is_empty()).await;
            release.notify_one();
            until(|| ended(&call.old) == [FIRST, SECOND]).await;
        };
        tokio::join!(call.ask(1), ending).0.unwrap_err();
        assert!(asked(&call.old).is_empty());
        assert!(call.recorded().is_empty());
        call.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_replaced_fork_is_logged_with_its_reason_and_no_words() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::a_replaced_fork_is_logged_with_its_reason_and_no_words",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    for gemini in [false, true] {
        let call = Call::start(gemini).await;
        let secret = || answer("invented secret");
        let asks = vec![secret(), refused("fork_ended"), secret()];
        call.old.script("session.fork_ask", asks);
        call.moved.script("session.fork_ask", vec![secret()]);
        call.turn_ended();
        for n in 1..=2 {
            call.ask(n).await.unwrap();
        }
        call.agent_is_in(&HEADS[1..]);
        call.ask(3).await.unwrap();
        let logs = std::mem::take(&mut *capture.0.lock().unwrap());
        let replaced: Vec<_> = logs
            .iter()
            .filter(|entry| {
                entry
                    .get("message")
                    .is_some_and(|m| m == "voice fork replaced")
            })
            .map(|entry| {
                assert_eq!(entry["call_id"], CALL);
                ["old_fork_id", "fork_id", "reason"].map(|field| entry[field].as_str())
            })
            .collect();
        let third = "fixture-fork-3";
        assert_eq!(
            replaced,
            [
                [FIRST, SECOND, "turn_ended"],
                [SECOND, third, "fork_ended"],
                [third, MOVED, "head_moved"]
            ]
        );
        let values = logs.iter().flat_map(|entry| entry.values());
        assert!(values
            .into_iter()
            .all(|value| !value.contains("secret") && !value.contains("question 1")));
        call.calls.shutdown().await;
    }
}
