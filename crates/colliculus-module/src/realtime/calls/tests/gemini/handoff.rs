use super::{
    binding::binding,
    front::{agent, request, AGENT, CALL, PRINCIPAL},
    reports::attach,
    token::{allow, TokenFixture},
    tools::runner,
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::fake::{RunnerFake, RunnerReply},
    realtime::calls::*,
};
use colliculus_core::realtime::{GeminiHandOff, GeminiHandOffState as State};
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_media::handoff::hand_off_send_id;
use serde_json::{json, Value};

const PASSED: &str = "Passed on. The answer will be read out on this call when it comes.";
const FAILED: &str = "Delivery failed.";
const UNCONFIRMED: &str = "Delivery not confirmed.";
const EMPTY: &str = "Nothing new to pass on.";

async fn fixture(send: bool) -> (TokenFixture, RunnerFake) {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let runner = runner(&mut f, vec![], send);
    attach(&f).await;
    (f, runner)
}

fn report(f: &TokenFixture, seq: u64, lines: &[(TranscriptSpeaker, &str, &str)]) {
    let lines = lines
        .iter()
        .map(|(speaker, id, text)| {
            TranscriptLine::new((*id).into(), speaker.clone(), (*text).into())
        })
        .collect();
    let ack =
        f.f.calls
            .gemini_call_report(
                PRINCIPAL,
                CallReportRequest::new(CALL.into(), seq, vec![], lines, vec![]),
            )
            .unwrap();
    assert_eq!(ack.acked_seq, seq);
}

fn person_line(f: &TokenFixture) {
    report(
        f,
        1,
        &[(TranscriptSpeaker::Person, "line", "Please do the work.")],
    );
}

fn receipt(state: &str) -> RunnerReply {
    RunnerReply::Answer(json!({"state":state,"run_id":"run-one"}))
}

fn refused(code: &str) -> RunnerReply {
    RunnerReply::Refused(json!({"code":code}))
}

fn first_id() -> String {
    hand_off_send_id(CALL, PRINCIPAL, 1)
}

fn handoffs(f: &TokenFixture) -> Vec<GeminiHandOff> {
    binding(&f.vendor.row()).handoffs.clone()
}

fn sends(runner: &RunnerFake) -> Vec<Value> {
    runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.send")
        .map(|call| call.params)
        .collect()
}

async fn tool(calls: &Arc<Calls>, id: &str, elapsed: u64) -> ToolCallAnswer {
    calls
        .gemini_tool_call(
            PRINCIPAL,
            ToolCallRequest::new(
                CALL.into(),
                id.into(),
                WatchTool::HandOff,
                json!({}),
                elapsed,
            ),
        )
        .await
        .unwrap()
}

fn fact(answer: ToolCallAnswer, text: &str, is_error: bool) {
    assert_eq!(answer, ToolCallAnswer::new(text.into(), is_error));
}

async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_sends_acknowledged_person_lines_once_in_seq_and_position_order() {
    let (f, runner) = fixture(true).await;
    let calls = &f.f.calls;
    use TranscriptSpeaker::{Person, Voice};
    report(
        &f,
        4,
        &[
            (Person, "four", "Fourth report, first text."),
            (Voice, "voice", "Voice text."),
        ],
    );
    report(
        &f,
        1,
        &[
            (Person, "one-a", "First report, first position."),
            (Person, "voice", "Duplicate changed speaker."),
            (Voice, "four", "Duplicate changed text."),
            (Person, "one-b", "First report, last position."),
        ],
    );
    report(&f, 5, &[(Person, "last", "Last acknowledged line.")]);
    runner.script("session.send", vec![receipt("pending")]);
    fact(tool(calls, "first", 0).await, PASSED, false);
    fact(tool(calls, "first", 15_000).await, PASSED, false);
    fact(tool(calls, "next", 0).await, EMPTY, false);
    let sends = sends(&runner);
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["send_id"], first_id());
    assert_eq!(sends[0]["delivery"], json!(["steer", "idle_start"]));
    let prompt = sends[0]["prompt"].as_str().unwrap();
    let positions = [
        "First report, first position.",
        "First report, last position.",
        "Fourth report, first text.",
        "Last acknowledged line.",
    ]
    .map(|text| prompt.find(text).unwrap());
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(!prompt.contains("Duplicate"));
    assert!(!prompt.contains("Voice text."));
    let handoffs = handoffs(&f);
    assert_eq!(handoffs[0].line_ids, ["one-a", "one-b", "four", "last"]);
    assert_eq!(handoffs[0].state, State::Passed);
    let attempt = &handoffs[0].attempts[0];
    assert_eq!(attempt.send_id, first_id());
    assert_eq!(attempt.agent, AGENT);
    assert_eq!(attempt.head, f.vendor.row().forks[0].target);
    assert!(attempt.accepted);
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_attempt_write_is_a_fail_closed_gate() {
    let (f, runner) = fixture(true).await;
    let calls = &f.f.calls;
    person_line(&f);
    let sql = |statement| {
        calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(statement)
            .unwrap()
    };
    sql(
        r#"CREATE TRIGGER reject_handoff_attempt BEFORE UPDATE ON realtime_records
        WHEN instr(CAST(NEW.body AS TEXT), '"accepted":false') > 0
        BEGIN SELECT RAISE(ABORT, 'fixture attempt write failed'); END;"#,
    );
    runner.script("session.send", vec![receipt("pending")]);
    fact(tool(calls, "fault", 0).await, FAILED, true);
    assert!(sends(&runner).is_empty());
    let rows = calls.store.recover(calls.now()).unwrap();
    assert_eq!(rows.len(), 1);
    let recovered = &binding(&rows[0]).handoffs[0];
    assert_eq!(recovered.state, State::Failed);
    assert!(recovered.attempts.is_empty());
    sql("DROP TRIGGER reject_handoff_attempt;");
    fact(tool(calls, "retry", 0).await, PASSED, false);
    assert_eq!(sends(&runner).len(), 1);
    assert_eq!(handoffs(&f)[1].line_ids, ["line"]);
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_releases_the_claim_only_after_definitive_failure() {
    for (send, reply, expected, state, failure) in [
        (false, receipt("pending"), FAILED, State::Failed, None),
        (
            true,
            RunnerReply::Answer(json!({"state":"not_delivered","reason":"host_refused"})),
            FAILED,
            State::Failed,
            Some("host_refused"),
        ),
        (
            true,
            refused("unknown_send"),
            FAILED,
            State::Failed,
            Some("unknown_send"),
        ),
        (
            true,
            RunnerReply::Answer(json!({"state":"active","delivered":{"as":"unknown"}})),
            UNCONFIRMED,
            State::Unconfirmed,
            None,
        ),
    ] {
        let (f, runner) = fixture(send).await;
        person_line(&f);
        let start = tokio::time::Instant::now();
        runner.script("session.send", vec![reply]);
        fact(tool(&f.f.calls, "first", 0).await, expected, true);
        assert!(start.elapsed() < Duration::from_secs(1));
        let row = handoffs(&f);
        assert_eq!(row[0].state, state);
        assert_eq!(
            row[0]
                .attempts
                .first()
                .and_then(|attempt| attempt.failure.as_deref()),
            failure
        );
        if state == State::Unconfirmed {
            fact(tool(&f.f.calls, "second", 0).await, EMPTY, false);
            assert_eq!(sends(&runner).len(), 1);
        }
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_replays_acceptance_when_a_later_attempt_changes_the_transcript_mark() {
    for (run_failure, resend_accepted) in [(false, false), (true, false), (false, true)] {
        let (f, runner) = fixture(true).await;
        let calls = &f.f.calls;
        person_line(&f);
        let noticed = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let status = if run_failure {
            RunnerReply::Answer(
                json!({"state":"error","error":{"class":"handover_failed","message":"fixture failure","provider_code":"fixture"}}),
            )
        } else {
            RunnerReply::Answer(json!({"state":"not_delivered","reason":"withdrawn"}))
        };
        runner.script(
            if run_failure {
                "run.status"
            } else {
                "session.send_status"
            },
            vec![RunnerReply::Held {
                entered: noticed.clone(),
                release: release.clone(),
                reply: Box::new(status),
            }],
        );
        runner.script(
            "session.send",
            vec![
                receipt(if run_failure { "active" } else { "pending" }),
                if resend_accepted {
                    receipt("paused")
                } else {
                    refused("invalid_params")
                },
                receipt("pending"),
            ],
        );
        fact(tool(calls, "first", 0).await, PASSED, false);
        noticed.notified().await;
        fact(tool(calls, "claimed", 0).await, EMPTY, false);
        release.notify_one();
        let expected = if resend_accepted {
            State::Passed
        } else {
            State::Failed
        };
        until(|| {
            let row = handoffs(&f);
            row[0].attempts.len() == 2 && row[0].state == expected
        })
        .await;
        let row = handoffs(&f);
        assert_eq!(row[0].send_id, first_id());
        assert_eq!(
            row[0].attempts[0].failure.as_deref(),
            Some(if run_failure {
                "handover_failed"
            } else {
                "withdrawn"
            })
        );
        assert_eq!(row[0].attempts[1].send_id, format!("{}-r2", first_id()));
        assert_eq!(row[0].attempts[1].accepted, resend_accepted);
        assert_eq!(row[0].attempts[0].head, row[0].attempts[1].head);
        fact(tool(calls, "first", 0).await, PASSED, false);
        let follow = tool(calls, "later", 0).await;
        fact(follow, if resend_accepted { EMPTY } else { PASSED }, false);
        assert_eq!(sends(&runner).len(), if resend_accepted { 2 } else { 3 });
        calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_deadline_keeps_the_claim_while_delivery_retries_under_the_same_id() {
    let (f, runner) = fixture(true).await;
    let calls = &f.f.calls;
    person_line(&f);
    runner.script(
        "session.send",
        vec![
            refused("scope_owner_mismatch"),
            refused("scope_owner_mismatch"),
        ],
    );
    fact(tool(calls, "first", 14_000).await, UNCONFIRMED, true);
    assert_eq!(sends(&runner).len(), 1);
    fact(tool(calls, "concurrent", 0).await, EMPTY, false);
    let lease_reads = || {
        f.f.inputs
            .calls()
            .iter()
            .filter(|call| call.method == "head_reader.board" && call.params["call_id"] == CALL)
            .count()
    };
    let before_renewal = lease_reads();
    let after_attach = f.vendor.row().renewal_sequence;
    f.token(request()).await.unwrap();
    assert!(f.vendor.row().renewal_sequence > after_attach);
    assert_eq!(lease_reads(), before_renewal);
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| sends(&runner).len() == 2).await;
    assert_eq!(handoffs(&f)[0].state, State::Sending);

    // The fake runner accepts only after a front-pack read restores permission to send.
    calls
        .gemini_front_pack(PRINCIPAL, LiveModel::Live1, &agent(), &[], CALL)
        .await
        .unwrap();
    assert_eq!(lease_reads(), before_renewal + 1);
    runner.script("session.send", vec![receipt("finished")]);
    tokio::time::advance(Duration::from_secs(5)).await;
    until(|| handoffs(&f)[0].state == State::Passed).await;
    let sent = sends(&runner);
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0]["send_id"], first_id());
    assert!(sent.iter().all(|send| send == &sent[0]));
    assert_eq!(handoffs(&f)[0].attempts.len(), 1);
    fact(tool(calls, "first", 0).await, UNCONFIRMED, true);
    fact(tool(calls, "later", 0).await, EMPTY, false);
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_keeps_an_ambiguous_first_send_after_only_scope_refusals() {
    let (f, runner) = fixture(true).await;
    let calls = &f.f.calls;
    person_line(&f);
    runner.script(
        "session.send",
        std::iter::once(RunnerReply::Unavailable)
            .chain((0..30).map(|_| refused("scope_owner_mismatch")))
            .collect(),
    );
    fact(tool(calls, "first", 14_000).await, UNCONFIRMED, true);
    for _ in 0..24 {
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::task::yield_now().await;
    }
    until(|| handoffs(&f)[0].state == State::Unconfirmed).await;
    let sent = sends(&runner);
    assert!(sent.len() > 2);
    assert!(sent.iter().all(|send| send == &sent[0]));
    fact(tool(calls, "next", 0).await, EMPTY, false);
    fact(tool(calls, "first", 0).await, UNCONFIRMED, true);
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_handoff_commit_allows_the_outstanding_receipt_but_prevents_a_new_attempt() {
    let (f, runner) = fixture(true).await;
    let calls = &f.f.calls;
    person_line(&f);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    runner.script(
        "session.send",
        vec![
            RunnerReply::Refused(json!({"code":"invalid_params","detail":{"field":"yield"}})),
            RunnerReply::Held {
                entered: entered.clone(),
                release: release.clone(),
                reply: Box::new(receipt("active")),
            },
        ],
    );
    runner.script(
        "session.send_status",
        vec![RunnerReply::Answer(
            json!({"state":"not_delivered","reason":"withdrawn"}),
        )],
    );
    let task = tokio::spawn({
        let calls = calls.clone();
        async move { tool(&calls, "first", 0).await }
    });
    entered.notified().await;
    let committed_attempts = handoffs(&f)[0].attempts.clone();
    assert_eq!(
        committed_attempts[0].failure.as_deref(),
        Some("yield_refused")
    );
    assert_eq!(committed_attempts[1].send_id, format!("{}-r2", first_id()));
    calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    fact(tool(calls, "late", 0).await, "Call ended.", true);
    release.notify_one();
    fact(task.await.unwrap(), PASSED, false);
    assert!(f.vendor.row().terminal);
    until(|| sends(&runner).len() == 3).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    let row = handoffs(&f);
    assert_eq!(row[0].line_ids, ["line"]);
    assert_eq!(row[0].state, State::Passed);
    assert_eq!(row[0].attempts.len(), 2);
    assert_eq!(row[0].attempts[1].failure, None);
    assert!(!runner
        .calls()
        .iter()
        .any(|call| call.method == "session.send_status"));
    let sent = sends(&runner);
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0]["yield"], true);
    assert!(sent[1].get("yield").is_none());
    assert_eq!(sent[2]["delivery"], json!(["steer", "idle_start"]));
    assert!(sent[2]["prompt"]
        .as_str()
        .unwrap()
        .contains("> the person [passed]: Please do the work."));
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_says_when_nobody_can_tell_whether_a_request_it_passed_on_arrived() {
    const DOUBT: &str = "[your full self may not have got the request you passed on; the person \
                         didn't say this and hasn't heard it: tell them now]\n\
                         Delivery not confirmed.";
    for model in LiveModel::ALL {
        let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
        let runner = runner(&mut f, vec![], true);
        attach(&f).await;
        let calls = &f.f.calls;
        let mut events = calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap()
            .events;
        person_line(&f);
        // The runner takes the request, and later doesn't know what became of it.
        runner.script("session.send", vec![receipt("pending")]);
        let lost = json!({"state":"active","delivered":{"as":"unknown"}});
        runner.script("session.send_status", vec![RunnerReply::Answer(lost)]);
        assert!(!tool(calls, "first", 0).await.is_error);
        assert_eq!(events.recv().await.unwrap().tool, Some(WatchTool::HandOff));
        until(|| handoffs(&f)[0].state == State::Unconfirmed).await;
        if model == LiveModel::Duplex1 {
            let request = ToolCallRequest::new(
                CALL.into(),
                "check".into(),
                WatchTool::new("check_replies"),
                json!({}),
                0,
            );
            assert_eq!(
                calls
                    .gemini_tool_call(PRINCIPAL, request)
                    .await
                    .unwrap()
                    .result,
                "No answer yet. It isn't confirmed that the request was passed on."
            );
            assert!(events.try_recv().is_err());
        } else {
            assert_eq!(events.recv().await.unwrap().text.as_deref(), Some(DOUBT));
        }
        assert_eq!(sends(&runner).len(), 1, "it must not arrive twice");
        calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_tells_the_voice_when_the_call_notes_will_carry_a_failed_request() {
    use crate::peers::{fake::CallDeliveryFake, voice_call_delivery::Route};

    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let runner = runner(&mut f, vec![], true);
    let delivery = CallDeliveryFake::new(Route::Coordinate("example-coordination".into()));
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .front
        .as_mut()
        .unwrap()
        .call_delivery = Some(Arc::new(delivery));
    attach(&f).await;
    person_line(&f);
    runner.script(
        "session.send",
        vec![RunnerReply::Answer(json!({
            "state": "not_delivered", "reason": "routing_refused"
        }))],
    );
    fact(tool(&f.f.calls, "first", 0).await,
        "That request didn't reach Aster yet. It's in the notes of this call, which Aster gets as soon as it can work again.", true);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_takes_back_a_request_that_never_got_in() {
    const NO_ROOM: &str = "It didn't reach your full self, because your account has no room \
                           right now. The person can ask again later.";
    const NOT_REACHED: &str = "It didn't reach your full self. The person can ask again later.";
    const LABEL: &str = "[your full self didn't get the request you passed on; the person \
                         didn't say this and hasn't heard it: tell them now]";
    for model in LiveModel::ALL {
        for (status, run, no_room) in super::super::openai_live::delegation::never_got_in() {
            let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
            let runner = runner(&mut f, vec![], true);
            attach(&f).await;
            let calls = &f.f.calls;
            let mut events = calls
                .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
                .unwrap()
                .events;
            person_line(&f);
            runner.script(
                "session.send",
                vec![receipt("pending"), RunnerReply::Answer(status.clone())],
            );
            let failure = match status["reason"].as_str() {
                Some("spend_limit_reached") => "spend_limit_reached",
                _ if no_room => "routing_refused",
                _ => "run_failed",
            };
            runner.script("session.send_status", vec![RunnerReply::Answer(status)]);
            let runs = run.iter().chain(&run).cloned();
            runner.script("run.status", runs.map(RunnerReply::Answer).collect());
            assert!(!tool(calls, "first", 0).await.is_error);
            until(|| handoffs(&f)[0].state == State::Failed).await;
            assert_eq!(
                handoffs(&f)[0].attempts[0].failure.as_deref(),
                Some(failure)
            );
            let told = if no_room { NO_ROOM } else { NOT_REACHED };
            let correction = format!("{LABEL}\n{told}");
            if model == LiveModel::Duplex1 {
                let check = |id: &'static str| {
                    let request = ToolCallRequest::new(
                        CALL.into(),
                        id.into(),
                        WatchTool::new("check_replies"),
                        json!({}),
                        0,
                    );
                    calls.gemini_tool_call(PRINCIPAL, request)
                };
                assert_eq!(check("check").await.unwrap().result, correction);
                let nothing = "Nothing was passed on during this call.";
                assert_eq!(check("again").await.unwrap().result, nothing);
            } else {
                assert_eq!(events.recv().await.unwrap().tool, Some(WatchTool::HandOff));
                let say = events.recv().await.unwrap();
                assert_eq!(say.text, Some(correction));
            }
            assert_eq!(sends(&runner).len(), 1, "not repeated at once");

            // Known before anything was said, it's the request's own result.
            fact(tool(calls, "next", 0).await, told, true);
            assert_eq!(sends(&runner).len(), 2);
            calls.shutdown().await;
        }
    }
}
