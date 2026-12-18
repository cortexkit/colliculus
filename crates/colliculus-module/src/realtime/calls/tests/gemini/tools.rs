use super::{
    front::{CALL, PRINCIPAL},
    reports::attach,
    token::{allow, TokenFixture},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::fake::{RunnerFake, RunnerReply},
    realtime::calls::*,
};
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    fork_answer::FramingPlacement,
    PROVIDES, REQUIRED_OPS,
};
use serde_json::{json, Value};

fn runner(f: &mut TokenFixture, asks: Vec<RunnerReply>) -> RunnerFake {
    let runner = RunnerFake::new();
    let transport = runner.clone();
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .front
        .as_mut()
        .unwrap()
        .runner = Arc::new(move |_| transport.client(Duration::from_secs(30)));
    let groups = ["fork_answer", "fork_effort", "fork_tools"];
    let ops = REQUIRED_OPS
        .iter()
        .copied()
        .chain(
            capabilities::GROUPS
                .iter()
                .filter(|(name, _)| groups.contains(name))
                .flat_map(|(_, ops)| ops.iter().copied()),
        )
        .map(str::to_owned)
        .collect();
    let description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "fixture-runner")
            .with_capabilities(groups.map(str::to_owned).into())
            .with_session_capabilities_from("admission")
            .with_fork_tools([("anthropic-messages".into(), FramingPlacement::System)].into())
            .with_fork_idle_s(120);
    runner.script(
        "role.describe",
        vec![RunnerReply::Answer(json!(description))],
    );
    runner.script(
        "session.fork_prepare",
        vec![RunnerReply::Answer(json!({"fork_id":"fixture-fork-tools"}))],
    );
    runner.script("session.fork_ask", asks);
    runner
}

fn tool(id: &str, name: &str, arguments: Value, elapsed: u64) -> ToolCallRequest {
    ToolCallRequest::new(
        CALL.into(),
        id.into(),
        WatchTool::new(name),
        arguments,
        elapsed,
    )
}

fn ask(id: &str, elapsed: u64) -> ToolCallRequest {
    tool(id, "ask", json!({"question":"What changed?"}), elapsed)
}

fn answer(text: &str) -> RunnerReply {
    RunnerReply::Answer(
        json!({"answer":text,"finish":"end_turn","usage":{"steps":0,"unreported_steps":0}}),
    )
}

#[tokio::test(start_paused = true)]
async fn gemini_ask_replay_waits_for_the_first_deadline_even_if_the_caller_disconnects() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let entered = Arc::new(Notify::new());
    let runner = runner(
        &mut f,
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: Arc::new(Notify::new()),
            reply: Box::new(answer("Too late")),
        }],
    );
    attach(&f).await;
    let mut watch =
        f.f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();
    let spawn = |elapsed| {
        let calls = f.f.calls.clone();
        tokio::spawn(async move {
            calls
                .gemini_tool_call(PRINCIPAL, ask("repeat", elapsed))
                .await
                .unwrap()
        })
    };
    let first = spawn(14_000);
    entered.notified().await;
    let event = watch.events.try_recv().unwrap();
    assert_eq!(event.event_type, WatchType::ToolCall);
    assert_eq!(event.tool, Some(WatchTool::Ask));
    let observed = runner
        .calls()
        .into_iter()
        .find(|call| call.method == "session.fork_ask")
        .unwrap();
    assert_eq!(observed.params["fork_id"], "fixture-fork-tools");
    assert_eq!(observed.params["question"], "What changed?");
    assert_eq!(observed.params["effort"], "low");
    assert!(observed.params["allowed_tools"]
        .as_array()
        .unwrap()
        .contains(&json!("read")));

    tokio::time::advance(Duration::from_millis(500)).await;
    let repeat = spawn(0);
    let conflict = tool("repeat", "hand_off", json!(null), 15_000);
    let refusal =
        f.f.calls
            .gemini_tool_call(PRINCIPAL, conflict)
            .await
            .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail.members["field"], "tool_call_id");
    tokio::task::yield_now().await;
    assert!(!first.is_finished());
    assert!(!repeat.is_finished());
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    tokio::time::advance(Duration::from_millis(500)).await;
    let timeout = ToolCallAnswer::new(ASK_TIMEOUT_RESULT.into(), true);
    assert_eq!(repeat.await.unwrap(), timeout);
    assert_eq!(
        f.f.calls
            .gemini_tool_call(PRINCIPAL, ask("repeat", 0))
            .await
            .unwrap(),
        timeout
    );
    assert_eq!(
        runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_ask")
            .count(),
        1
    );
    assert!(watch.events.try_recv().is_err());
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_tool_facts_distinguish_bad_arguments_failure_and_timeout() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let runner = runner(
        &mut f,
        vec![
            answer("The check passed."),
            RunnerReply::Refused(json!({"code":"fork_busy"})),
            answer(""),
        ],
    );
    attach(&f).await;
    let mut watch =
        f.f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();
    let run = |request| f.f.calls.gemini_tool_call(PRINCIPAL, request);
    assert_eq!(
        run(ask("answer", 0)).await.unwrap(),
        ToolCallAnswer::new("The check passed.".into(), false)
    );
    for id in ["refused", "empty"] {
        assert_eq!(
            run(ask(id, 0)).await.unwrap(),
            ToolCallAnswer::new(
                "Lookup failed. Offer to look into it properly instead.".into(),
                true
            )
        );
    }
    assert_eq!(
        run(ask("expired-ask", 15_000)).await.unwrap(),
        ToolCallAnswer::new(ASK_TIMEOUT_RESULT.into(), true)
    );
    assert_eq!(
        run(tool("expired-hand-off", "hand_off", json!({}), 15_001))
            .await
            .unwrap(),
        ToolCallAnswer::new(HAND_OFF_TIMEOUT_RESULT.into(), true)
    );
    assert_eq!(
        run(tool("no-lines", "hand_off", json!({}), 0))
            .await
            .unwrap(),
        ToolCallAnswer::new(HAND_OFF_EMPTY_RESULT.into(), false)
    );
    assert_eq!(
        run(tool("wait", "wait_for_user", json!({}), 99_999))
            .await
            .unwrap(),
        ToolCallAnswer::new(String::new(), false)
    );
    for (id, name, args) in [
        ("bad-ask", "ask", json!({"question":17})),
        ("bad-hand-off", "hand_off", json!({"text":"bad"})),
        ("unknown", "invented", json!({})),
    ] {
        assert_eq!(
            run(tool(id, name, args, 99_999)).await.unwrap(),
            ToolCallAnswer::new("could not do that".into(), true)
        );
    }
    for name in [
        WatchTool::Ask,
        WatchTool::Ask,
        WatchTool::Ask,
        WatchTool::Ask,
        WatchTool::HandOff,
        WatchTool::HandOff,
    ] {
        assert_eq!(watch.events.try_recv().unwrap().tool, Some(name));
    }
    assert!(watch.events.try_recv().is_err());
    assert_eq!(
        runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_ask")
            .count(),
        3
    );

    f.f.calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert!(run(ask("answer", 0)).await.unwrap().is_error);
    assert!(
        run(tool("", "invented", json!(null), 0))
            .await
            .unwrap()
            .is_error
    );
    assert_eq!(
        watch.events.recv().await.unwrap().event_type,
        WatchType::Ended
    );
    assert!(watch.events.try_recv().is_err());
    assert_eq!(
        runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_ask")
            .count(),
        3
    );
    f.f.calls.shutdown().await;
}
