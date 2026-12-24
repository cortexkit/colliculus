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
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    fork_answer::FramingPlacement,
    PROVIDES, REQUIRED_OPS,
};
use serde_json::{json, Value};

pub(super) fn runner(f: &mut TokenFixture, asks: Vec<RunnerReply>, send: bool) -> RunnerFake {
    let runner = RunnerFake::new();
    let transport = runner.clone();
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .front
        .as_mut()
        .unwrap()
        .runner = Arc::new(move |_| transport.client(Duration::from_secs(30)));
    let mut groups = vec!["fork_answer", "fork_effort", "fork_tools"];
    if send {
        groups.extend([
            capabilities::STEER,
            capabilities::QUEUE,
            capabilities::DELIVERY_ORDER,
            capabilities::RUN_OPS,
            capabilities::RUN_STATUS,
            capabilities::SEND_STATUS,
            capabilities::NOTICE_YIELD,
            capabilities::CALL_YIELD,
            capabilities::PLANS,
            capabilities::NOTICES,
            capabilities::MESSAGE_MARKS,
            capabilities::READ_DISPLAY_FACTS,
            capabilities::HISTORY_DISPLAY,
            capabilities::LIVE_EVENTS,
        ]);
    }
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
    let mut description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "fixture-runner")
            .with_capabilities(groups.into_iter().map(str::to_owned).collect())
            .with_session_capabilities_from("admission")
            .with_fork_tools([("anthropic-messages".into(), FramingPlacement::System)].into())
            .with_fork_idle_s(120);
    if send {
        description =
            description.with_delivery_order_modes(vec!["steer".into(), "idle_start".into()]);
    }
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
    for model in LiveModel::ALL {
        gemini_ask_replay_waits_for_the_first_deadline_even_if_the_caller_disconnects_on(model)
            .await;
    }
}

async fn gemini_ask_replay_waits_for_the_first_deadline_even_if_the_caller_disconnects_on(
    model: LiveModel,
) {
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let entered = Arc::new(Notify::new());
    let runner = runner(
        &mut f,
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: Arc::new(Notify::new()),
            reply: Box::new(answer("Too late")),
        }],
        false,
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
    for model in LiveModel::ALL {
        gemini_tool_facts_distinguish_bad_arguments_failure_and_timeout_on(model).await;
    }
}

async fn gemini_tool_facts_distinguish_bad_arguments_failure_and_timeout_on(model: LiveModel) {
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let runner = runner(
        &mut f,
        vec![
            answer("The check passed."),
            RunnerReply::Refused(json!({"code":"fork_ended"})),
            answer(""),
        ],
        false,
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
    // Google's prefix names the same tool, also when the repeat comes without it.
    for name in ["thinker:hand_off", "hand_off"] {
        assert_eq!(
            run(tool("prefixed", name, json!({}), 0)).await.unwrap(),
            ToolCallAnswer::new(HAND_OFF_EMPTY_RESULT.into(), false)
        );
    }
    // It takes no arguments, and any the voice adds change nothing.
    assert_eq!(
        run(tool(
            "extra",
            "hand_off",
            json!({"question":"What changed?"}),
            0
        ))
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

#[tokio::test(start_paused = true)]
async fn gemini_ask_repolls_busy_with_the_same_request_until_its_deadline() {
    let busy = || RunnerReply::Refused(json!({"code":"fork_busy"}));
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let runner = runner(
        &mut f,
        vec![busy(), answer("Now available."), busy(), busy(), busy()],
        false,
    );
    attach(&f).await;
    let began = tokio::time::Instant::now();
    let run = |request| f.f.calls.gemini_tool_call(PRINCIPAL, request);
    assert_eq!(
        run(ask("busy-then-answer", 0)).await.unwrap(),
        ToolCallAnswer::new("Now available.".into(), false)
    );
    assert_eq!(began.elapsed(), Duration::from_secs(1));
    let began = tokio::time::Instant::now();
    assert_eq!(
        run(ask("busy-until-deadline", 12_500)).await.unwrap(),
        ToolCallAnswer::new(
            "Lookup timed out. Offer to look into it properly instead.".into(),
            true
        )
    );
    assert_eq!(began.elapsed(), Duration::from_millis(2500));
    let calls: Vec<_> = runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.fork_ask")
        .collect();
    assert_eq!(calls.len(), 5);
    assert!(calls[..2].iter().all(|call| call == &calls[0]));
    assert!(calls[2..].iter().all(|call| call == &calls[2]));
    f.f.calls.shutdown().await;
}
