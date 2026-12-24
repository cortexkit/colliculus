//! The exact question a call sends to its agent's head session, by what that
//! session's runner declares.

use super::super::{
    call_fork::Turns,
    front::{Fork, Head, Tail},
    quick_question::quick_question,
};
use crate::peers::fake::{RunnerFake, RunnerReply};
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    fork_answer::FramingPlacement,
    PROVIDES, REQUIRED_OPS,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

async fn asked(effort: bool, tools: bool) -> Value {
    let mut groups = vec![capabilities::FORK_ANSWER];
    if effort {
        groups.push(capabilities::FORK_EFFORT);
    }
    if tools {
        groups.push(capabilities::FORK_TOOLS);
    }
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
    let mut description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "invented-runner")
            .with_capabilities(groups.into_iter().map(str::to_owned).collect())
            .with_session_capabilities_from("admission")
            .with_fork_idle_s(120);
    if tools {
        description = description
            .with_fork_tools([("anthropic-messages".to_owned(), FramingPlacement::System)].into());
    }
    let runner = RunnerFake::new();
    runner.script(
        "role.describe",
        vec![RunnerReply::Answer(json!(description))],
    );
    let runner = runner.client(Duration::from_secs(2));
    let target = colliculus_core::context::HeadSession {
        runner_module: "invented-runner".into(),
        harness: "invented-harness".into(),
        session: "invented-session".into(),
        residence_epoch: 1,
    };
    let fork = Fork {
        id: "fork-1".into(),
        turns: Arc::new(Turns::new(target.clone())),
        head: Head {
            target,
            description: runner.describe().await.unwrap(),
            runner,
            agent: "invented-agent".into(),
        },
        tail: Tail::default(),
    };
    json!(quick_question(&fork, "ask-1", "question"))
}

#[tokio::test]
async fn tools_runner_gets_bare_question_with_separate_framing_and_tool_list() {
    for effort in [true, false] {
        let mut expected = json!({
            "fork_id": "fork-1",
            "ask_id": "ask-1",
            "question": "question",
            "framing": "You are answering your own voice on a live call. If what you already know answers it, answer at once. Otherwise look it up with the read-only tools available, keeping it quick. Answer in one to three plain spoken sentences.",
            "allowed_tools": [
                "ctx_search", "ctx_expand", "read", "grep", "glob", "aft_search",
                "aft_outline", "aft_zoom", "aft_callgraph", "ast_grep_search"
            ],
        });
        if effort {
            expected["effort"] = json!("low");
        }
        assert_eq!(asked(effort, true).await, expected);
    }
}

#[tokio::test]
async fn runner_without_tools_gets_the_framed_question_and_no_new_members() {
    for effort in [true, false] {
        let mut expected = json!({
            "fork_id": "fork-1",
            "ask_id": "ask-1",
            "question": "You are answering your own voice on a live call. Answer in one to three plain spoken sentences, from what you know; don't run tools.\nquestion",
        });
        if effort {
            expected["effort"] = json!("low");
        }
        assert_eq!(asked(effort, false).await, expected);
    }
}
