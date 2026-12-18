use super::*;
use colliculus_module::peers::fake::RunnerReply;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    PROVIDES, REQUIRED_OPS,
};

pub fn configure(fixtures: &Fixtures, reason: Option<&str>) {
    let head = if reason == Some("no_head") {
        Err(colliculus_module::peers::PeerError::Refused(
            json!({"code":"no_head"}),
        ))
    } else {
        Ok(
            json!({"result":{"runner_module":"invented-runner","harness":"invented-harness","session":"invented-head","residence_epoch":1}}),
        )
    };
    fixtures
        .inputs
        .recording
        .script("runner_head.locate", vec![head; 256]);
    let forks = reason != Some("fork_unsupported");
    let mut ops: Vec<_> = REQUIRED_OPS.iter().map(|op| (*op).to_owned()).collect();
    if forks {
        ops.extend(
            capabilities::GROUPS
                .iter()
                .find(|(group, _)| *group == "fork_answer")
                .unwrap()
                .1
                .iter()
                .map(|op| (*op).to_owned()),
        );
    }
    let mut description =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "invented-runner")
            .with_session_capabilities_from("admission");
    if forks {
        description = description
            .with_capabilities(vec!["fork_answer".into()])
            .with_fork_idle_s(120);
    }
    fixtures.runner.script(
        "role.describe",
        (0..256)
            .map(|_| RunnerReply::Answer(serde_json::to_value(&description).unwrap()))
            .collect(),
    );
    fixtures.runner.script(
        "session.fork_prepare",
        (1..=256)
            .map(|n| {
                if reason == Some("fork_refused") {
                    RunnerReply::Refused(json!({"code":"scope_owner_mismatch"}))
                } else {
                    RunnerReply::Answer(json!({"fork_id":format!("invented-fork-{n}")}))
                }
            })
            .collect(),
    );
    let slow = fixtures
        .catalog
        .read()
        .unwrap()
        .facts
        .engines
        .iter()
        .any(super::gemini::is_live);
    fixtures.runner.script("session.fork_ask", (0..256).map(|_| {
        let answer = RunnerReply::Answer(json!({"answer":"Invented answer", "finish":"end_turn", "usage":{"steps":0,"unreported_steps":0}}));
        // Keep the runner working past the relay's deadline for the phone request.
        if slow { RunnerReply::Delayed(std::time::Duration::from_secs(30), Box::new(answer)) } else { answer }
    }).collect());
    fixtures.runner.script(
        "session.fork_end",
        (0..256).map(|_| RunnerReply::Answer(json!({}))).collect(),
    );
}
