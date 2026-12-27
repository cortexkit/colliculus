use super::*;
use crate::peers::fake::{RunnerFake, RunnerReply};
use cortexkit_role_llm_runner::{
    describe::{Major, RoleDescribe},
    send::Delivery,
    PROVIDES, REQUIRED_OPS,
};
use cortexkit_role_llm_runner_conformance::{envelope, wire};

fn description(groups: &[&str]) -> Value {
    let mut ops: Vec<String> = REQUIRED_OPS.iter().map(|s| (*s).into()).collect();
    for (group, methods) in capabilities::GROUPS {
        if groups.contains(group) {
            ops.extend(methods.iter().map(|s| (*s).into()));
        }
    }
    let mut describe =
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "invented-runner")
            .with_capabilities(groups.iter().map(|s| (*s).into()).collect())
            .with_session_capabilities_from("admission");
    if groups.contains(&capabilities::FORK_ANSWER) {
        describe = describe.with_fork_idle_s(120);
    }
    serde_json::to_value(describe).unwrap()
}

fn ask() -> ForkAskRequest {
    ForkAskRequest::new("fork-one", "call/1", "invented question")
}
fn answer() -> Value {
    json!({"answer":"invented answer", "finish":"end_turn", "usage":{"steps":1, "unreported_steps":0}})
}
fn run_description() -> RunnerDescription {
    RunnerDescription {
        groups: vec!["run_ops".into(), "run_status".into()],
        fork_idle_s: None,
        delivery_order_modes: Vec::new(),
    }
}

#[tokio::test]
async fn send_and_status_preserve_unknown_not_delivered_reasons() {
    let fake = RunnerFake::new();
    let reply = json!({"state":"not_delivered", "reason":"invented-future-reason"});
    fake.script("session.send", vec![RunnerReply::Answer(reply.clone())]);
    fake.script(
        "session.send_status",
        vec![RunnerReply::Answer(reply.clone())],
    );
    let client = fake.client(Duration::from_secs(2));
    let sent = client
        .send(SendRequest::new("invented words", "invented-send"))
        .await
        .unwrap();
    let status = client.send_status("invented-send").await.unwrap();
    for decoded in [sent, status] {
        assert_eq!(decoded.reason.as_deref(), Some("invented-future-reason"));
        assert_eq!(serde_json::to_value(decoded).unwrap(), reply);
    }
}

#[tokio::test]
async fn host_refused_run_errors_preserve_all_pinned_causes_and_provider_codes() {
    let vectors: Value =
        serde_json::from_str(wire::vectors::file("run-result.json").unwrap()).unwrap();
    let samples: Vec<_> = vectors["answers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["answer"]["error"]["class"] == "host_refused")
        .collect();
    assert_eq!(samples.len(), 4);
    for (cause, code, detail) in [
        ("attachment_unreadable", "provider_error", None),
        ("host_configuration_invalid", "provider_error", None),
        ("host_version_unsupported", "provider_error", None),
        (
            "host_policy_refused",
            "host_policy_refused",
            Some("attachments_disabled"),
        ),
    ] {
        let answer = samples
            .iter()
            .find(|case| case["answer"]["error"]["cause"] == cause)
            .unwrap()["answer"]
            .clone();
        let fake = RunnerFake::new();
        fake.script("run.status", vec![RunnerReply::Answer(answer.clone())]);
        let client = fake.client(Duration::from_secs(2));
        let status = client
            .run_status(&run_description(), answer["run_id"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(status.state, "error");
        let error = status.error.unwrap();
        assert_eq!(error.class, "host_refused");
        assert_eq!(error.cause.as_deref(), Some(cause));
        assert_eq!(error.provider_code, code);
        assert_eq!(error.provider_detail_code.as_deref(), detail);
    }
    assert!(!wire::errors::is_retryable(
        wire::errors::provider_codes::HOST_POLICY_REFUSED
    ));
}

#[test]
fn live_route_is_management_bound_to_the_located_head_and_keeps_launch_options() {
    let head = HeadSession {
        runner_module: "invented-runner".into(),
        harness: "invented-harness".into(),
        session: "head-session".into(),
        residence_epoch: 3,
    };
    let options = CallOptions {
        role_versions: Some(std::collections::BTreeMap::from([(
            "other".into(),
            "v2".into(),
        )])),
        ..CallOptions::default()
    };
    let (target, identity, options) = route(&head, options, Duration::from_secs(2));
    assert_eq!(
        target,
        RouteTarget::ManagementSurface {
            module_id: "invented-runner".into()
        }
    );
    assert_eq!(
        identity,
        BindIdentity::new("invented-harness", "head-session")
    );
    assert_eq!(options.timeout, Duration::from_secs(45));
    assert_eq!(options.role_versions.unwrap()["llm-runner"], "v1");
    assert!(options.consumer_identity.is_none());
    assert_eq!(
        envelope("session.fork_prepare", json!({})),
        json!({"method":"session.fork_prepare", "params":{}})
    );
}

#[tokio::test]
async fn exact_management_methods_and_parameters_use_contract_replies() {
    let fake = RunnerFake::new();
    fake.script(
        "role.describe",
        vec![RunnerReply::Answer(description(&[
            "fork_answer",
            "steer",
            "run_ops",
            "run_status",
            "send_status",
        ]))],
    );
    fake.script(
        "session.fork_prepare",
        vec![RunnerReply::Answer(json!({"fork_id":"fork-one"}))],
    );
    fake.script("session.fork_ask", vec![RunnerReply::Answer(answer())]);
    fake.script(
        "session.fork_end",
        vec![RunnerReply::Answer(
            json!({"fork_id":"fork-one", "ended":true}),
        )],
    );
    fake.script(
        "session.send",
        vec![RunnerReply::Answer(
            json!({"state":"pending", "submission_id":"submission"}),
        )],
    );
    fake.script("session.send_status", vec![RunnerReply::Answer(json!({"state":"finished", "run_id":"run-one", "delivered":{"as":"turn", "ref":"run-one"}}))]);
    fake.script("run.status", vec![RunnerReply::Answer(json!({"state":"error", "error":{"class":"handover_failed", "message":"invented failure", "provider_code":"provider_error"}}))]);
    let client = fake.client(Duration::from_secs(2));
    let described = client.describe().await.unwrap();
    assert!(described.declares("fork_answer"));
    assert!(described.declares("steer"));
    assert_eq!(described.fork_idle_s, Some(120));
    assert_eq!(client.fork_prepare().await.unwrap().fork_id, "fork-one");
    assert_eq!(
        client.fork_ask(ask()).await.unwrap().answer,
        "invented answer"
    );
    assert!(client.fork_end("fork-one").await.unwrap().ended);
    assert_eq!(
        client
            .send(
                SendRequest::new("person's invented words", "vf-fixture-end-r2")
                    .with_delivery(Delivery::Steer)
            )
            .await
            .unwrap()
            .state,
        "pending"
    );
    assert_eq!(
        client
            .send_status("vf-fixture-end-r2")
            .await
            .unwrap()
            .run_id
            .as_deref(),
        Some("run-one")
    );
    let status = client.run_status(&described, "run-one").await.unwrap();
    assert_eq!(status.state, "error");
    assert_eq!(status.error.unwrap().class, "handover_failed");
    let calls = fake.calls();
    assert_eq!(
        calls
            .iter()
            .map(|c| (c.method.as_str(), c.params.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("role.describe", json!({})),
            ("session.fork_prepare", json!({})),
            (
                "session.fork_ask",
                json!({"fork_id":"fork-one", "ask_id":"call/1", "question":"invented question"})
            ),
            ("session.fork_end", json!({"fork_id":"fork-one"})),
            (
                "session.send",
                json!({"prompt":"person's invented words", "send_id":"vf-fixture-end-r2", "delivery":"steer"})
            ),
            (
                "session.send_status",
                json!({"send_id":"vf-fixture-end-r2"})
            ),
            ("run.status", json!({"run_id":"run-one"})),
        ]
    );
}

#[tokio::test]
async fn fork_tools_vectors_decode_through_the_describe_and_ask_readers() {
    use cortexkit_role_llm_runner::fork_answer::ForkFinish;
    let file: Value =
        serde_json::from_str(wire::vectors::file("fork-tools.json").unwrap()).unwrap();
    let mut placed = description(&["fork_answer", "fork_tools"]);
    placed["fork_tools"] = file["describe_placements"]["fork_tools"].clone();
    // The group without its placement map is not a valid description.
    let unplaced = description(&["fork_answer", "fork_tools"]);
    let fake = RunnerFake::new();
    fake.script(
        "role.describe",
        vec![RunnerReply::Answer(placed), RunnerReply::Answer(unplaced)],
    );
    fake.script(
        "session.fork_ask",
        vec![RunnerReply::Answer(file["cap"]["reply"].clone())],
    );
    let client = fake.client(Duration::from_secs(2));
    let described = client.describe().await.unwrap();
    assert!(described.declares(capabilities::FORK_TOOLS));
    assert!(matches!(
        client.describe().await,
        Err(RunnerError::Peer(PeerError::InvalidReply))
    ));
    let request: ForkAskRequest = serde_json::from_value(file["ask"].clone()).unwrap();
    let reply = client.fork_ask(request).await.unwrap();
    assert_eq!(reply.finish, ForkFinish::StepLimit);
    assert_eq!(reply.answer, "Here is what I found.");
    assert_eq!(serde_json::to_value(&reply).unwrap(), file["cap"]["reply"]);
    let calls = fake.calls();
    assert_eq!(calls[2].method, "session.fork_ask");
    assert_eq!(calls[2].params, file["ask"]);
}

/// Thalamus's recorded `fork_tools` exchanges from its three hosts, pinned so
/// a change in either side's wire shape fails here rather than on a live call.
#[tokio::test]
async fn thalamus_fork_tools_samples_decode_through_the_describe_and_ask_readers() {
    use cortexkit_role_llm_runner::fork_answer::ForkFinish;
    let samples = [
        (
            "opencode2",
            include_str!("../../../test-vectors/thalamus-fork-tools-v1/opencode2.json"),
        ),
        (
            "pi",
            include_str!("../../../test-vectors/thalamus-fork-tools-v1/pi.json"),
        ),
        (
            "claude-code",
            include_str!("../../../test-vectors/thalamus-fork-tools-v1/claude-code.json"),
        ),
    ];
    for (host, text) in samples {
        let file: Value = serde_json::from_str(text).unwrap();
        let fake = RunnerFake::new();
        fake.script(
            "role.describe",
            vec![RunnerReply::Answer(file["role.describe"].clone())],
        );
        fake.script(
            "session.fork_ask",
            vec![RunnerReply::Answer(
                file["session.fork_ask"]["reply"].clone(),
            )],
        );
        let client = fake.client(Duration::from_secs(2));
        let described = client.describe().await.unwrap();
        assert!(described.declares(capabilities::FORK_TOOLS), "{host}");
        assert!(described.declares(capabilities::FORK_EFFORT), "{host}");
        let request: ForkAskRequest =
            serde_json::from_value(file["session.fork_ask"]["request"].clone()).unwrap();
        assert!(request.check().is_ok(), "{host}");
        let declared: Vec<String> =
            serde_json::from_value(file["role.describe"]["capabilities"].clone()).unwrap();
        assert!(request.check_tools(&declared).is_ok(), "{host}");
        let reply = client.fork_ask(request).await.unwrap();
        assert_eq!(reply.finish, ForkFinish::StepLimit, "{host}");
        assert!(!reply.answer.is_empty(), "{host}");
        assert_eq!(
            serde_json::to_value(&reply).unwrap(),
            file["session.fork_ask"]["reply"],
            "{host}"
        );
        assert_eq!(
            fake.calls()[1].params,
            file["session.fork_ask"]["request"],
            "{host}"
        );
    }
}

#[tokio::test]
async fn describe_validates_fork_metadata_and_preserves_unknown_groups() {
    let fake = RunnerFake::new();
    let mut missing = description(&["fork_answer"]);
    missing.as_object_mut().unwrap().remove("fork_idle_s");
    let mut invalid = description(&["fork_answer"]);
    invalid["fork_idle_s"] = json!(0);
    let mut undeclared = description(&[]);
    undeclared["fork_idle_s"] = json!(120);
    let mut incomplete = description(&["fork_answer"]);
    incomplete["majors"][0]["ops"] = json!([]);
    fake.script(
        "role.describe",
        vec![
            RunnerReply::Answer(missing),
            RunnerReply::Answer(invalid),
            RunnerReply::Answer(undeclared),
            RunnerReply::Answer(incomplete),
            RunnerReply::Answer(description(&["future_group"])),
        ],
    );
    let client = fake.client(Duration::from_secs(2));
    for _ in 0..4 {
        assert!(matches!(
            client.describe().await,
            Err(RunnerError::Peer(PeerError::InvalidReply))
        ));
    }
    let described = client.describe().await.unwrap();
    assert!(described.declares("future_group"));
    assert!(!described.declares("fork_answer"));
    assert_eq!(described.fork_idle_s, None);
}

#[tokio::test(start_paused = true)]
async fn every_non_ask_operation_has_the_vendor_timeout_but_asks_do_not() {
    let fake = RunnerFake::new();
    for method in [
        "role.describe",
        "session.fork_prepare",
        "session.fork_end",
        "session.send",
        "session.send_status",
        "run.status",
    ] {
        fake.script(
            method,
            vec![RunnerReply::Delayed(
                Duration::from_secs(10),
                Box::new(RunnerReply::Unavailable),
            )],
        );
    }
    fake.script(
        "session.fork_ask",
        vec![RunnerReply::Delayed(
            Duration::from_secs(10),
            Box::new(RunnerReply::Answer(answer())),
        )],
    );
    let client = fake.client(Duration::from_secs(2));
    assert!(matches!(client.describe().await, Err(RunnerError::Timeout)));
    assert!(matches!(
        client.fork_prepare().await,
        Err(RunnerError::Timeout)
    ));
    assert!(matches!(
        client.fork_end("fork").await,
        Err(RunnerError::Timeout)
    ));
    assert!(matches!(
        client.send(SendRequest::new("words", "id")).await,
        Err(RunnerError::Timeout)
    ));
    assert!(matches!(
        client.send_status("id").await,
        Err(RunnerError::Timeout)
    ));
    assert!(matches!(
        client.run_status(&run_description(), "run").await,
        Err(RunnerError::Timeout)
    ));
    assert_eq!(
        client.fork_ask(ask()).await.unwrap().answer,
        "invented answer"
    );
}

#[tokio::test]
async fn refusals_keep_their_bodies_without_debug_exposure_and_invalid_envelopes_fail() {
    let fake = RunnerFake::new();
    let refusal = json!({"code":"unknown_send", "message":"private spoken words", "detail":{"private":"private spoken words"}});
    fake.script(
        "session.send_status",
        vec![
            RunnerReply::Refused(refusal.clone()),
            RunnerReply::Raw(br#"{"state":"pending"}"#.to_vec()),
            RunnerReply::Raw(br#"{"result":{"state":"pending"},"extra":true}"#.to_vec()),
            RunnerReply::Unavailable,
        ],
    );
    let client = fake.client(Duration::from_secs(2));
    let error = client.send_status("send").await.unwrap_err();
    assert!(!format!("{error:?}").contains("private spoken words"));
    assert!(matches!(error, RunnerError::Peer(PeerError::Refused(body)) if body == refusal));
    for _ in 0..2 {
        assert!(matches!(
            client.send_status("send").await,
            Err(RunnerError::Peer(PeerError::InvalidReply))
        ));
    }
    assert!(matches!(
        client.send_status("send").await,
        Err(RunnerError::Peer(PeerError::Unavailable))
    ));
    fake.script("session.fork_ask", vec![RunnerReply::Answer(answer())]);
    client
        .fork_ask(ForkAskRequest::new("fork", "id", "private spoken words"))
        .await
        .unwrap();
    assert!(!format!("{client:?} {fake:?} {:?}", fake.calls()).contains("private spoken words"));
}

#[tokio::test]
async fn run_status_requires_both_discovery_groups_without_sending_when_undeclared() {
    let fake = RunnerFake::new();
    let client = fake.client(Duration::from_secs(2));
    for groups in [vec![], vec!["run_ops".into()], vec!["run_status".into()]] {
        let describe = RunnerDescription {
            groups,
            fork_idle_s: None,
            delivery_order_modes: Vec::new(),
        };
        assert!(matches!(
            client.run_status(&describe, "run").await,
            Err(RunnerError::Undeclared)
        ));
    }
    assert!(fake.calls().is_empty());
}

#[tokio::test]
async fn held_fake_exposes_entry_and_release_without_blocking_an_independent_operation() {
    let fake = RunnerFake::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    fake.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(RunnerReply::Answer(answer())),
        }],
    );
    fake.script(
        "session.fork_end",
        vec![RunnerReply::Answer(json!({"fork_id":"fork", "ended":true}))],
    );
    let client = fake.client(Duration::from_secs(2));
    let ask_client = client.clone();
    let task = tokio::spawn(async move { ask_client.fork_ask(ask()).await });
    entered.notified().await;
    assert!(client.fork_end("fork").await.unwrap().ended);
    release.notify_one();
    assert_eq!(task.await.unwrap().unwrap().answer, "invented answer");
}

#[test]
fn large_prompts_and_end_retry_ids_have_no_role_wire_limit() {
    let prompt = "a".repeat(80_000);
    for id in ["vf-fixture-end", "vf-fixture-end-r2", "vf-fixture-1-r2"] {
        let request = SendRequest::new(&prompt, id).with_delivery(Delivery::Queue);
        let encoded = serde_json::to_vec(&request).unwrap();
        let decoded: wire::send::SendRequest = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.prompt.as_deref(), Some(prompt.as_str()));
        assert_eq!(decoded.send_id, id);
        assert!(decoded.check_prompt().is_ok());
    }
    let first = cortexkit_role_media::hand_off_send_id("invented-call", "invented-principal", 1);
    let next = cortexkit_role_media::hand_off_send_id("invented-call", "invented-principal", 2);
    assert_eq!(
        first.rsplit_once('-').unwrap().0,
        next.rsplit_once('-').unwrap().0
    );
}

/// Recorded by Model Runner: a message waits while the credential vault restarts,
/// and isn't delivered when the vault stays away.
#[tokio::test]
async fn a_message_that_waits_for_the_credential_vault_reads() {
    macro_rules! recorded {
        ($name:literal) => {{
            let text = include_str!(concat!(
                "../../../test-vectors/broca-vault-wait-v1/",
                $name,
                ".json"
            ));
            let mut body: Value = serde_json::from_str(text).unwrap();
            RunnerReply::Answer(body["result"].take())
        }};
    }
    let fake = RunnerFake::new();
    fake.script(
        "session.send",
        vec![
            recorded!("waiting.session_send"),
            recorded!("ended.session_send"),
        ],
    );
    fake.script(
        "session.send_status",
        vec![
            recorded!("waiting.session_send_status"),
            recorded!("ended.session_send_status"),
        ],
    );
    fake.script("run.status", vec![recorded!("ended.run_status")]);
    let client = fake.client(Duration::from_secs(2));
    let send = || SendRequest::new("invented words", "invented-send");

    // Waiting counts as accepted: the message is in the session's queue.
    assert_eq!(client.send(send()).await.unwrap().state, "pending");
    let waiting = client.send_status("invented-send").await.unwrap();
    assert_eq!(waiting.state, "pending");

    let ended = client.send(send()).await.unwrap();
    assert_eq!(ended.state, "not_delivered");
    let ended = client.send_status("invented-send").await.unwrap();
    assert_eq!(ended.state, "not_delivered");
    assert_eq!(
        ended.reason.as_deref(),
        Some("credential_vault_unavailable")
    );
    let run = client
        .run_status(&run_description(), ended.run_id.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(run.error.unwrap().class, "credential_vault_unavailable");
}

#[tokio::test]
async fn only_a_message_that_is_in_the_session_counts_as_arrived() {
    let run = |class: &str| {
        Some(
            json!({"state": "error", "error": {"class": class, "message": "invented",
            "provider_code": "account_pool_exhausted"}}),
        )
    };
    let not = |reason: &str| Arrival::NotArrived(reason.into());
    let failed = json!({"state": "finished", "reason": "error", "run_id": "run-one"});
    let start_refused =
        json!({"state": "not_delivered", "reason": "start_refused", "run_id": "run-one"});
    for (reply, run, expected) in [
        (json!({"state": "active"}), None, Arrival::Arrived),
        (json!({"state": "paused"}), None, Arrival::Arrived),
        (json!({"state": "finished"}), None, Arrival::Arrived),
        (
            json!({"state": "finished", "reason": "error", "delivered": {"as": "turn", "ref": "run-one"}}),
            None,
            Arrival::Arrived,
        ),
        (
            json!({"state": "finished", "delivered": {"as": "step", "ref": "row"}}),
            None,
            Arrival::Arrived,
        ),
        (json!({"state": "pending"}), None, Arrival::OnItsWay),
        (
            json!({"state": "active", "delivered": {"as": "pending"}}),
            None,
            Arrival::OnItsWay,
        ),
        (
            json!({"state": "not_delivered", "reason": "routing_refused"}),
            None,
            not("routing_refused"),
        ),
        (
            json!({"state": "not_delivered", "reason": "host_refused"}),
            None,
            not("host_refused"),
        ),
        (
            json!({"state": "active", "delivered": {"as": "unknown"}}),
            None,
            Arrival::Unknown,
        ),
        (
            json!({"state": "active", "delivered": {"as": "invented"}}),
            None,
            Arrival::Unknown,
        ),
        (json!({"state": "invented"}), None, Arrival::Unknown),
        // The run's class decides, not its code.
        (failed.clone(), run("transient"), not("routing_refused")),
        (failed.clone(), run("permanent"), not("run_failed")),
        (failed.clone(), run("auth_required"), not("run_failed")),
        (failed.clone(), None, not("run_failed")),
        (
            start_refused.clone(),
            run("transient"),
            not("routing_refused"),
        ),
        (start_refused.clone(), run("permanent"), not("run_failed")),
        (
            start_refused.clone(),
            run("auth_required"),
            not("run_failed"),
        ),
        (start_refused.clone(), run("invented"), not("run_failed")),
        (start_refused, None, not("run_failed")),
        (
            json!({"state": "not_delivered", "reason": "start_refused"}),
            None,
            not("run_failed"),
        ),
        (
            json!({"state": "not_delivered", "reason": "credential_vault_unavailable", "run_id": "run-one"}),
            None,
            not("credential_vault_unavailable"),
        ),
        (
            json!({"state": "not_delivered", "reason": "spend_limit_reached", "run_id": "run-one"}),
            None,
            not("spend_limit_reached"),
        ),
        (
            json!({"state": "not_delivered", "reason": "session_moved"}),
            None,
            not("session_moved"),
        ),
        (
            json!({"state": "finished", "reason": "error"}),
            None,
            not("run_failed"),
        ),
    ] {
        for described in [true, false] {
            let fake = RunnerFake::new();
            fake.script(
                "role.describe",
                vec![RunnerReply::Answer(description(&["run_ops", "run_status"]))],
            );
            fake.script(
                "run.status",
                run.iter().cloned().map(RunnerReply::Answer).collect(),
            );
            let description = described.then(run_description);
            let arrival = fake
                .client(Duration::from_secs(2))
                .arrival(
                    &serde_json::from_value(reply.clone()).unwrap(),
                    description.as_ref(),
                )
                .await;
            assert_eq!(arrival, expected, "{reply} {run:?}");
            // Only a run that ended in an error is worth asking about.
            let asks = usize::from(!described) + 1;
            let asked = expected == not("run_failed") || run.is_some();
            let expected_calls = if asked && reply.get("run_id").is_some() {
                asks
            } else {
                0
            };
            assert_eq!(fake.calls().len(), expected_calls, "{reply}");
        }
    }
}

/// Recorded by Model Runner: no account could take a waiting message, so it never
/// started. Versions up to 0.4.288 say it in the old form, later ones in the new.
#[tokio::test]
async fn a_message_that_no_account_could_take_did_not_arrive() {
    let recorded = |name: String| -> Value {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/test-vectors/");
        let text = std::fs::read_to_string(format!("{path}{name}.json")).unwrap();
        serde_json::from_str::<Value>(&text).unwrap()["result"].take()
    };
    let refused_start =
        ["empty", "held", "busy", "cooldown"].map(|cause| ("broca-refused-start-v1", cause));
    // With the codes that runners give when routing is silent or everything is busy.
    let refused_account =
        ["silent", "timeout", "busy"].map(|cause| ("broca-account-refusals-v1-pretag", cause));
    for (set, cause) in refused_start.into_iter().chain(refused_account) {
        for form in ["old", "new"] {
            let fake = RunnerFake::new();
            fake.script(
                "session.send_status",
                vec![RunnerReply::Answer(recorded(format!(
                    "{set}/{form}/{cause}.session.send_status"
                )))],
            );
            fake.script(
                "run.status",
                vec![RunnerReply::Answer(recorded(format!(
                    "{set}/{form}/{cause}.run.status"
                )))],
            );
            let client = fake.client(Duration::from_secs(2));
            let ended = client.send_status("invented-send").await.unwrap();
            assert_eq!(
                client.arrival(&ended, Some(&run_description())).await,
                Arrival::NotArrived("routing_refused".into()),
                "{set}/{form}/{cause}"
            );
        }
    }
}
