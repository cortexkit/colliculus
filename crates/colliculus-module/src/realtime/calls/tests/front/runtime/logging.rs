use super::*;
use tracing_subscriber::prelude::*;

async fn wait_for(label: &str, mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("scripted call did not reach {label}"));
}

#[tokio::test]
async fn lifecycle_logs_capture_codes_ids_and_never_conversation_text() {
    const CHILD: &str = "COLLICULUS_LIFECYCLE_LOG_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // A fresh process prevents parallel tests from registering shared call
        // sites without the capture subscriber before the scripted call runs.
        let test = format!(
            "{}::lifecycle_logs_capture_codes_ids_and_never_conversation_text",
            module_path!().split_once("::").unwrap().1
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--test-threads=1", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "isolated capture test failed: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let capture = crate::logging::tests::Capture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let fixture = FrontFixture::new();
    handoffs::describe_runner_with_effort(&fixture.runner, true, true);
    fixture.runner.script(
        "session.fork_ask",
        vec![
            RunnerReply::Refused(
                json!({"code":"fork_account_held","message":"private runner marker"}),
            ),
            RunnerReply::Answer(json!({
                "answer":"private answer marker", "finish":"end_turn",
                "usage":{"steps":0,"unreported_steps":0,"by_model":[]},
                "effort_applied":"low"
            })),
        ],
    );
    fixture.runner.script(
        "session.send",
        (0..2)
            .map(|_| RunnerReply::Answer(json!({"state":"not_delivered","reason":"host_refused"})))
            .collect(),
    );
    fixture.runner.script(
        "session.fork_end",
        vec![RunnerReply::Answer(
            json!({"fork_id":"fork-1","ended":true}),
        )],
    );
    fixture.leases.script(
        "head_reader.end",
        vec![Ok(json!({"result":{"outcome":"not_current_call"}}))],
    );
    let updates = fixture.attach_runtime().await;
    updates
        .send(function(
            "ask-refused",
            "ask",
            r#"{"question":"private question marker"}"#,
        ))
        .unwrap();
    wait_for("refused ask output", || fixture.outputs().len() == 1).await;
    updates
        .send(function(
            "ask-answered",
            "ask",
            r#"{"question":"private question marker"}"#,
        ))
        .unwrap();
    wait_for("answered ask output", || fixture.outputs().len() == 2).await;
    updates
        .send(CallUpdate::ItemOpened("item-one".into()))
        .unwrap();
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "item-one".into(),
            text: "private transcript marker".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::ItemClosed("item-one".into()))
        .unwrap();
    updates
        .send(function("handoff-one", "hand_off", r#"{"urgent":true}"#))
        .unwrap();
    wait_for("handoff output", || fixture.outputs().len() == 3).await;
    fixture
        .directory
        .board
        .lock()
        .unwrap()
        .push_back(Ok(colliculus_core::context::Board {
            board_seq: 1,
            lanes: vec![colliculus_core::context::BoardLane {
                title: "private lane marker".into(),
                status: "active".into(),
                items: vec![],
                done: 0,
            }],
        }));
    fixture
        .handler
        .bus_wake(&crate::peers::bus::Event {
            module: "prefrontal-core".into(),
            event: "board_changed".into(),
            version: 1,
            body: serde_json::to_vec(&json!({"agent_id":fixture.request().agent_id,"seq":1}))
                .unwrap(),
            headers: Default::default(),
        })
        .await
        .unwrap();
    wait_for("context write", || !fixture.appends().is_empty()).await;
    fixture.end_runtime().await;
    let lease_done = tokio::time::timeout(Duration::from_secs(5), async {
        while !capture.0.lock().unwrap().iter().any(|fields| {
            fields
                .get("message")
                .is_some_and(|message| message == "voice lease end")
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        lease_done.is_ok(),
        "missing lease end: {:?}; runner: {:?}",
        capture.0.lock().unwrap(),
        fixture.runner.calls()
    );
    fixture.f.calls.shutdown().await;

    let events = capture.0.lock().unwrap();
    let event = |message: &str| {
        events
            .iter()
            .find(|fields| fields.get("message").is_some_and(|text| text == message))
            .unwrap_or_else(|| panic!("missing log: {message}; captured {events:?}"))
    };
    let request = fixture.request();
    for message in [
        "realtime key issued",
        "realtime call attached",
        "voice fork prepared",
        "voice quick question asked",
        "voice quick question answered",
        "voice quick question ended without answer",
        "voice handoff sent",
        "voice handoff terminal",
        "voice bus wake matched",
        "voice context refresh started",
        "voice context refresh applied",
        "voice usage recorded",
        "voice transcript sent",
        "voice lease end",
        "voice fork ended",
    ] {
        let fields = event(message);
        assert_eq!(fields.get("call_id"), Some(&request.call_id), "{message}");
        assert_eq!(fields.get("agent_id"), Some(&request.agent_id), "{message}");
        assert_eq!(
            fields.get("level").map(String::as_str),
            Some(if message == "voice quick question ended without answer" {
                "WARN"
            } else {
                "INFO"
            }),
            "{message}"
        );
    }
    let refused = event("voice quick question ended without answer");
    assert_eq!(
        refused.get("ask_id"),
        Some(&format!("{}/1", request.call_id))
    );
    assert_eq!(
        refused.get("reason").map(String::as_str),
        Some("fork_account_held")
    );
    assert!(refused["elapsed_ms"].parse::<u64>().is_ok());
    let issued = event("realtime key issued");
    assert_eq!(issued["purpose"], "VoiceFront");
    assert_eq!(issued["decision_id"], request.decision_id);
    assert!(issued["expires_in_ms"].parse::<u64>().is_ok());
    assert_eq!(event("realtime call attached")["model"], request.model);
    assert_eq!(event("voice quick question asked")["fork_id"], "fork-1");
    assert_eq!(
        event("voice quick question answered")["ask_id"],
        format!("{}/2", request.call_id)
    );
    assert_eq!(
        event("voice quick question answered")["effort_applied"],
        "low"
    );
    let send_id = cortexkit_role_media::handoff::hand_off_send_id(&request.call_id, "reader", 1);
    assert_eq!(event("voice handoff sent")["send_id"], send_id);
    assert_eq!(event("voice handoff sent")["urgent"], "true");
    assert_eq!(event("voice handoff terminal")["send_id"], send_id);
    assert_eq!(event("voice handoff terminal")["outcome"], "Failed");
    assert_eq!(event("voice handoff terminal")["reason"], "host_refused");
    assert_eq!(event("voice bus wake matched")["wake_kind"], "board");
    assert_eq!(event("voice context refresh started")["trigger"], "wake");
    assert!(event("voice context refresh applied")["elapsed_ms"]
        .parse::<u64>()
        .is_ok());
    assert_eq!(event("voice usage recorded")["outcome"], "recorded");
    assert_eq!(event("voice vendor hangup")["call_id"], request.call_id);
    assert_eq!(event("voice vendor hangup")["outcome"], "completed");
    assert_eq!(event("voice transcript sent")["outcome"], "Failed");
    assert_eq!(
        event("voice transcript sent")["send_id"],
        format!("{}-end", send_id.rsplit_once('-').unwrap().0)
    );
    assert_eq!(event("voice lease end")["outcome"], "not_current_call");
    for fields in events.iter() {
        assert!(!format!("{fields:?}").contains("private"));
        if fields
            .get("message")
            .is_some_and(|message| message.starts_with("voice "))
        {
            for key in fields.keys() {
                assert!(
                    [
                        "message",
                        "level",
                        "call_id",
                        "agent_id",
                        "ask_id",
                        "fork_id",
                        "send_id",
                        "elapsed_ms",
                        "effort_applied",
                        "reason",
                        "outcome",
                        "urgent",
                        "wake_kind",
                        "trigger",
                        "part"
                    ]
                    .contains(&key.as_str()),
                    "unexpected field {key}"
                );
            }
        }
    }
}
