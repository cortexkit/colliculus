use super::*;
use crate::{
    peers::PeerError,
    service::routing_transport::{CapabilityDirectory, HEAD_CAPABILITY},
};
use handoffs::{live, receipt, sends, spoken};

const PROVIDER: &str = "reserved:invented-orchestrator";
const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/prefrontal-voice-handoff-v1"
);
const VECTORS_KEYED: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/prefrontal-voice-handoff-v1.1"
);
const HEADER: &str = "[your full self answered the request you passed on]";
const PROGRESS: &str = "[your full self sent progress on the request you passed on]";
const CHAT: &str = "The rest of the answer is in the chat; say so briefly.";

struct Catalog;

#[async_trait]
impl CapabilityDirectory for Catalog {
    async fn modules(&self, capability: &str) -> Result<Vec<String>, PeerError> {
        assert_eq!(capability, HEAD_CAPABILITY);
        Ok(vec!["invented-orchestrator".into()])
    }
}

async fn fixture() -> FrontFixture {
    let mut f = FrontFixture::new();
    f.handler = f.handler.with_orchestrator_catalog(Arc::new(Catalog));
    f.recovered
        .get_or_try_init(|| f.handler.recover())
        .await
        .unwrap();
    f
}

async fn request(
    f: &FrontFixture,
    principal: &str,
    request: &Value,
) -> subc_client_rs::HandlerOutcome {
    f.handler
        .request_as(principal, &serde_json::to_vec(request).unwrap())
        .await
}

async fn reply_bytes(f: &FrontFixture, request_body: &Value) -> Vec<u8> {
    match request(f, PROVIDER, request_body).await {
        subc_client_rs::HandlerOutcome::Response(bytes) => bytes,
        _ => panic!("expected a unary voice reply outcome"),
    }
}

async fn assert_outcome(f: &FrontFixture, request: &Value, outcome: &str) {
    assert_eq!(
        String::from_utf8(reply_bytes(f, request).await).unwrap(),
        json!({"result":{"outcome":outcome}}).to_string()
    );
}

#[tokio::test(start_paused = true)]
async fn prefrontal_samples_replay_exact_handler_replies() {
    use sha2::{Digest, Sha256};

    let path = std::path::Path::new(VECTORS);
    for pin in std::fs::read_to_string(path.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (checksum, file) = pin.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(path.join(file)).unwrap())
            ),
            checksum
        );
    }
    let sample = |name| -> Value {
        serde_json::from_slice(
            &std::fs::read(path.join(format!("voice-reply-{name}.json"))).unwrap(),
        )
        .unwrap()
    };
    let assert_sample = |answer, sample: &Value| {
        assert_eq!(answer, serde_json::to_vec(&sample["reply"]).unwrap());
    };
    let f = fixture().await;
    let no_call = sample("no-call");
    assert_sample(reply_bytes(&f, &no_call["request"]).await, &no_call);

    let updates = f.attach_runtime().await;
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    let live = live(&f);
    let mut target = live.target.lock().unwrap().clone().unwrap();
    // The recorded handler samples use invented send, agent and session ids.
    target.agent = "agent-sample".into();
    target.target.session = "ses_caller".into();
    live.replies
        .lock()
        .unwrap()
        .sent("voice-send-1", "voice-send-1", &target);
    let accepted = sample("accepted");
    for principal in ["reserved:impostor", "unverified", "direct"] {
        assert!(matches!(
            request(&f, principal, &accepted["request"]).await,
            subc_client_rs::HandlerOutcome::ErrorWithDetail { code, .. } if code == "not_allowed"
        ));
    }
    assert!(live.replies.lock().unwrap().pending.is_empty());
    let duplicate = sample("duplicate");
    assert_sample(reply_bytes(&f, &accepted["request"]).await, &accepted);
    assert_sample(reply_bytes(&f, &duplicate["request"]).await, &duplicate);
    assert_sample(reply_bytes(&f, &duplicate["request"]).await, &duplicate);
    assert_sample(reply_bytes(&f, &accepted["request"]).await, &duplicate);
    assert!(f.appends().is_empty());
    assert!(f.creates().is_empty());

    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 1).await;
    assert_eq!(
        f.appends(),
        [("event-1".into(), format!("{HEADER}\nI’ll check.\n{CHAT}"))]
    );
    assert_eq!(f.creates(), ["event-2"]);
    updates.send(error(Some("event-2"))).unwrap();
    turns().await;
    assert_eq!(
        f.creates().len(),
        1,
        "a rejected reply response is not retried"
    );
    f.end_runtime().await;
    assert_sample(reply_bytes(&f, &no_call["request"]).await, &no_call);
    f.f.calls.shutdown().await;
}

/// Prefrontal's recorded `voice_front.reply` bodies for a keyed `say`: a
/// progress note (`key`, no `done`) is spoken as progress and leaves the
/// request open, and the keyed final (`done: true`) is spoken as the answer.
#[tokio::test(start_paused = true)]
async fn prefrontal_keyed_samples_speak_progress_then_answer() {
    use sha2::{Digest, Sha256};

    let path = std::path::Path::new(VECTORS_KEYED);
    for pin in std::fs::read_to_string(path.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (checksum, file) = pin.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(path.join(file)).unwrap())
            ),
            checksum
        );
    }
    let sample = |name| -> Value {
        serde_json::from_slice(
            &std::fs::read(path.join(format!("voice-reply-{name}.json"))).unwrap(),
        )
        .unwrap()
    };
    let f = fixture().await;
    let updates = f.attach_runtime().await;
    let live = live(&f);
    let mut target = live.target.lock().unwrap().clone().unwrap();
    // The recorded handler samples use invented send, agent and session ids.
    target.agent = "agent-sample".into();
    target.target.session = "ses_caller".into();
    live.replies
        .lock()
        .unwrap()
        .sent("voice-send-1", "voice-send-1", &target);
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    for name in ["keyed-progress", "keyed-done"] {
        let body = sample(name);
        assert_eq!(
            reply_bytes(&f, &body["request"]).await,
            serde_json::to_vec(&body["reply"]).unwrap()
        );
    }
    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 1).await;
    assert_eq!(f.appends()[0].1, format!("{PROGRESS}\nI’ll check."));
    updates.send(created("progress")).unwrap();
    updates.send(finished("progress")).unwrap();
    until(|| f.creates().len() == 2).await;
    assert_eq!(f.appends()[1].1, format!("{HEADER}\nI’ll check."));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

fn say(f: &FrontFixture, id: &Value, key: &str, text: &str) -> Value {
    json!({"method":"voice_front.reply","params":{
        "agent_id":f.request().agent_id,"session":"invented-head","send_id":id,"mid":"invented-mid",
        "call_key":key,"text":text,"has_media":false,"level":"chat"
    }})
}

fn keyed_say(
    f: &FrontFixture,
    id: &Value,
    call_key: &str,
    text: &str,
    done: Option<bool>,
) -> Value {
    // Build the keyed request for the test; the recorded replies above are unkeyed.
    let mut body = say(f, id, call_key, text);
    body["params"]["key"] = json!("build-check");
    if let Some(done) = done {
        body["params"]["done"] = json!(done);
    }
    body
}

fn created(id: &str) -> CallUpdate {
    CallUpdate::ResponseCreated {
        response_id: id.into(),
    }
}

fn finished(id: &str) -> CallUpdate {
    CallUpdate::ResponseDone {
        response_id: id.into(),
        usage: None,
    }
}

pub(super) async fn hand_off(
    f: &FrontFixture,
    updates: &mpsc::UnboundedSender<CallUpdate>,
) -> Value {
    spoken(updates, "request", "Please check the build");
    updates.send(function("pass", "hand_off", "{}")).unwrap();
    updates.send(done()).unwrap();
    until(|| f.creates().len() == 1).await;
    assert_eq!(f.outputs()[0].1, "passed on");
    sends(f)[0]["send_id"].clone()
}

async fn reply_fixture() -> (FrontFixture, mpsc::UnboundedSender<CallUpdate>, Value) {
    let f = fixture().await;
    f.runner.script("session.send", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    let id = hand_off(&f, &updates).await;
    (f, updates, id)
}

fn append_texts(f: &FrontFixture) -> Vec<String> {
    f.appends().into_iter().map(|(_, text)| text).collect()
}

#[tokio::test(start_paused = true)]
async fn progress_and_final_are_both_spoken_in_order() {
    let (f, updates, id) = reply_fixture().await;
    let progress = keyed_say(&f, &id, "one", "Checking the build.", None);
    let answer = keyed_say(&f, &id, "two", "The build passed.", Some(true));

    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    assert_outcome(&f, &progress, "accepted").await;
    assert_outcome(&f, &answer, "accepted").await;
    assert!(f.appends().is_empty());

    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 2).await;
    assert_eq!(
        append_texts(&f),
        [format!("{PROGRESS}\nChecking the build.")]
    );
    updates.send(created("progress")).unwrap();
    updates.send(finished("progress")).unwrap();
    until(|| f.creates().len() == 3).await;
    assert_eq!(
        append_texts(&f),
        [
            format!("{PROGRESS}\nChecking the build."),
            format!("{HEADER}\nThe build passed.")
        ]
    );
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn progress_resend_with_the_same_call_key_is_duplicate() {
    let (f, updates, id) = reply_fixture().await;
    let progress = keyed_say(&f, &id, "one", "Checking the build.", None);
    assert_outcome(&f, &progress, "accepted").await;
    until(|| f.creates().len() == 2).await;
    assert_outcome(&f, &progress, "duplicate").await;

    updates.send(created("progress")).unwrap();
    updates.send(finished("progress")).unwrap();
    turns().await;
    assert_eq!(
        append_texts(&f),
        [format!("{PROGRESS}\nChecking the build.")]
    );
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn newer_progress_replaces_an_unspoken_note() {
    let (f, updates, id) = reply_fixture().await;
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    let older = keyed_say(&f, &id, "one", "Checking the build.", None);
    let newer = keyed_say(&f, &id, "two", "Checking the tests.", Some(false));
    assert_outcome(&f, &older, "accepted").await;
    assert_outcome(&f, &newer, "accepted").await;
    assert_outcome(&f, &older, "duplicate").await;
    assert!(f.appends().is_empty());

    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 2).await;
    updates.send(created("progress")).unwrap();
    updates.send(finished("progress")).unwrap();
    turns().await;
    assert_eq!(
        append_texts(&f),
        [format!("{PROGRESS}\nChecking the tests.")]
    );
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn progress_after_final_is_duplicate_even_while_the_final_is_pending() {
    let (f, updates, id) = reply_fixture().await;
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    let progress = keyed_say(&f, &id, "one", "Checking the build.", None);
    let answer = keyed_say(&f, &id, "two", "The build passed.", Some(true));
    let late = keyed_say(&f, &id, "three", "Do not speak this.", None);
    assert_outcome(&f, &progress, "accepted").await;
    assert_outcome(&f, &answer, "accepted").await;
    assert_outcome(&f, &late, "duplicate").await;
    assert!(f.appends().is_empty());

    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 2).await;
    updates.send(created("progress")).unwrap();
    updates.send(finished("progress")).unwrap();
    until(|| f.creates().len() == 3).await;
    updates.send(created("final")).unwrap();
    updates.send(finished("final")).unwrap();
    turns().await;
    assert_eq!(f.appends().len(), 2);
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn unkeyed_reply_still_closes_the_request_after_progress() {
    let (f, updates, id) = reply_fixture().await;
    let progress = keyed_say(&f, &id, "one", "Checking the build.", None);
    let answer = say(&f, &id, "two", "The build passed.");
    let duplicate = say(&f, &id, "three", "Do not speak this.");
    assert_outcome(&f, &progress, "accepted").await;
    until(|| f.creates().len() == 2).await;
    updates.send(created("progress")).unwrap();
    turns().await;
    assert_outcome(&f, &answer, "accepted").await;
    assert_outcome(&f, &duplicate, "duplicate").await;

    updates.send(finished("progress")).unwrap();
    until(|| f.creates().len() == 3).await;
    assert_eq!(f.appends()[1].1, format!("{HEADER}\nThe build passed."));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn done_true_is_final_without_earlier_progress() {
    let (f, updates, id) = reply_fixture().await;
    let answer = keyed_say(&f, &id, "one", "The build passed.", Some(true));
    let late = keyed_say(&f, &id, "two", "Do not speak this.", Some(false));
    assert_outcome(&f, &answer, "accepted").await;
    assert_outcome(&f, &late, "duplicate").await;
    until(|| f.creates().len() == 2).await;
    assert_eq!(append_texts(&f), [format!("{HEADER}\nThe build passed.")]);

    // The same done: false reply is progress when its own request has no final.
    let live = live(&f);
    let target = live.target.lock().unwrap().clone().unwrap();
    live.replies.lock().unwrap().sent("other", "other", &target);
    updates.send(created("final")).unwrap();
    turns().await;
    let other_progress = keyed_say(
        &f,
        &json!("other"),
        "two",
        "Checking the tests.",
        Some(false),
    );
    assert_outcome(&f, &other_progress, "accepted").await;
    updates.send(finished("final")).unwrap();
    until(|| f.creates().len() == 3).await;
    assert_eq!(f.appends()[1].1, format!("{PROGRESS}\nChecking the tests."));
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

async fn rejected_progress_is_not_retried_after(next_done: Option<bool>, next_header: &str) {
    let (f, updates, id) = reply_fixture().await;
    let progress = keyed_say(&f, &id, "one", "Checking the build.", None);
    let next = keyed_say(&f, &id, "two", "The tests passed.", next_done);
    assert_outcome(&f, &progress, "accepted").await;
    until(|| f.creates().len() == 2).await;
    updates.send(created("first-attempt")).unwrap();
    turns().await;
    assert_outcome(&f, &next, "accepted").await;
    updates.send(error(Some(&f.appends()[0].0))).unwrap();
    updates.send(finished("first-attempt")).unwrap();

    until(|| f.creates().len() == 3).await;
    updates.send(created("next")).unwrap();
    updates.send(finished("next")).unwrap();
    turns().await;
    assert_eq!(
        append_texts(&f),
        [
            format!("{PROGRESS}\nChecking the build."),
            format!("{next_header}\nThe tests passed.")
        ]
    );
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn rejected_progress_is_not_retried_after_newer_progress() {
    rejected_progress_is_not_retried_after(None, PROGRESS).await;
}

#[tokio::test(start_paused = true)]
async fn rejected_progress_is_not_retried_after_final() {
    rejected_progress_is_not_retried_after(Some(true), HEADER).await;
}

#[tokio::test(start_paused = true)]
async fn handoff_reply_waits_for_the_tool_response_and_person_to_finish() {
    let f = fixture().await;
    f.runner.script("session.send", vec![receipt("pending")]);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    f.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("Looked up", "end_turn")),
        }],
    );
    let updates = f.attach_runtime().await;
    let id = hand_off(&f, &updates).await;
    updates.send(created("response")).unwrap();
    updates
        .send(CallUpdate::FunctionCall(FunctionCall {
            response_id: "response".into(),
            call_id: "check".into(),
            name: "ask".into(),
            arguments: r#"{"question":"What changed?"}"#.into(),
        }))
        .unwrap();
    updates.send(finished("response")).unwrap();
    entered.notified().await;

    let table = "The build passed.\n\n| Job | Status |\n| --- | :---: |\n| Build | Pass |";
    let body = say(&f, &id, "one", table);
    assert_outcome(&f, &body, "accepted").await;
    turns().await;
    assert_eq!(f.creates().len(), 1, "ask pending");
    assert!(f.appends().is_empty());

    // The ask finishes, but a different response still holds the voice.
    updates.send(created("other")).unwrap();
    turns().await;
    release.notify_one();
    until(|| f.outputs().len() == 2).await;
    assert_eq!(f.creates().len(), 1, "response running");
    assert!(f.appends().is_empty());

    updates.send(CallUpdate::SpeechStarted).unwrap();
    updates.send(finished("other")).unwrap();
    until(|| f.creates().len() == 2).await;
    updates.send(created("continuation")).unwrap();
    updates.send(finished("continuation")).unwrap();
    turns().await;
    assert!(f.appends().is_empty(), "person speaking");
    assert_eq!(f.creates().len(), 2, "only the usual tool continuation");

    updates.send(CallUpdate::SpeechStopped).unwrap();
    until(|| f.creates().len() == 3).await;
    assert_eq!(
        f.appends(),
        [("event-5".into(), format!("{HEADER}\n{table}\n{CHAT}"))]
    );
    assert_eq!(f.creates()[2], "event-6");
    assert_outcome(
        &f,
        &say(&f, &id, "different", "Don't speak this."),
        "duplicate",
    )
    .await;
    updates.send(created("reply")).unwrap();
    updates.send(finished("reply")).unwrap();
    turns().await;
    assert_eq!(f.creates().len(), 3);
    assert_eq!(f.appends().len(), 1);
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resend_and_original_share_one_answer_and_late_append_rejection_retries_once() {
    let f = fixture().await;
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Answer(json!({"state":"not_delivered","reason":"withdrawn"})),
            receipt("pending"),
        ],
    );
    let updates = f.attach_runtime().await;
    let original = hand_off(&f, &updates).await;
    let resend = sends(&f)[1]["send_id"].clone();
    assert_eq!(resend, format!("{}-r2", original.as_str().unwrap()));

    let body = say(&f, &resend, "plain", "Build passed.\n|---|");
    let mut wrong_session = body.clone();
    wrong_session["params"]["session"] = json!("different-head");
    assert_outcome(&f, &wrong_session, "no_call").await;
    assert_outcome(&f, &body, "accepted").await;
    assert_outcome(
        &f,
        &say(&f, &original, "different", "Wrong answer."),
        "duplicate",
    )
    .await;
    until(|| f.creates().len() == 2).await;
    let plain = format!("{HEADER}\nBuild passed.\n|---|");
    assert_eq!(f.appends(), [("event-3".into(), plain.clone())]);
    assert_eq!(f.creates()[1], "event-4");

    updates.send(created("reply")).unwrap();
    updates.send(error(Some("event-3"))).unwrap();
    turns().await;
    assert_eq!(f.appends().len(), 1, "the first response is still active");
    assert_eq!(f.creates().len(), 2);
    updates.send(finished("reply")).unwrap();
    until(|| f.creates().len() == 3).await;
    assert_eq!(f.appends()[1], ("event-5".into(), plain));
    assert_eq!(f.creates()[2], "event-6");
    updates.send(created("retried")).unwrap();
    updates.send(error(Some("event-5"))).unwrap();
    updates.send(finished("retried")).unwrap();
    turns().await;
    assert_eq!(f.appends().len(), 2, "only one re-attempt per reply");
    assert_eq!(f.creates().len(), 3);
    f.end_runtime().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reply_logs_capture_outcomes_and_retries_without_reply_text() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use std::sync::atomic::Ordering;
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::reply_logs_capture_outcomes_and_retries_without_reply_text",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();

    const TEXT: &str = "private reply marker";
    let f = fixture().await;
    f.runner.script("session.send", vec![receipt("pending")]);
    let updates = f.attach_runtime().await;
    let id = hand_off(&f, &updates).await;
    let body = say(&f, &id, "reply", TEXT);

    let missing = json!("invented-missing-send");
    assert_outcome(
        &f,
        &keyed_say(&f, &missing, "missing", TEXT, None),
        "no_call",
    )
    .await;
    let mut mismatch = body.clone();
    mismatch["params"]["agent_id"] = json!("invented-other-agent");
    assert_outcome(&f, &mismatch, "no_call").await;
    assert_outcome(&f, &body, "accepted").await;
    assert_outcome(&f, &body, "duplicate").await;
    until(|| f.creates().len() == 2).await;
    updates.send(created("reply")).unwrap();
    updates.send(error(Some(&f.appends()[0].0))).unwrap();
    updates.send(finished("reply")).unwrap();
    until(|| f.creates().len() == 3).await;
    updates.send(created("retried")).unwrap();
    updates.send(error(Some(&f.appends()[1].0))).unwrap();
    updates.send(finished("retried")).unwrap();
    turns().await;

    let live = live(&f);
    let reply = serde_json::from_value(body["params"].clone()).unwrap();
    live.closing.store(true, Ordering::Release);
    assert_eq!(f.f.calls.voice_reply(reply), "no_call");
    live.closing.store(false, Ordering::Release);
    f.end_runtime().await;
    f.f.calls.shutdown().await;

    let request = f.request();
    let captured = capture.0.lock().unwrap();
    let events = |message| {
        captured
            .iter()
            .filter(|fields| fields.get("message").is_some_and(|text| text == message))
            .collect::<Vec<_>>()
    };
    let received = events("voice reply received");
    let send_id = id.as_str().unwrap();
    let agent = request.agent_id.as_str();
    let call = Some(request.call_id.as_str());
    let expected = [
        (
            missing.as_str().unwrap(),
            agent,
            "progress",
            "no_call",
            None,
            Some("send_not_found"),
        ),
        (
            send_id,
            "invented-other-agent",
            "final",
            "no_call",
            None,
            Some("agent_or_session_mismatch"),
        ),
        (send_id, agent, "final", "accepted", call, None),
        (send_id, agent, "final", "duplicate", call, None),
        (
            send_id,
            agent,
            "final",
            "no_call",
            None,
            Some("call_closing"),
        ),
    ];
    assert_eq!(received.len(), expected.len(), "voice reply received");
    for (fields, (send_id, agent, kind, outcome, call_id, reason)) in
        received.into_iter().zip(expected)
    {
        assert_eq!(fields["level"], "INFO");
        assert_eq!(fields["send_id"], send_id);
        assert_eq!(fields["agent_id"], agent);
        assert_eq!(fields["kind"], kind);
        assert_eq!(fields["outcome"], outcome);
        assert_eq!(fields.get("call_id").map(String::as_str), call_id);
        assert_eq!(fields.get("reason").map(String::as_str), reason);
    }

    let spoken = events("voice reply spoken");
    assert_eq!(spoken.len(), 2, "voice reply spoken");
    for (fields, retried) in spoken.into_iter().zip(["false", "true"]) {
        assert_eq!(fields["level"], "INFO");
        assert_eq!(fields["call_id"], request.call_id);
        assert_eq!(fields["agent_id"], agent);
        assert_eq!(fields["retried"], retried);
    }

    let rejected = events("voice reply write rejected");
    assert_eq!(rejected.len(), 2, "voice reply write rejected");
    for (fields, will_retry) in rejected.into_iter().zip(["true", "false"]) {
        assert_eq!(fields["level"], "WARN");
        assert_eq!(fields["call_id"], request.call_id);
        assert_eq!(fields["will_retry"], will_retry);
    }
    assert!(captured.iter().all(|fields| {
        !fields.contains_key("text") && fields.values().all(|value| !value.contains(TEXT))
    }));
}
