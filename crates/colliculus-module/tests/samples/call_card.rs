//! The record behind a call's card in the chat: the `display.write` requests
//! that real calls end with, and the view that says what a record holds.

use super::{gemini_live as gemini, gpt_live as gpt};
use crate::harness::Harness;
use colliculus_module::peers::fake::RunnerReply;
use cortexkit_role_media::realtime::{
    CallEndedRequest, FinalReport, TranscriptLine, TranscriptSpeaker,
};
use cortexkit_role_media_conformance::subject::MediaSubject;
use cortexkit_role_tool_display::{NoticeWrite, Principal, MAX_NOTICE_RECORD_BYTES};
use cortexkit_role_tool_provider::views::{ViewEntry, ViewsReply, ViewsRequest};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};

const REGENERATE: &str = "COLLICULUS_REGENERATE_CALL_CARD_SAMPLES";
const PIN: &str = "nv1:colliculus:call:1";
/// When every sample call starts.
const START_MS: u64 = 1_800_000_000_000;

/// Sets the harness clock, which its routing peer owns, before anything runs on
/// it: `advance_clock` would run every timer on the way there.
fn start_clock(subject: &Harness) {
    let routing = subject.fixtures.routing.read().unwrap();
    routing.peer().advance_clock(START_MS);
}

/// The body of the one write that carried the ended call's record. The fake
/// display server saw the operation and its arguments; the tool route sends
/// them as `name` and `arguments`.
async fn card_write(subject: &Harness) -> Value {
    let writes = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let calls = subject.fixtures.display.calls();
            let cards: Vec<_> = calls
                .into_iter()
                .filter(|call| call.params["body"]["view"] == "call:1")
                .collect();
            if !cards.is_empty() {
                break cards;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the ended call wrote its record");
    let [write] = writes.try_into().expect("one record per call");
    json!({"name": write.method, "arguments": write.params})
}

/// Waits until the runner has served `method` `count` times.
async fn served(subject: &Harness, method: &str, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let calls = subject.fixtures.runner.calls();
            if calls.iter().filter(|call| call.method == method).count() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the runner served {method}"));
}

/// The transcript delta of one spoken line, in the shape of OpenAI's Live docs.
fn say(subject: &Harness, voice: bool, text: &str, start_ms: u64) {
    let side = if voice { "output" } else { "input" };
    gpt::vendor_event(
        subject,
        json!({"type": format!("session.{side}_transcript.delta"),
            "event_id": format!("example-line-{start_ms}"),
            "delta": text, "start_ms": start_ms, "end_ms": start_ms + 900}),
    );
}

fn ask_for_help(subject: &Harness, id: &str, offset_ms: u64) {
    gpt::vendor_event(
        subject,
        json!({"type": "session.delegation.created", "event_id": format!("example-{id}"),
            "offset_ms": offset_ms,
            "delegation": {"id": id, "type": "delegation", "target": "client"}}),
    );
}

/// The camera was on for a while; one question was looked up and one request
/// was passed on to the Fonso.
async fn gpt_live_with_camera() -> Value {
    let subject = gpt::subject().await;
    start_clock(&subject);
    gemini::enable_handoff(&subject);
    let answer = |text: &str| {
        RunnerReply::Answer(json!({"answer": text, "finish": "end_turn",
            "usage": {"steps": 0, "unreported_steps": 0}}))
    };
    subject.fixtures.runner.script(
        "session.fork_ask",
        vec![answer("Yes, since this morning."), answer("NEEDS_FONSO")],
    );
    let pending = || RunnerReply::Answer(json!({"state": "pending", "run_id": "example-run"}));
    subject
        .fixtures
        .runner
        .script("session.send", vec![pending(), pending()]);
    gpt::mint(&subject, "camera_card_setup", gpt::offer("1")).await;

    say(&subject, false, "Is the release ready?", 1_000);
    ask_for_help(&subject, "example-question", 1_900);
    served(&subject, "session.fork_ask", 1).await;
    say(
        &subject,
        true,
        "Yes, it's been ready since this morning.",
        4_000,
    );
    say(&subject, false, "Then please publish it.\n", 8_000);
    ask_for_help(&subject, "example-request", 8_900);
    // The hand-off is followed only once the runner's receipt was read.
    served(&subject, "session.send_status", 1).await;
    say(
        &subject,
        true,
        "I've passed it on. \"Publish\" it is.",
        12_000,
    );
    subject.advance_clock(45_250).await.unwrap();
    gpt::ended(&subject, "camera_card_end", Some(20_000)).await;
    let write = card_write(&subject).await;
    subject.shutdown().await.unwrap();

    let data = &write["arguments"]["body"]["data"];
    assert_eq!(data["camera"], true);
    assert_eq!(data["started_at_ms"], START_MS);
    assert_eq!(data["duration_ms"], 45_250);
    assert_eq!(data["lines"].as_array().unwrap().len(), 4);
    let sends: Vec<_> = subject
        .fixtures
        .runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.send")
        .map(|call| call.params["send_id"].clone())
        .collect();
    assert_eq!(data["passed_on"], json!([sends[0]]));
    write
}

/// Gemini's final usage counts text and sound only, so the camera was off.
async fn gemini_without_camera() -> Value {
    let subject = gemini::subject(None, 600_000).await;
    start_clock(&subject);
    gemini::attach_setup(&subject).await;
    let line = |id: &str, speaker, text: &str| TranscriptLine::new(id.into(), speaker, text.into());
    let lines = vec![
        line("line-1", TranscriptSpeaker::Person, "Good morning."),
        line(
            "line-2",
            TranscriptSpeaker::Voice,
            "Good morning! What's up?",
        ),
        line(
            "line-3",
            TranscriptSpeaker::Person,
            "Just checking the line.",
        ),
    ];
    let report = gemini::report(1, vec![], lines, vec![]);
    gemini::call_report(&subject, "gemini_card_report", report).await;
    subject.advance_clock(12_000).await.unwrap();
    let last = serde_json::from_value(gemini::completed_report(2)).unwrap();
    let request =
        CallEndedRequest::new(gemini::CALL.into()).with_final_report(FinalReport::new(vec![last]));
    let ended = gemini::exchange(
        &subject,
        "gemini_card_end",
        "realtime.call_ended",
        serde_json::to_value(request).unwrap(),
    )
    .await;
    gemini::result(&ended);
    let write = card_write(&subject).await;
    subject.shutdown().await.unwrap();

    let data = &write["arguments"]["body"]["data"];
    assert_eq!(data["camera"], false);
    assert_eq!(data["duration_ms"], 12_000);
    assert_eq!(data["passed_on"], json!([]));
    write
}

/// More was said than one record holds, and the phone never said whether the
/// camera was on.
async fn long_gpt_live() -> Value {
    const LINES: usize = 400;
    let subject = gpt::subject().await;
    start_clock(&subject);
    gpt::mint(&subject, "long_card_setup", gpt::offer("1")).await;
    for index in 0..LINES {
        let voice = index % 2 == 1;
        let text = if voice {
            format!(
                "Chapter {} is done, and the next one is open.",
                index / 2 + 1
            )
        } else {
            format!("What about chapter {}?", index / 2 + 1)
        };
        say(&subject, voice, &text, index as u64 * 100);
    }
    subject.advance_clock(40_000).await.unwrap();
    gpt::ended(&subject, "long_card_end", None).await;
    let write = card_write(&subject).await;
    subject.shutdown().await.unwrap();

    let data = &write["arguments"]["body"]["data"];
    assert!(data.get("camera").is_none());
    let kept = data["lines"].as_array().unwrap();
    let omitted = data["omitted_lines"].as_u64().unwrap() as usize;
    assert!(omitted > 0);
    assert_eq!(kept.len() + omitted, LINES);
    assert_eq!(
        kept.last().unwrap()["text"],
        "Chapter 200 is done, and the next one is open."
    );
    write
}

/// The served view for the card's pin, beside the request for it.
async fn tool_views() -> Value {
    let subject = gpt::subject().await;
    let body = json!({"name": "tool.views", "arguments": {"pins": [PIN]}});
    let outcome = subject
        .handler()
        .await
        .tool_request_as("reserved:occipital", &serde_json::to_vec(&body).unwrap())
        .await;
    let subc_client_rs::HandlerOutcome::Response(bytes) = outcome else {
        panic!("tool.views refused")
    };
    subject.shutdown().await.unwrap();
    json!({"request": body, "answer": serde_json::from_slice::<Value>(&bytes).unwrap()})
}

/// Every record is one the display server stores and the view's schema admits.
fn check(write: &Value, schema: &Value) {
    let notice: NoticeWrite = serde_json::from_value(write["arguments"].clone()).unwrap();
    let writer = Principal::Reserved {
        module_id: "colliculus".into(),
    };
    assert!(notice.check(&writer).unwrap().len() <= MAX_NOTICE_RECORD_BYTES);
    assert!(notice.send_id.ends_with("-end"));
    admits(schema, &Value::Object(notice.body.data));
}

/// The few JSON Schema keywords the view uses.
fn admits(schema: &Value, value: &Value) {
    match schema["type"].as_str().unwrap() {
        "object" => {
            let value = value.as_object().unwrap();
            let members = schema["properties"].as_object().unwrap();
            assert_eq!(schema["additionalProperties"], false);
            for name in schema["required"].as_array().unwrap() {
                assert!(value.contains_key(name.as_str().unwrap()), "{name}");
            }
            for (name, member) in value {
                admits(&members[name], member);
            }
        }
        "array" => {
            for item in value.as_array().unwrap() {
                admits(&schema["items"], item);
            }
        }
        "string" => {
            assert!(value.is_string());
            if let Some(allowed) = schema["enum"].as_array() {
                assert!(allowed.contains(value));
            }
        }
        "integer" => assert!(value.is_u64()),
        "boolean" => assert!(value.is_boolean()),
        other => panic!("the check does not know {other}"),
    }
}

#[tokio::test]
async fn call_card_samples_replay_the_records_of_ended_calls() {
    let views = tool_views().await;
    let request: ViewsRequest =
        serde_json::from_value(views["request"]["arguments"].clone()).unwrap();
    let reply: ViewsReply = serde_json::from_value(views["answer"].clone()).unwrap();
    reply.validate_for(&request).unwrap();
    let ViewEntry::Notice(view) = &reply.views[PIN] else {
        panic!("expected a notice view")
    };
    view.check_pin("colliculus", PIN).unwrap();

    let writes = [
        (
            "display_write_gpt_live_camera.json",
            gpt_live_with_camera().await,
        ),
        (
            "display_write_gemini_no_camera.json",
            gemini_without_camera().await,
        ),
        ("display_write_long_call.json", long_gpt_live().await),
    ];
    let ids: BTreeSet<_> = writes
        .iter()
        .map(|(_, write)| {
            write["arguments"]["body"]["data"]["call_id"]
                .clone()
                .to_string()
        })
        .collect();
    assert_eq!(
        ids,
        BTreeSet::from([
            json!(gpt::CALL).to_string(),
            json!(gemini::CALL).to_string()
        ])
    );
    for (_, write) in &writes {
        check(write, &view.notice.data_schema);
    }
    let files: BTreeMap<_, _> = writes
        .into_iter()
        .chain([("tool_views.json", views)])
        .map(|(name, sample)| {
            let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
            bytes.push(b'\n');
            (name.to_owned(), bytes)
        })
        .collect();
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/call-card-v1");
    gpt::replay(&directory, REGENERATE, files);
}
