//! GPT-Live (`openai_live`) exchanges served by the real handler and call
//! driver: the phone's exchanges through Callosum, and the usage records
//! Astrocyte reads for those calls.

use super::Exchange;
use crate::harness::Harness;
use colliculus_engines::openai_live::LiveEvent;
use colliculus_module::peers::fake::RunnerReply;
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    realtime::*,
    usage::{check_usage_record, Measure, Source, Unit, UsageReadAnswer, UsageRecord, UsageStatus},
};
use cortexkit_role_media_conformance::{
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{Agent, MediaSubject, Principals, Request},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};

const PRINCIPAL: &str = "reserved:callosum";
const AGENT: &str = "example-agent";
pub(super) const CALL: &str = "example-gpt-live-call";
const MODEL: &str = "gpt-live-1.2";
/// A model on the other protocol, for the call that may not report camera time.
const OTHER_MODEL: &str = "gemini-live-1";
const OTHER_CALL: &str = "example-realtime-call";
const DECISION: &str = "example-routing-decision";
/// The fixture vendor numbers the sessions it creates; every call here is the
/// first of its fresh vendor.
const SESSION: &str = "kit-live-session-1";
const READER: &str = "reserved:astrocyte";
const FEED: &str = "fixture-gpt-live-call";
const REGENERATE: &str = "COLLICULUS_REGENERATE_GPT_LIVE_SAMPLES";

fn phone_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-gpt-live-v1")
}

fn astrocyte_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/astrocyte-gpt-live-v1")
}

/// A complete synthetic WebRTC offer. Its only address is from the
/// documentation range 192.0.2.0/24; `tag` makes offers differ.
pub(super) fn offer(tag: &str) -> String {
    format!(
        "v=0\r\no=- {tag} 1 IN IP4 192.0.2.1\r\ns=example-offer\r\nt=0 0\r\n\
         m=audio 9 UDP/TLS/RTP/SAVPF 111\r\nc=IN IP4 192.0.2.1\r\n\
         a=candidate:1 1 udp 1 192.0.2.1 9 typ host\r\na=end-of-candidates\r\n"
    )
}

fn request(offer: Option<String>) -> Value {
    let request = TokenRequest::new(
        CALL.into(),
        AGENT.into(),
        RealtimePurpose::VoiceFront,
        MODEL.into(),
        DECISION.into(),
    )
    .with_protocols(vec![CallProtocol::OpenAiLive]);
    let request = match offer {
        Some(offer) => request.with_offer_sdp(offer),
        None => request,
    };
    serde_json::to_value(request).unwrap()
}

fn realtime_engine(provider: &str, model: &str) -> Engine {
    Engine::new(
        Kind::Realtime,
        provider.into(),
        model.into(),
        false,
        vec!["audio/pcm".into()],
        LatencyClass::Realtime,
    )
}

pub(super) async fn subject() -> Harness {
    subject_with(MODEL).await
}

async fn subject_with(model: &str) -> Harness {
    // A fixed feed id keeps the served usage pages reproducible.
    let subject = Harness::with_sample_feed_id(FEED).await.unwrap();
    subject.fixtures.config.write().unwrap().vendor_timeout_s = 1;
    subject
        .configure_engines(vec![realtime_engine("fixture", model)])
        .await
        .unwrap();
    subject
        .configure_peers(RecordingRoutingPeer::new(), RecordingVendor::new())
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(READER, vec![Agent::new(AGENT, PRINCIPAL)]))
        .await
        .unwrap();
    subject
}

/// The vendor the subject's GPT-Live adapter creates and closes sessions at.
fn vendor(subject: &Harness) -> RecordingVendor {
    subject.fixtures.vendor.read().unwrap().clone()
}

fn exchange_frame(
    tag: &str,
    method: &str,
    params: Value,
    outcome: subc_client_rs::HandlerOutcome,
) -> Exchange {
    let (frame, answer) = match outcome {
        subc_client_rs::HandlerOutcome::Response(bytes) => {
            ("response", serde_json::from_slice(&bytes).unwrap())
        }
        subc_client_rs::HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => (
            "error",
            json!({"code":code,"message":message,"detail":detail}),
        ),
        other => panic!("{tag}: expected a unary frame, got {other:?}"),
    };
    Exchange {
        tag: tag.into(),
        request: json!({"method":method,"params":params}),
        frame: frame.into(),
        answer,
    }
}

/// Callosum stamps every request it relays from the paired phone.
fn phone() -> subc_protocol::scope::ScopeStamp {
    super::phone_scope("example-phone-pairing")
}

async fn exchange(subject: &Harness, tag: &str, method: &str, params: Value) -> Exchange {
    let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let outcome = subject
        .handler()
        .await
        .request_as_scoped(PRINCIPAL, Some(&phone()), &body)
        .await;
    exchange_frame(tag, method, params, outcome)
}

fn result(sample: &Exchange) -> Value {
    assert!(
        sample.frame == "response",
        "{}: expected response, got refusal code {} ({})",
        sample.tag,
        sample.answer["code"],
        sample.answer["message"]
    );
    sample.answer["result"].clone()
}

fn refused(sample: &Exchange, code: &str, field: Option<&str>) {
    assert_eq!(sample.frame, "error", "{}: expected a refusal", sample.tag);
    assert_eq!(sample.answer["code"], code, "{}", sample.tag);
    if let Some(field) = field {
        assert_eq!(sample.answer["detail"]["field"], field, "{}", sample.tag);
    }
}

pub(super) async fn mint(subject: &Harness, tag: &str, offer: String) -> (Exchange, TokenAnswer) {
    let sample = exchange(subject, tag, "realtime.token", request(Some(offer))).await;
    let body = result(&sample);
    // The phone connects with the answer itself: no client secret is issued.
    assert!(body.get("token").is_none() && body.get("token_ref").is_none());
    let token: TokenAnswer = serde_json::from_value(body).unwrap();
    token.validate().unwrap();
    assert_eq!(token.protocol, CallProtocol::OpenAiLive);
    assert_eq!(token.vendor_session_id.as_deref(), Some(SESSION));
    (sample, token)
}

pub(super) async fn ended(subject: &Harness, tag: &str, video_ms: Option<u64>) -> Exchange {
    let request = CallEndedRequest::new(CALL.into());
    let request = match video_ms {
        Some(video_ms) => request.with_video_ms(video_ms),
        None => request,
    };
    let sample = exchange(
        subject,
        tag,
        "realtime.call_ended",
        serde_json::to_value(request).unwrap(),
    )
    .await;
    let answer: CallEndedAnswer = serde_json::from_value(result(&sample)).unwrap();
    assert_eq!(answer.call_id, CALL);
    assert_eq!(answer.status, CallStatus::Ended);
    sample
}

/// The request Astrocyte sends to read the usage feed from its start.
const USAGE_READ: &[u8] = br#"{"method":"usage.read","params":{"after_seq":0,"limit":10}}"#;

/// The exact `usage.read` reply bytes once the ended call's one usage record
/// is in the feed, and that record.
async fn usage_page(subject: &Harness) -> (Vec<u8>, UsageRecord) {
    let handler = subject.handler().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let subc_client_rs::HandlerOutcome::Response(bytes) =
                handler.request_as(READER, USAGE_READ).await
            else {
                panic!("usage.read refused")
            };
            let page: Value = serde_json::from_slice(&bytes).unwrap();
            let page: UsageReadAnswer = serde_json::from_value(page["result"].clone()).unwrap();
            if !page.entries.is_empty() {
                let [entry] = page.entries.as_slice() else {
                    panic!("one GPT-Live call writes exactly one usage record")
                };
                let record = entry.record.clone().unwrap();
                check_usage_record(&record).unwrap();
                assert_eq!(record.call_id.as_deref(), Some(CALL));
                assert_eq!(record.model, MODEL);
                assert_eq!(record.principal, PRINCIPAL);
                assert_eq!(record.status, UsageStatus::Ended);
                let caller = record.caller.as_ref().unwrap();
                assert_eq!(caller.purpose.as_ref().unwrap().as_str(), "voice_call");
                assert_eq!(caller.agent_id.as_deref(), Some(AGENT));
                assert_eq!(caller.device.as_ref().unwrap().class, "phone");
                break (bytes, record);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the ended call's usage record reached the feed")
}

/// The record's billed seconds by role, checking each is billed in seconds
/// from the source the role's quantity comes from.
fn seconds_by_role(record: &UsageRecord) -> BTreeMap<String, String> {
    record
        .measurements
        .iter()
        .map(|measurement| {
            assert_eq!(measurement.unit, Unit::Second);
            assert_eq!(measurement.measure, Measure::Billed);
            let role = measurement.role.as_str().to_owned();
            let source = if role == "input_video" {
                Source::CallerReported
            } else {
                Source::VendorReply
            };
            assert_eq!(measurement.source, source, "{role} source");
            (role, measurement.quantity.clone())
        })
        .collect()
}

fn quantities(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(role, quantity)| ((*role).to_owned(), (*quantity).to_owned()))
        .collect()
}

struct Served {
    phone: Vec<Exchange>,
    /// Astrocyte file names and their exact usage page bytes.
    astrocyte: Vec<(String, Vec<u8>)>,
}

/// Success, an equal repeat, and `call_started`, which a GPT-Live call never
/// sends because its token already attached it.
async fn token_samples(served: &mut Served) {
    let subject = subject().await;
    let (token_sample, token) = mint(&subject, "token_ok", offer("1")).await;
    assert!(token
        .answer_sdp
        .as_deref()
        .unwrap()
        .contains("IN IP4 198.51.100."));
    let (repeat, again) = mint(&subject, "token_repeat_same_offer", offer("1")).await;
    assert_eq!(again, token);
    assert_eq!(repeat.answer, token_sample.answer);
    let started = exchange(
        &subject,
        "call_started_refused",
        "realtime.call_started",
        json!({"call_id":CALL,"token_ref":"example-gpt-live-token-reference",
            "vendor_session_id":SESSION}),
    )
    .await;
    refused(&started, "token_call_mismatch", None);
    let sessions = vendor(&subject).live_sessions();
    assert_eq!(sessions.len(), 1, "a repeat created another vendor session");
    assert!(!sessions[0].closed, "a refused call_started ended the call");
    subject.shutdown().await.unwrap();

    let subject = self::subject().await;
    let mut told = request(Some(offer("1")));
    told["languages"] = json!(["tr"]);
    let told = exchange(&subject, "token_languages_ok", "realtime.token", told).await;
    let answer: TokenAnswer = serde_json::from_value(result(&told)).unwrap();
    answer.validate().unwrap();
    subject.shutdown().await.unwrap();
    served.phone.extend([token_sample, repeat, started, told]);
}

async fn offer_changed(served: &mut Served) {
    let subject = subject().await;
    mint(&subject, "offer_changed_setup", offer("1")).await;
    let changed = exchange(
        &subject,
        "token_offer_changed",
        "realtime.token",
        request(Some(offer("2"))),
    )
    .await;
    refused(&changed, "call_id_reuse", None);
    assert_eq!(vendor(&subject).live_sessions().len(), 1);
    subject.shutdown().await.unwrap();
    served.phone.push(changed);
}

/// Refusals that come before admission and create no vendor session.
async fn token_refusals(served: &mut Served) {
    let subject = subject().await;
    // An offer without its `v=0` version line is malformed.
    let malformed = offer("1").replacen("v=0\r\n", "", 1);
    let invalid = exchange(
        &subject,
        "token_offer_invalid",
        "realtime.token",
        request(Some(malformed)),
    )
    .await;
    refused(&invalid, "invalid_params", Some("offer_sdp"));
    // A missing offer is refused the same way.
    let missing = exchange(
        &subject,
        "offer_missing_check",
        "realtime.token",
        request(None),
    )
    .await;
    refused(&missing, "invalid_params", Some("offer_sdp"));
    let mut other = request(Some(offer("1")));
    other["protocols"] = json!([CallProtocol::GeminiLive]);
    let unsupported = exchange(
        &subject,
        "token_protocol_unsupported",
        "realtime.token",
        other,
    )
    .await;
    refused(&unsupported, "protocol_unsupported", None);
    assert!(vendor(&subject).live_sessions().is_empty());
    subject.shutdown().await.unwrap();
    served.phone.extend([invalid, unsupported]);
}

/// The camera was on for less time than the call was attached, so the
/// reported time is billed as it stands.
async fn camera_call(served: &mut Served) -> UsageRecord {
    let subject = subject().await;
    mint(&subject, "camera_setup", offer("1")).await;
    subject.advance_clock(2_000).await.unwrap();
    let sample = ended(&subject, "call_ended_with_video", Some(1_250)).await;
    let (page, record) = usage_page(&subject).await;
    assert_eq!(
        seconds_by_role(&record),
        quantities(&[("input_audio", "2.000"), ("input_video", "1.25")])
    );
    assert!(!record.incomplete);
    subject.shutdown().await.unwrap();
    served.phone.push(sample);
    served
        .astrocyte
        .push(("call_with_camera.json".into(), page));
    record
}

pub(super) async fn voice_call_usage_record() -> UsageRecord {
    camera_call(&mut Served {
        phone: vec![],
        astrocyte: vec![],
    })
    .await
}

/// Without a report the camera may have been on, so the record is incomplete.
async fn no_camera_call(served: &mut Served) {
    let subject = subject().await;
    mint(&subject, "no_camera_setup", offer("1")).await;
    subject.advance_clock(1_000).await.unwrap();
    let sample = ended(&subject, "call_ended_no_video", None).await;
    let (page, record) = usage_page(&subject).await;
    assert_eq!(
        seconds_by_role(&record),
        quantities(&[("input_audio", "1.000")])
    );
    assert!(record.incomplete);
    subject.shutdown().await.unwrap();
    served.phone.push(sample);
    served
        .astrocyte
        .push(("call_without_camera.json".into(), page));
}

/// The fixture vendor's `session.closed` reports standby, which this version
/// never asks for itself, so its record shows how standby is carried.
async fn standby_call(served: &mut Served) {
    let subject = subject().await;
    mint(&subject, "standby_setup", offer("1")).await;
    subject.advance_clock(3_000).await.unwrap();
    subject.fixtures.openai_live.set_paused_ms(SESSION, 1_250);
    ended(&subject, "standby_end", Some(1_500)).await;
    let (page, record) = usage_page(&subject).await;
    assert_eq!(
        seconds_by_role(&record),
        quantities(&[
            ("input_audio", "1.750"),
            ("standby", "1.250"),
            ("input_video", "1.5"),
        ])
    );
    assert!(!record.incomplete);
    subject.shutdown().await.unwrap();
    served
        .astrocyte
        .push(("call_with_standby.json".into(), page));
}

/// Camera time is a GPT-Live report: a `gemini_live` call refuses it.
async fn other_protocol(served: &mut Served) {
    let subject = subject_with(OTHER_MODEL).await;
    let token = exchange(
        &subject,
        "other_protocol_setup",
        "realtime.token",
        json!({"call_id":OTHER_CALL,"agent_id":AGENT,"purpose":"voice_front",
            "model":OTHER_MODEL,"decision_id":DECISION,"protocols":[CallProtocol::GeminiLive]}),
    )
    .await;
    let token = result(&token);
    let started = exchange(
        &subject,
        "other_protocol_attach",
        "realtime.call_started",
        json!({"call_id":OTHER_CALL,"token_ref":token["token_ref"],
            "vendor_session_id":token["interaction_id"]}),
    )
    .await;
    result(&started);
    let sample = exchange(
        &subject,
        "call_ended_video_other_protocol",
        "realtime.call_ended",
        json!({"call_id":OTHER_CALL,"video_ms":1_000}),
    )
    .await;
    refused(&sample, "invalid_params", Some("video_ms"));
    // The refusal left the call running, so it still ends normally.
    subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&phone()),
            Request::new("realtime.call_ended", json!({"call_id":OTHER_CALL})),
        )
        .await
        .unwrap();
    subject.shutdown().await.unwrap();
    served.phone.push(sample);
}

fn watch_sample(tag: &str, event: WatchEvent) -> Exchange {
    check_watch_event(&event).unwrap();
    assert_eq!(event.call_id, CALL);
    Exchange {
        tag: tag.into(),
        request: json!({"method":"realtime.watch","params":{"call_id":CALL}}),
        frame: "stream_data".into(),
        answer: serde_json::to_value(event).unwrap(),
    }
}

/// Waits for the watch's next event of `event_type`; earlier events of other
/// types are passed over.
async fn next_watch_event(subject: &Harness, event_type: WatchType) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let events = subject.poll_watch(PRINCIPAL, CALL).await.unwrap();
            if let Some(event) = events
                .into_iter()
                .map(|event| serde_json::from_value::<WatchEvent>(event).unwrap())
                .find(|event| event.event_type == event_type)
            {
                break event;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the watch pushed {}", event_type.as_str()))
}

/// Delivers a vendor event on the call's server connection, in the shape of
/// OpenAI's Live docs.
pub(super) fn vendor_event(subject: &Harness, event: Value) {
    let kind = event["type"].as_str().unwrap().to_owned();
    assert!(subject
        .fixtures
        .openai_live
        .send(SESSION, LiveEvent::Other { kind, event }));
}

/// One watched call: `started` on attach, `tool_call` when the voice's
/// request for help goes to the quick question, and `ended`.
async fn watched_call(served: &mut Served) {
    let subject = subject().await;
    subject.fixtures.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Answer(
            json!({"answer":"The release is ready.","finish":"end_turn",
                "usage":{"steps":0,"unreported_steps":0}}),
        )],
    );
    mint(&subject, "watch_setup", offer("1")).await;
    subject.open_watch(PRINCIPAL, CALL).await.unwrap();
    let initial = {
        let watches = subject.fixtures.live.watches.lock().unwrap();
        watches
            .get(&(PRINCIPAL.into(), CALL.into()))
            .unwrap()
            .initial
            .clone()
    };
    assert_eq!(initial.event_type, WatchType::Started);
    let started = watch_sample("watch_started", initial);

    // The person's words, then the voice's request for help about them.
    subject.advance_clock(1_200).await.unwrap();
    vendor_event(
        &subject,
        json!({"type":"session.input_transcript.delta","event_id":"example-event-1",
            "delta":"Is the release ready?","start_ms":0,"end_ms":1_200}),
    );
    vendor_event(
        &subject,
        json!({"type":"session.delegation.created","event_id":"example-event-2",
            "offset_ms":1_200,
            "delegation":{"id":"example-delegation","type":"delegation","target":"client"}}),
    );
    let tool = next_watch_event(&subject, WatchType::ToolCall).await;
    assert_eq!(tool.tool, Some(WatchTool::Ask));
    let tool = watch_sample("watch_tool_call_ask", tool);
    // The quick question ran on the person's words before the call ends.
    tokio::time::timeout(Duration::from_secs(3), async {
        while !subject
            .fixtures
            .runner
            .calls()
            .iter()
            .any(|call| call.method == "session.fork_ask")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the request for help reached the quick question");

    subject.advance_clock(3_000).await.unwrap();
    ended(&subject, "watch_end", Some(0)).await;
    let ended = watch_sample(
        "watch_ended",
        next_watch_event(&subject, WatchType::Ended).await,
    );
    subject.shutdown().await.unwrap();
    served.phone.extend([started, tool, ended]);
}

fn check_no_secret_bytes(bytes: &[u8]) {
    fn hex(value: &Value) {
        match value {
            Value::String(text) => assert!(
                !(text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit())),
                "sample contains a revoke-shaped secret"
            ),
            Value::Array(values) => values.iter().for_each(hex),
            Value::Object(values) => values.values().for_each(hex),
            _ => {}
        }
    }
    fn tokenless(value: &Value) {
        match value {
            Value::Array(values) => values.iter().for_each(tokenless),
            Value::Object(values) => {
                assert!(
                    !values.contains_key("token") && !values.contains_key("token_ref"),
                    "a GPT-Live answer carries a token"
                );
                values.values().for_each(tokenless)
            }
            _ => {}
        }
    }
    let value: Value = serde_json::from_slice(bytes).unwrap();
    hex(&value);
    // A request may name an invented token reference (the refused
    // call_started does); what is served for a GPT-Live call never names one.
    tokenless(value.get("answer").unwrap_or(&value));
}

async fn served() -> (BTreeMap<String, Vec<u8>>, BTreeMap<String, Vec<u8>>) {
    let mut served = Served {
        phone: Vec::new(),
        astrocyte: Vec::new(),
    };
    token_samples(&mut served).await;
    offer_changed(&mut served).await;
    token_refusals(&mut served).await;
    camera_call(&mut served).await;
    no_camera_call(&mut served).await;
    standby_call(&mut served).await;
    other_protocol(&mut served).await;
    watched_call(&mut served).await;

    let phone: BTreeMap<_, _> = served
        .phone
        .into_iter()
        .map(|sample| {
            let name = format!("{}.json", sample.tag);
            let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
            bytes.push(b'\n');
            (name, bytes)
        })
        .collect();
    let expected: BTreeSet<_> = [
        "call_ended_no_video.json",
        "call_ended_video_other_protocol.json",
        "call_ended_with_video.json",
        "call_started_refused.json",
        "token_languages_ok.json",
        "token_offer_changed.json",
        "token_offer_invalid.json",
        "token_ok.json",
        "token_protocol_unsupported.json",
        "token_repeat_same_offer.json",
        "watch_ended.json",
        "watch_started.json",
        "watch_tool_call_ask.json",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(phone.keys().cloned().collect::<BTreeSet<_>>(), expected);
    let astrocyte: BTreeMap<_, _> = served.astrocyte.into_iter().collect();
    assert_eq!(
        astrocyte.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "call_with_camera.json",
            "call_with_standby.json",
            "call_without_camera.json"
        ]
    );
    for bytes in phone.values().chain(astrocyte.values()) {
        check_no_secret_bytes(bytes);
    }
    (phone, astrocyte)
}

fn checksums(directory: &Path) -> String {
    let mut files: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap() != "SHA256SUMS")
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| {
            format!(
                "{:x}  {}\n",
                Sha256::digest(std::fs::read(&path).unwrap()),
                path.file_name().unwrap().to_str().unwrap()
            )
        })
        .collect()
}

/// Rewrites the set when the `regenerate` variable is 1, then checks the directory holds
/// exactly the served bytes, its README and checksums of every other file.
pub(super) fn replay(directory: &Path, regenerate: &str, served: BTreeMap<String, Vec<u8>>) {
    if std::env::var(regenerate).as_deref() == Ok("1") {
        std::fs::create_dir_all(directory).unwrap();
        for (name, bytes) in &served {
            std::fs::write(directory.join(name), bytes).unwrap();
        }
        std::fs::write(directory.join("SHA256SUMS"), checksums(directory)).unwrap();
    }
    let files: BTreeSet<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected = served
        .keys()
        .cloned()
        .chain(["README.md".into(), "SHA256SUMS".into()])
        .collect();
    assert_eq!(files, expected);
    for (name, bytes) in served {
        assert_eq!(
            std::fs::read(directory.join(&name)).unwrap(),
            bytes,
            "{name}: served bytes"
        );
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        checksums(directory),
        "SHA256SUMS"
    );
}

#[tokio::test]
async fn phone_gpt_live_samples_replay_served_handler_bytes() {
    let (phone, _) = served().await;
    replay(&phone_directory(), REGENERATE, phone);
}

#[tokio::test]
async fn astrocyte_gpt_live_samples_replay_served_usage_pages() {
    let (_, astrocyte) = served().await;
    replay(&astrocyte_directory(), REGENERATE, astrocyte);
}
