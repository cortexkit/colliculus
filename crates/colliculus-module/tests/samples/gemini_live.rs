//! Gemini Live phone exchanges served by the real handler and call supervisor,
//! and the usage record Astrocyte reads for a Duplex call.

use super::Exchange;
use crate::harness::{
    gemini::{SAMPLE_CONNECT_URL, SAMPLE_INTERACTION, SAMPLE_PASS},
    Harness,
};
use async_trait::async_trait;
use colliculus_core::budget::{Budget, Hold, LimitVerdict, Owner, Unanswered};
use colliculus_module::peers::fake::RunnerReply;
use cortexkit_role_budget::{Period, ReleaseReply, Scope, SpendLimit, Verdict, VerdictRequest};
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    realtime::*,
    usage::{check_usage_record, Measure, Source, Unit, UsageReadAnswer},
};
use cortexkit_role_media_conformance::{
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{Agent, MediaSubject, Principals, Request},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

const PRINCIPAL: &str = "reserved:callosum";
const AGENT: &str = "example-agent";
pub(super) const CALL: &str = "example-gemini-call";
const MODEL: &str = "gemini-live-1";
const DUPLEX: &str = "gemini-live-duplex-1";
const TOKEN_REF: &str = "example-gemini-token-reference";
const READER: &str = "example-usage-reader";
/// The reader of the Astrocyte page, under its real name.
const ASTROCYTE: &str = "reserved:astrocyte";
const FEED: &str = "fixture-gemini-live-duplex-call";
const REGENERATE: &str = "COLLICULUS_REGENERATE_GEMINI_LIVE_SAMPLES";

// This owner only supplies scripted verdicts to the production budget client.
struct ScriptedBudget {
    verdicts: Mutex<VecDeque<Verdict>>,
    requests: Mutex<Vec<VerdictRequest>>,
}

#[async_trait]
impl Owner for ScriptedBudget {
    async fn verdict(
        &self,
        mut request: VerdictRequest,
        hold: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        request.hold_id = hold.map(|hold| hold.id.clone());
        self.requests.lock().unwrap().push(request);
        Ok(LimitVerdict::legacy(
            self.verdicts
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected budget verdict"),
        ))
    }

    async fn release(
        &self,
        _: &Hold,
        _: colliculus_core::budget::ReleaseUse,
    ) -> Result<ReleaseReply, Unanswered> {
        Ok(ReleaseReply::new(true))
    }
}

fn spend_limit() -> (Budget, Arc<ScriptedBudget>) {
    let limit = SpendLimit::new(
        Scope::Overall,
        Period::Day,
        5_000_000_000,
        4_999_900_000,
        2_000_000_000_000,
    );
    let pending = Verdict::Pending {
        limit,
        card_id: "example-card".into(),
    };
    let owner = Arc::new(ScriptedBudget {
        verdicts: Mutex::new(
            [
                Verdict::allow_with_hold("example-gemini-hold", 200_000),
                // For the next minute, and once more when the paid one ends.
                pending.clone(),
                pending,
            ]
            .into(),
        ),
        requests: Mutex::default(),
    });
    (Budget::new(owner.clone()), owner)
}

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-gemini-live-v1")
}

fn astrocyte_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/astrocyte-gemini-live-duplex-v1")
}

fn request() -> TokenRequest {
    request_for(MODEL)
}

fn request_for(model: &str) -> TokenRequest {
    TokenRequest::new(
        CALL.into(),
        AGENT.into(),
        RealtimePurpose::VoiceFront,
        model.into(),
        "example-routing-decision".into(),
    )
    .with_protocols(vec![CallProtocol::GeminiLive])
}

pub(super) async fn subject(budget: Option<Budget>, admission_ttl_ms: u64) -> Harness {
    subject_for(MODEL, READER, budget, admission_ttl_ms).await
}

async fn subject_for(
    model: &str,
    reader: &str,
    budget: Option<Budget>,
    admission_ttl_ms: u64,
) -> Harness {
    let subject = Harness::gemini_samples(budget, Some(FEED)).await.unwrap();
    subject.fixtures.config.write().unwrap().vendor_timeout_s = 1;
    subject
        .configure_engines(vec![Engine::new(
            Kind::Realtime,
            "google".into(),
            model.into(),
            false,
            vec!["audio/pcm".into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    let routing = RecordingRoutingPeer::new();
    routing.set_admission_ttl_ms(admission_ttl_ms);
    subject
        .configure_peers(routing, RecordingVendor::new())
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(reader, vec![Agent::new(AGENT, PRINCIPAL)]))
        .await
        .unwrap();
    subject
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

async fn exchange_as(
    subject: &Harness,
    principal: &str,
    tag: &str,
    method: &str,
    params: Value,
) -> Exchange {
    let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let outcome = subject.handler().await.request_as(principal, &body).await;
    exchange_frame(tag, method, params, outcome)
}

pub(super) async fn exchange(
    subject: &Harness,
    tag: &str,
    method: &str,
    params: Value,
) -> Exchange {
    exchange_as(subject, PRINCIPAL, tag, method, params).await
}

pub(super) fn result(sample: &Exchange) -> Value {
    assert!(
        sample.frame == "response",
        "{}: expected response, got refusal code {} ({})",
        sample.tag,
        sample.answer["code"],
        sample.answer["message"]
    );
    sample.answer["result"].clone()
}

async fn mint(subject: &Harness, tag: &str) -> (Exchange, TokenAnswer) {
    mint_for(subject, tag, MODEL).await
}

async fn mint_for(subject: &Harness, tag: &str, model: &str) -> (Exchange, TokenAnswer) {
    let sample = exchange(
        subject,
        tag,
        "realtime.token",
        serde_json::to_value(request_for(model)).unwrap(),
    )
    .await;
    let token: TokenAnswer = serde_json::from_value(result(&sample)).unwrap();
    token.validate().unwrap();
    (sample, token)
}

async fn attach(subject: &Harness, token: &TokenAnswer, tag: &str) -> Exchange {
    let interaction = token.interaction_id.as_deref().unwrap();
    let sample = exchange(
        subject,
        tag,
        "realtime.call_started",
        json!({"call_id":CALL,"token_ref":token.token_ref,"vendor_session_id":interaction}),
    )
    .await;
    let started: CallStartedAnswer = serde_json::from_value(result(&sample)).unwrap();
    assert_eq!(started.call_id, CALL);
    assert_eq!(started.vendor_session_id, interaction);
    sample
}

pub(super) async fn attach_setup(subject: &Harness) -> TokenAnswer {
    let (_, token) = mint(subject, "attach_mint_setup").await;
    attach(subject, &token, "attach_start_setup").await;
    token
}

async fn tool(
    subject: &Harness,
    tag: &str,
    id: &str,
    name: &str,
    arguments: Value,
    elapsed_ms: u64,
) -> Exchange {
    let request = ToolCallRequest::new(
        CALL.into(),
        id.into(),
        WatchTool::new(name),
        arguments,
        elapsed_ms,
    );
    let sample = exchange(
        subject,
        tag,
        "realtime.tool_call",
        serde_json::to_value(request).unwrap(),
    )
    .await;
    let answer: ToolCallAnswer = serde_json::from_value(result(&sample)).unwrap();
    answer.validate().unwrap();
    sample
}

fn report_body(
    seq: u64,
    usage: Vec<Value>,
    transcript: Vec<TranscriptLine>,
    said: Vec<String>,
) -> Value {
    json!({"seq":seq,"usage":usage,"transcript":transcript,"said":said})
}

pub(super) fn report(
    seq: u64,
    usage: Vec<Value>,
    transcript: Vec<TranscriptLine>,
    said: Vec<String>,
) -> Value {
    let mut body = report_body(seq, usage, transcript, said);
    body["call_id"] = json!(CALL);
    body
}

pub(super) async fn call_report(subject: &Harness, tag: &str, params: Value) -> Exchange {
    let sample = exchange(subject, tag, "realtime.call_report", params).await;
    let answer: CallReportAnswer = serde_json::from_value(result(&sample)).unwrap();
    assert_eq!(answer.acked_seq, sample.request["params"]["seq"]);
    sample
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

async fn initial_watch(subject: &Harness, tag: &str, event_type: WatchType) -> Exchange {
    subject.open_watch(PRINCIPAL, CALL).await.unwrap();
    let watches = subject.fixtures.live.watches.lock().unwrap();
    let watch = watches.get(&(PRINCIPAL.into(), CALL.into())).unwrap();
    assert_eq!(watch.initial.event_type, event_type);
    watch_sample(tag, watch.initial.clone())
}

async fn assert_incomplete(subject: &Harness, expected: bool) {
    let page = subject
        .call_as(READER, Request::new("usage.read", json!({"limit":100})))
        .await
        .unwrap();
    let records: Vec<_> = page["result"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["record"]["call_id"] == CALL)
        .collect();
    assert_eq!(records.len(), 1);
    let incomplete = records[0]["record"]
        .get("incomplete")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    assert_eq!(incomplete, expected);
}

pub(super) fn enable_handoff(subject: &Harness) {
    use cortexkit_role_llm_runner::{
        capabilities,
        describe::{Major, RoleDescribe},
        fork_answer::FramingPlacement,
        PROVIDES, REQUIRED_OPS,
    };

    // This is the same capable runner shape used by the hand-off tests. Keeping
    // related groups together also satisfies discovery's cross-group checks.
    let groups = vec![
        "fork_answer",
        "fork_effort",
        "fork_tools",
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
    ];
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
        RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "example-runner")
            .with_capabilities(groups.into_iter().map(str::to_owned).collect())
            .with_session_capabilities_from("admission")
            .with_fork_tools([("anthropic-messages".into(), FramingPlacement::System)].into())
            .with_delivery_order_modes(vec!["steer".into(), "idle_start".into()])
            .with_fork_idle_s(120);
    subject.fixtures.runner.script(
        "role.describe",
        vec![RunnerReply::Answer(json!(description))],
    );
}

async fn token_samples(ids: &mut Vec<(String, String)>) -> Vec<Exchange> {
    let subject = subject(None, 60_000).await;
    let (token_sample, token) = mint(&subject, "token_ok").await;
    assert_eq!(token.token, SAMPLE_PASS);
    assert_eq!(token.connect_url.as_deref(), Some(SAMPLE_CONNECT_URL));
    assert_eq!(token.interaction_id.as_deref(), Some(SAMPLE_INTERACTION));
    assert_eq!(token.protocol, CallProtocol::GeminiLive);
    ids.push((token.token_ref.clone(), TOKEN_REF.into()));
    let started = attach(&subject, &token, "call_started_ok").await;
    subject.shutdown().await.unwrap();

    let subject = self::subject(None, 60_000).await;
    let told = exchange(
        &subject,
        "token_languages_ok",
        "realtime.token",
        serde_json::to_value(request().with_languages(vec!["tr".into()])).unwrap(),
    )
    .await;
    let token: TokenAnswer = serde_json::from_value(result(&told)).unwrap();
    ids.push((token.token_ref, TOKEN_REF.into()));
    subject.shutdown().await.unwrap();
    vec![token_sample, started, told]
}

async fn token_refusals() -> Vec<Exchange> {
    let unsupported = subject(None, 60_000).await;
    let mut refused = request();
    refused.protocols = Some(vec![CallProtocol::OpenAiLive]);
    let protocol = exchange(
        &unsupported,
        "token_protocol_unsupported",
        "realtime.token",
        serde_json::to_value(refused).unwrap(),
    )
    .await;
    assert_eq!(protocol.frame, "error");
    assert_eq!(protocol.answer["code"], "protocol_unsupported");
    // Leaving out `protocols` offers none, so nothing is created either.
    let mut omitted = request();
    omitted.protocols = None;
    let omitted = exchange(
        &unsupported,
        "token_protocols_omitted",
        "realtime.token",
        serde_json::to_value(omitted).unwrap(),
    )
    .await;
    assert_eq!(omitted.frame, "error");
    assert_eq!(omitted.answer["code"], "protocol_unsupported");
    assert!(omitted.request["params"].get("protocols").is_none());
    unsupported.shutdown().await.unwrap();

    let lapsed = subject(None, 1_000).await;
    mint(&lapsed, "lapsed_setup").await;
    lapsed.advance_clock(1_000).await.unwrap();
    let admission = exchange(
        &lapsed,
        "token_admission_lapsed",
        "realtime.token",
        serde_json::to_value(request()).unwrap(),
    )
    .await;
    assert_eq!(admission.frame, "error");
    assert_eq!(admission.answer["code"], "call_id_reuse");
    lapsed.shutdown().await.unwrap();
    vec![protocol, omitted, admission]
}

async fn answered_tool() -> Exchange {
    let subject = subject(None, 60_000).await;
    attach_setup(&subject).await;
    subject.fixtures.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Answer(
            json!({"answer":"The release is ready.","finish":"end_turn","usage":{"steps":0,"unreported_steps":0}}),
        )],
    );
    let sample = tool(
        &subject,
        "tool_call_ask_answered",
        "ask-answered",
        "ask",
        json!({"question":"Is the release ready?"}),
        0,
    )
    .await;
    assert_eq!(
        result(&sample),
        json!({"result":"The release is ready.","is_error":false})
    );
    subject.shutdown().await.unwrap();
    sample
}

async fn fixed_tool_facts() -> Vec<Exchange> {
    let subject = subject(None, 60_000).await;
    attach_setup(&subject).await;
    let ask = tool(
        &subject,
        "tool_call_ask_timeout",
        "ask-timeout",
        "ask",
        json!({"question":"What changed?"}),
        15_000,
    )
    .await;
    assert_eq!(
        result(&ask),
        json!({"result":ASK_TIMEOUT_RESULT,"is_error":true})
    );
    let handoff_timeout = tool(
        &subject,
        "tool_call_hand_off_timeout",
        "hand-off-timeout",
        "hand_off",
        json!({}),
        15_000,
    )
    .await;
    assert_eq!(
        result(&handoff_timeout),
        json!({"result":HAND_OFF_TIMEOUT_RESULT,"is_error":true})
    );
    let unknown = tool(
        &subject,
        "tool_call_unknown",
        "unknown-tool",
        "invented_tool",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&unknown),
        json!({"result":"could not do that","is_error":true})
    );
    let empty = tool(
        &subject,
        "tool_call_hand_off_empty",
        "hand-off-empty",
        "hand_off",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&empty),
        json!({"result":HAND_OFF_EMPTY_RESULT,"is_error":false})
    );
    subject.shutdown().await.unwrap();
    vec![ask, handoff_timeout, unknown, empty]
}

async fn report_and_delivery_failure() -> Vec<Exchange> {
    let subject = subject(None, 60_000).await;
    attach_setup(&subject).await;
    let acknowledgement = call_report(
        &subject,
        "call_report_ack",
        report(
            1,
            vec![],
            vec![TranscriptLine::new(
                "line-1".into(),
                TranscriptSpeaker::Person,
                "Please prepare the release.".into(),
            )],
            vec![],
        ),
    )
    .await;
    let failed = tool(
        &subject,
        "tool_call_hand_off_delivery_failed",
        "hand-off-failed",
        "hand_off",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&failed),
        json!({"result":"Delivery failed.","is_error":true})
    );
    subject.shutdown().await.unwrap();
    vec![acknowledgement, failed]
}

pub(super) fn completed_report(seq: u64) -> Value {
    report_body(
        seq,
        vec![json!({
            "interaction_id":SAMPLE_INTERACTION,
            "event_type":"interaction.completed",
            "usage":{
                "total_input_tokens":15,
                "input_tokens_by_modality":[
                    {"modality":"text","tokens":7},
                    {"modality":"audio","tokens":8}
                ],
                "total_output_tokens":3,
                "output_tokens_by_modality":[{"modality":"audio","tokens":3}],
                "total_thought_tokens":2
            }
        })],
        vec![],
        vec![],
    )
}

async fn say_and_final_samples() -> Vec<Exchange> {
    let subject = subject(None, 60_000).await;
    enable_handoff(&subject);
    attach_setup(&subject).await;
    call_report(
        &subject,
        "say_report_setup",
        report(
            1,
            vec![],
            vec![TranscriptLine::new(
                "line-1".into(),
                TranscriptSpeaker::Person,
                "Please prepare the release.".into(),
            )],
            vec![],
        ),
    )
    .await;
    subject.fixtures.runner.script(
        "session.send",
        vec![RunnerReply::Answer(
            json!({"state":"pending","run_id":"example-run"}),
        )],
    );
    let passed = tool(
        &subject,
        "tool_call_hand_off_passed",
        "hand-off-passed",
        "hand_off",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&passed),
        json!({"result":"Passed on. The answer will be read out on this call when it comes.","is_error":false})
    );
    let send_id = sent(&subject);

    let _ = subject
        .handler()
        .await
        .with_test_orchestrator("example-orchestrator");
    let reply = exchange_as(
        &subject,
        "reserved:example-orchestrator",
        "voice_reply_setup",
        "voice_front.reply",
        json!({
            "agent_id":AGENT,"session":"invented-head","send_id":send_id,
            "mid":"example-message","call_key":"example-reply",
            "text":"The release is ready.","has_media":false,"level":"chat"
        }),
    )
    .await;
    assert_eq!(result(&reply), json!({"outcome":"accepted"}));

    subject.open_watch(PRINCIPAL, CALL).await.unwrap();
    let events = subject.poll_watch(PRINCIPAL, CALL).await.unwrap();
    let say = events
        .into_iter()
        .map(|event| serde_json::from_value::<WatchEvent>(event).unwrap())
        .find(|event| event.event_type == WatchType::Say)
        .expect("the real reply path pushed say");
    assert!(say
        .text
        .as_deref()
        .is_some_and(|text| text.ends_with("tell them now]\nThe release is ready.")));
    let say = watch_sample("watch_say", say);

    let final_request =
        CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![
            serde_json::from_value(completed_report(2)).unwrap(),
        ]));
    let ended = exchange(
        &subject,
        "call_ended_final",
        "realtime.call_ended",
        serde_json::to_value(final_request).unwrap(),
    )
    .await;
    let answer: CallEndedAnswer = serde_json::from_value(result(&ended)).unwrap();
    assert_eq!(answer.status, CallStatus::Ended);
    assert!(answer.failure.is_none());
    assert_incomplete(&subject, false).await;
    let ended_watch = initial_watch(&subject, "watch_ended", WatchType::Ended).await;
    subject.shutdown().await.unwrap();
    vec![passed, say, ended, ended_watch]
}

/// The seconds of a recorded test call: 19 without and 69 with the camera on.
/// The token counts are invented in the recorded shape.
fn duplex_final() -> CallEndedRequest {
    let usage = json!({
        "interaction_id":SAMPLE_INTERACTION,
        "event_type":"interaction.completed",
        "usage":{
            "total_audio_seconds":19,
            "total_audio_video_seconds":69,
            "total_tokens":4031,
            "total_input_tokens":3865,
            "input_tokens_by_modality":[
                {"modality":"text","tokens":1200},
                {"modality":"audio","tokens":1665},
                {"modality":"video","tokens":1000}
            ],
            "total_cached_tokens":806,
            "cached_tokens_by_modality":[
                {"modality":"text","tokens":500},
                {"modality":"audio","tokens":306}
            ],
            "total_output_tokens":48,
            "output_tokens_by_modality":[
                {"modality":"text","tokens":8},
                {"modality":"audio","tokens":40}
            ],
            "total_thought_tokens":118
        }
    });
    CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![
        CallReportBody::new(2, vec![usage], vec![], vec![]),
    ]))
}

fn sent(subject: &Harness) -> String {
    subject
        .fixtures
        .runner
        .calls()
        .into_iter()
        .find(|call| call.method == "session.send")
        .unwrap()
        .params["send_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// A Duplex call: the answer waits for `check_replies` and never comes as `say`.
async fn duplex_samples(ids: &mut Vec<(String, String)>) -> Vec<Exchange> {
    let subject = subject_for(DUPLEX, READER, None, 120_000).await;
    enable_handoff(&subject);
    let (token_sample, token) = mint_for(&subject, "duplex_token_ok", DUPLEX).await;
    assert_eq!(token.model, DUPLEX);
    assert_eq!(token.protocol, CallProtocol::GeminiLive);
    ids.push((token.token_ref.clone(), TOKEN_REF.into()));
    attach(&subject, &token, "duplex_start_setup").await;
    subject.open_watch(PRINCIPAL, CALL).await.unwrap();
    let line = TranscriptLine::new(
        "line-1".into(),
        TranscriptSpeaker::Person,
        "Please prepare the release.".into(),
    );
    call_report(
        &subject,
        "duplex_report_setup",
        report(1, vec![], vec![line], vec![]),
    )
    .await;
    subject.fixtures.runner.script(
        "session.send",
        vec![RunnerReply::Answer(
            json!({"state":"pending","run_id":"example-run"}),
        )],
    );
    let passed = tool(
        &subject,
        "duplex_tool_call_hand_off_passed",
        "hand-off-passed",
        "hand_off",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&passed),
        json!({"result":"Passed on. The person can ask for the answer at any time, and it will also be in the chat.","is_error":false})
    );
    let waiting = tool(
        &subject,
        "duplex_tool_call_check_replies_no_answer",
        "check-replies-1",
        "check_replies",
        json!({}),
        0,
    )
    .await;
    assert_eq!(
        result(&waiting),
        json!({"result":"No answer yet.","is_error":false})
    );

    let _ = subject
        .handler()
        .await
        .with_test_orchestrator("example-orchestrator");
    let reply = exchange_as(
        &subject,
        "reserved:example-orchestrator",
        "duplex_voice_reply_setup",
        "voice_front.reply",
        json!({
            "agent_id":AGENT,"session":"invented-head","send_id":sent(&subject),
            "mid":"example-message","call_key":"example-reply",
            "text":"The release is ready.","has_media":false,"level":"chat"
        }),
    )
    .await;
    assert_eq!(result(&reply), json!({"outcome":"accepted"}));
    let answered = tool(
        &subject,
        "duplex_tool_call_check_replies_answered",
        "check-replies-2",
        "check_replies",
        json!({}),
        0,
    )
    .await;
    assert!(result(&answered)["result"]
        .as_str()
        .unwrap()
        .ends_with("tell them now]\nThe release is ready."));

    // As long as the seconds in the vendor's total.
    subject.advance_clock(88_000).await.unwrap();
    let ended = exchange(
        &subject,
        "duplex_call_ended_final",
        "realtime.call_ended",
        serde_json::to_value(duplex_final()).unwrap(),
    )
    .await;
    let answer: CallEndedAnswer = serde_json::from_value(result(&ended)).unwrap();
    assert_eq!(answer.status, CallStatus::Ended);
    assert_incomplete(&subject, false).await;
    let events = subject.poll_watch(PRINCIPAL, CALL).await.unwrap();
    assert!(!events.is_empty());
    assert!(events.iter().all(|event| event["type"] != "say"));
    subject.shutdown().await.unwrap();
    vec![token_sample, passed, waiting, answered, ended]
}

/// The `usage.read` reply Astrocyte gets after a Duplex call of a paired phone.
async fn duplex_usage_page() -> Vec<u8> {
    let subject = subject_for(DUPLEX, ASTROCYTE, None, 120_000).await;
    let handler = subject.handler().await;
    let scope = super::phone_scope("example-phone-pairing");
    let call = |method: &'static str, params: Value| {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let (handler, scope) = (&handler, &scope);
        async move {
            let outcome = handler
                .request_as_scoped(PRINCIPAL, Some(scope), &body)
                .await;
            result(&exchange_frame(method, method, params, outcome))
        }
    };
    let token = call(
        "realtime.token",
        serde_json::to_value(request_for(DUPLEX)).unwrap(),
    )
    .await;
    call(
        "realtime.call_started",
        json!({"call_id":CALL,"token_ref":token["token_ref"],"vendor_session_id":SAMPLE_INTERACTION}),
    )
    .await;
    subject.advance_clock(88_000).await.unwrap();
    call(
        "realtime.call_ended",
        serde_json::to_value(duplex_final()).unwrap(),
    )
    .await;
    let read = br#"{"method":"usage.read","params":{"after_seq":0,"limit":10}}"#;
    let subc_client_rs::HandlerOutcome::Response(bytes) = handler.request_as(ASTROCYTE, read).await
    else {
        panic!("usage.read refused")
    };
    let page: Value = serde_json::from_slice(&bytes).unwrap();
    let page: UsageReadAnswer = serde_json::from_value(page["result"].clone()).unwrap();
    let [entry] = page.entries.as_slice() else {
        panic!("one Duplex call writes exactly one usage record")
    };
    let record = entry.record.clone().unwrap();
    check_usage_record(&record).unwrap();
    assert_eq!(record.model, DUPLEX);
    assert!(!record.incomplete);
    let caller = record.caller.unwrap();
    assert_eq!(caller.purpose.as_ref().unwrap().as_str(), "voice_call");
    assert_eq!(caller.device.unwrap().class, "phone");
    let measured: Vec<_> = record
        .measurements
        .iter()
        .map(|m| {
            assert_eq!(m.measure, Measure::Billed);
            assert_eq!(m.source, Source::VendorReply);
            (m.role.as_str(), m.unit.clone(), m.quantity.as_str())
        })
        .collect();
    assert_eq!(
        measured,
        [
            ("input_audio", Unit::Second, "88"),
            ("input_video", Unit::Second, "69"),
            ("input", Unit::Token, "700"),
            ("output", Unit::Token, "8"),
            ("reasoning", Unit::Token, "118"),
            ("cache_read", Unit::Token, "500"),
        ]
    );
    subject.shutdown().await.unwrap();
    bytes
}

async fn incomplete_end() -> Exchange {
    let subject = subject(None, 60_000).await;
    attach_setup(&subject).await;
    let delta = report_body(
        1,
        vec![json!({
            "event_type":"usage_update",
            "usage":{
                "total_input_tokens":7,
                "input_tokens_by_modality":[{"modality":"text","tokens":7}]
            }
        })],
        vec![],
        vec![],
    );
    let request = CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![
        serde_json::from_value(delta).unwrap(),
    ]));
    let ended = exchange(
        &subject,
        "call_ended_incomplete",
        "realtime.call_ended",
        serde_json::to_value(request).unwrap(),
    )
    .await;
    let answer: CallEndedAnswer = serde_json::from_value(result(&ended)).unwrap();
    assert_eq!(answer.status, CallStatus::Ended);
    assert_incomplete(&subject, true).await;
    subject.shutdown().await.unwrap();
    ended
}

async fn spend_limit_ended() -> Exchange {
    let (budget, owner) = spend_limit();
    let subject = subject(Some(budget), 120_000).await;
    attach_setup(&subject).await;
    subject.open_watch(PRINCIPAL, CALL).await.unwrap();
    subject.advance_clock(30_000).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while owner.requests.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the next minute is asked for 30 seconds early");
    subject.advance_clock(30_000).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if owner.requests.lock().unwrap().len() >= 3 {
                let events = subject.poll_watch(PRINCIPAL, CALL).await.unwrap();
                if let Some(event) = events
                    .into_iter()
                    .map(|event| serde_json::from_value::<WatchEvent>(event).unwrap())
                    .find(|event| event.event_type == WatchType::Ended)
                {
                    break event;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the scripted extension refusal ended the call");
    assert_eq!(
        ended.failure.as_ref().map(|failure| failure.code.as_str()),
        Some("spend_limit_reached")
    );
    assert_eq!(owner.requests.lock().unwrap().len(), 3);
    let sample = watch_sample("watch_ended_spend_limit_reached", ended);
    subject.shutdown().await.unwrap();
    sample
}

fn normalize(value: &mut Value, replacements: &[(String, String)]) {
    match value {
        Value::String(actual) => {
            if let Some((_, placeholder)) = replacements.iter().find(|(served, _)| served == actual)
            {
                actual.clone_from(placeholder);
            }
        }
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| normalize(value, replacements)),
        Value::Object(values) => values
            .values_mut()
            .for_each(|value| normalize(value, replacements)),
        _ => {}
    }
}

fn check_no_secret_bytes(name: &str, bytes: &[u8]) {
    fn visit(value: &Value) {
        match value {
            Value::String(text) => assert!(
                !(text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit())),
                "sample contains a revoke-shaped secret"
            ),
            Value::Array(values) => values.iter().for_each(visit),
            Value::Object(values) => values.values().for_each(visit),
            _ => {}
        }
    }
    let value: Value = serde_json::from_slice(bytes).unwrap();
    visit(&value);
    let token: Option<&Value> = value["answer"]["result"].get("token");
    if let Some(token) = token {
        assert!([
            "token_ok.json",
            "token_languages_ok.json",
            "duplex_token_ok.json"
        ]
        .contains(&name));
        assert_eq!(token, SAMPLE_PASS);
    }
    if name.ends_with("token_ok.json") {
        assert_eq!(value["answer"]["result"]["connect_url"], SAMPLE_CONNECT_URL);
        assert_eq!(value["answer"]["result"]["token_ref"], TOKEN_REF);
    }
}

async fn served() -> BTreeMap<String, Vec<u8>> {
    let mut replacements = Vec::new();
    let mut exchanges = token_samples(&mut replacements).await;
    exchanges.extend(token_refusals().await);
    exchanges.push(answered_tool().await);
    exchanges.extend(fixed_tool_facts().await);
    exchanges.extend(report_and_delivery_failure().await);
    exchanges.extend(say_and_final_samples().await);
    exchanges.push(incomplete_end().await);
    exchanges.push(spend_limit_ended().await);
    exchanges.extend(duplex_samples(&mut replacements).await);

    let served: BTreeMap<_, _> = exchanges
        .into_iter()
        .map(|mut sample| {
            normalize(&mut sample.request, &replacements);
            normalize(&mut sample.answer, &replacements);
            let name = format!("{}.json", sample.tag);
            let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
            bytes.push(b'\n');
            (name, bytes)
        })
        .collect();
    for (actual, _) in &replacements {
        for (name, bytes) in &served {
            assert!(
                !String::from_utf8_lossy(bytes).contains(actual),
                "{name}: volatile token reference survived canonicalization"
            );
        }
    }
    let expected: BTreeSet<_> = [
        "call_ended_final.json",
        "call_ended_incomplete.json",
        "call_report_ack.json",
        "call_started_ok.json",
        "duplex_call_ended_final.json",
        "duplex_token_ok.json",
        "duplex_tool_call_check_replies_answered.json",
        "duplex_tool_call_check_replies_no_answer.json",
        "duplex_tool_call_hand_off_passed.json",
        "token_admission_lapsed.json",
        "token_languages_ok.json",
        "token_ok.json",
        "token_protocol_unsupported.json",
        "token_protocols_omitted.json",
        "tool_call_ask_answered.json",
        "tool_call_ask_timeout.json",
        "tool_call_hand_off_delivery_failed.json",
        "tool_call_hand_off_empty.json",
        "tool_call_hand_off_passed.json",
        "tool_call_hand_off_timeout.json",
        "tool_call_unknown.json",
        "watch_ended.json",
        "watch_ended_spend_limit_reached.json",
        "watch_say.json",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(served.keys().cloned().collect::<BTreeSet<_>>(), expected);
    for (name, bytes) in &served {
        check_no_secret_bytes(name, bytes);
    }
    served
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

#[tokio::test]
async fn phone_gemini_live_samples_replay_served_handler_bytes() {
    replay(&directory(), served().await);
}

#[tokio::test]
async fn astrocyte_gemini_live_duplex_sample_replays_the_served_usage_page() {
    let page = duplex_usage_page().await;
    let served = [("call_with_camera.json".into(), page)].into();
    replay(&astrocyte_directory(), served);
}

/// Rewrites the set when regenerating, then checks the directory holds
/// exactly the served bytes, its README and checksums of every other file.
fn replay(directory: &Path, served: BTreeMap<String, Vec<u8>>) {
    if std::env::var(REGENERATE).as_deref() == Ok("1") {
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
            "{name}: served exchange bytes"
        );
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        checksums(directory),
        "SHA256SUMS"
    );
}
