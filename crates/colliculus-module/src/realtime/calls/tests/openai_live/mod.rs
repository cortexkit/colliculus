use super::*;
use colliculus_core::realtime::{call_record_id, ForkRecord, OpenaiLiveSetup};
use colliculus_engines::openai_live::MODEL;
use cortexkit_role_media::usage::{ChargeBasis, UsageRecord, UsageStatus};

mod delegation;
mod end;
mod privacy;
mod token;

const BASE: &str = "https://127.0.0.1/v1";
const CALL: &str = "invented-call";

/// Reserve an `openai_live` call the way the token path will, before any
/// vendor session exists.
fn reserve(f: &Fixture) -> Record {
    let admission: AccountForAnswer = serde_json::from_value(json!({
        "admission":{"id":"invented-admission","state":"active"},
        "account":{"provider":"openai","account_id":"invented-account","credential_id":"invented-credential","method":"api_key"},
        "pin":{"id":"invented-pin","generation":1,"affinity_expires_at_ms":120_000,"admission_valid_until_ms":60_000,"lease_valid_until_ms":120_000,"mode":"admit"},
        "reason":{"code":"headroom","decision_id":"invented-decision","policy_version":"1","quota_age_band":"fresh"}
    }))
    .unwrap();
    let mut usage = UsageRecord::new(
        call_record_id("reader", CALL, "openai", MODEL),
        "reader".into(),
        "openai".into(),
        MODEL.into(),
        ChargeBasis::Vendor,
        UsageStatus::Cancelled,
    )
    .with_call_id(CALL.into())
    .with_decision_id("invented-decision".into())
    .with_credential_ref("invented-credential".into());
    usage.started_at_ms = f.calls.now();
    f.calls
        .store
        .begin_openai_live(
            usage,
            admission,
            BASE.into(),
            OpenaiLiveSetup {
                agent_id: "invented-agent".into(),
                purpose: RealtimePurpose::VoiceFront,
                offer_sha256: "ab".repeat(32),
                fork: ForkRecord {
                    fork_id: "invented-fork".into(),
                    target: colliculus_core::context::HeadSession {
                        runner_module: "invented-runner".into(),
                        harness: "invented-harness".into(),
                        session: "invented-session".into(),
                        residence_epoch: 1,
                    },
                },
                hold_id: None,
            },
        )
        .unwrap()
}

fn live_request() -> TokenRequest {
    TokenRequest::new(
        CALL.into(),
        "invented-agent".into(),
        RealtimePurpose::VoiceFront,
        MODEL.into(),
        "invented-decision".into(),
    )
    .with_protocols(vec![CallProtocol::OpenAiLive])
}

fn field(error: &Refusal) -> &str {
    error.detail.members["field"].as_str().unwrap()
}

/// Nothing was minted, admitted, read from the vault or held for a call slot.
fn nothing_spent(f: &Fixture) {
    assert!(f.adapter.lifetimes.lock().unwrap().is_empty());
    assert!(f.peers.admissions.lock().unwrap().is_empty());
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.lane.in_use(), 0);
}

#[tokio::test]
async fn live_call_keeps_every_later_request_on_its_own_path() {
    let f = Fixture::new();
    reserve(&f);
    let token = |request| f.calls.token("reader", request, &f.lane);

    let mut realtime = f.request();
    let error = token(realtime.clone()).await.unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["protocol"], "openai_live");
    assert_eq!(error.detail.members["model"], "gpt-live-transcribe");
    realtime.protocols = Some(vec![CallProtocol::OpenAiLive, CallProtocol::OpenAiRealtime]);
    let error = token(realtime).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "model")
    );

    let mut gemini = live_request();
    gemini.model = colliculus_engines::gemini_live::MODEL.into();
    gemini.protocols = Some(vec![CallProtocol::GeminiLive]);
    let error = token(gemini.clone()).await.unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["protocol"], "openai_live");
    gemini.protocols = Some(vec![CallProtocol::GeminiLive, CallProtocol::OpenAiLive]);
    let error = token(gemini).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "model")
    );

    let mut other_agent = live_request();
    other_agent.agent_id = "other-agent".into();
    let error = token(other_agent).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "agent_id")
    );
    let mut dictation = live_request();
    dictation.purpose = RealtimePurpose::Dictation;
    let error = token(dictation).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "purpose")
    );
    let mut unoffered = live_request();
    unoffered.protocols = None;
    let error = token(unoffered).await.unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["model"], MODEL);
    nothing_spent(&f);
    let record = f
        .calls
        .store
        .openai_live_binding("reader", CALL)
        .unwrap()
        .unwrap();
    assert!(!record.terminal);
    assert!(f
        .calls
        .store
        .call_ended_answer("reader", CALL)
        .unwrap()
        .is_none());

    // A repeat whose offer differs from the recorded one (here: none) ends
    // the call, since there is no renegotiation; later repeats are reused ids.
    for _ in 0..2 {
        assert_eq!(
            token(live_request()).await.unwrap_err().code,
            "call_id_reuse"
        );
    }
    let record = f
        .calls
        .store
        .openai_live_binding("reader", CALL)
        .unwrap()
        .unwrap();
    assert!(record.terminal);
    assert!(f
        .calls
        .store
        .call_ended_answer("reader", CALL)
        .unwrap()
        .is_some());
    assert!(f.adapter.lifetimes.lock().unwrap().is_empty());
    assert!(f.peers.admissions.lock().unwrap().is_empty());
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn live_call_refuses_call_started_relays_and_foreign_end_members() {
    let f = Fixture::new();
    reserve(&f);
    let start = CallStartedRequest::new(
        CALL.into(),
        "invented-opaque-reference".into(),
        "invented-vendor".into(),
    );
    assert_eq!(
        f.calls.started("reader", start).await.unwrap_err().code,
        "token_call_mismatch"
    );
    let tool = ToolCallRequest::new(
        CALL.into(),
        "invented-tool-call".into(),
        WatchTool::new("ask"),
        json!({"question":"What changed?"}),
        10,
    );
    assert_eq!(
        f.calls
            .gemini_tool_call("reader", tool)
            .await
            .unwrap_err()
            .code,
        "unknown_call"
    );
    let report = CallReportRequest::new(CALL.into(), 1, vec![], vec![], vec![]);
    assert_eq!(
        f.calls
            .gemini_call_report("reader", report)
            .unwrap_err()
            .code,
        "unknown_call"
    );

    let error = f
        .calls
        .ended(
            "reader",
            f.end().with_final_report(FinalReport::new(vec![])),
        )
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "final")
    );
    let error = f
        .calls
        .ended("reader", f.end().with_video_ms(VIDEO_MS_MAX + 1))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "video_ms")
    );
    nothing_spent(&f);
    let record = f
        .calls
        .store
        .openai_live_binding("reader", CALL)
        .unwrap()
        .unwrap();
    assert!(!record.terminal);
    assert!(f
        .calls
        .store
        .call_ended_answer("reader", CALL)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn openai_realtime_call_refuses_gpt_live_and_end_members_without_ending() {
    let f = Fixture::new();
    f.attach().await;
    let error = f
        .calls
        .token("reader", live_request(), &f.lane)
        .await
        .unwrap_err();
    assert_eq!(error.code, "call_id_reuse");
    assert_eq!(f.adapter.lifetimes.lock().unwrap().len(), 1);
    for (request, member) in [
        (f.end().with_final_report(FinalReport::new(vec![])), "final"),
        (f.end().with_video_ms(1_000), "video_ms"),
    ] {
        let error = f.calls.ended("reader", request).await.unwrap_err();
        assert_eq!(
            (error.code.as_str(), field(&error)),
            ("invalid_params", member)
        );
        assert!(!f.row().terminal);
        assert!(f
            .calls
            .store
            .call_ended_answer("reader", CALL)
            .unwrap()
            .is_none());
    }
    assert_eq!(
        f.calls.ended("reader", f.end()).await.unwrap().status,
        CallStatus::Ended
    );
}

#[tokio::test]
async fn unknown_call_end_keeps_final_unknown_and_ignores_video_time() {
    let f = Fixture::new();
    let error = f
        .calls
        .ended(
            "reader",
            f.end().with_final_report(FinalReport::new(vec![])),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "unknown_call");
    assert!(f
        .calls
        .store
        .call_ended_answer("reader", CALL)
        .unwrap()
        .is_none());

    let answer = f
        .calls
        .ended("reader", f.end().with_video_ms(120_000))
        .await
        .unwrap();
    assert_eq!(answer, CallEndedAnswer::new(CALL.into(), CallStatus::Ended));
    assert_eq!(
        f.calls.store.call_ended_answer("reader", CALL).unwrap(),
        Some(answer.clone())
    );
    assert_eq!(f.calls.ended("reader", f.end()).await.unwrap(), answer);
    assert_eq!(
        f.calls
            .token("reader", live_request(), &f.lane)
            .await
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    nothing_spent(&f);
}

#[test]
fn end_members_follow_the_recorded_protocol() {
    use super::super::openai_live::check_end_members;
    let report = || CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![]));
    let video = |ms| CallEndedRequest::new(CALL.into()).with_video_ms(ms);
    let live = CallProtocol::OpenAiLive;
    let gemini = CallProtocol::GeminiLive;
    let realtime = CallProtocol::OpenAiRealtime;
    let refused = |protocol: Option<&CallProtocol>, request: &CallEndedRequest| {
        check_end_members(protocol, request).err().map(|error| {
            match error.detail.members.get("field") {
                Some(field) => format!("{}:{}", error.code, field.as_str().unwrap()),
                None => error.code,
            }
        })
    };
    for (protocol, request, expected) in [
        (Some(&live), video(0), None),
        (Some(&live), video(VIDEO_MS_MAX), None),
        (
            Some(&live),
            video(VIDEO_MS_MAX + 1),
            Some("invalid_params:video_ms"),
        ),
        (Some(&live), report(), Some("invalid_params:final")),
        (Some(&realtime), report(), Some("invalid_params:final")),
        (Some(&realtime), video(0), Some("invalid_params:video_ms")),
        (Some(&gemini), video(0), Some("invalid_params:video_ms")),
        (Some(&gemini), report(), None),
        (None, report(), Some("unknown_call")),
        (None, video(VIDEO_MS_MAX + 1), None),
        (Some(&realtime), CallEndedRequest::new(CALL.into()), None),
    ] {
        assert_eq!(
            refused(protocol, &request).as_deref(),
            expected,
            "{protocol:?} {request:?}"
        );
    }
}
