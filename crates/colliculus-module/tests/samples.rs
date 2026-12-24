use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::usage::{
    check_usage_record, UsageReadAnswer, UsageReadRequest, UsageRecord, UsageStatus,
};
use cortexkit_role_media::{bias::*, errors::Refusal, jobs::*, objects::*, realtime::*};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[cfg(feature = "test-fakes")]
#[path = "samples/call_card.rs"]
mod call_card;
#[cfg(feature = "test-fakes")]
#[path = "samples/gemini_live.rs"]
mod gemini_live;
#[cfg(feature = "test-fakes")]
#[path = "samples/gpt_live.rs"]
mod gpt_live;
#[cfg(feature = "test-fakes")]
mod harness;
#[cfg(feature = "test-fakes")]
#[path = "samples/served.rs"]
mod served;
#[cfg(feature = "test-fakes")]
#[path = "samples/voice_message.rs"]
mod voice_message;

#[cfg(feature = "test-fakes")]
fn phone_scope(pairing_id: &str) -> subc_protocol::scope::ScopeStamp {
    use subc_protocol::{
        scope::{
            FederatedAttributes, FederatedPeerClass, RemoteClaim, ScopeAttributes, ScopeKind,
            ScopeStamp,
        },
        Principal,
    };
    let facts = FederatedAttributes::new(
        FederatedPeerClass::Phone,
        "a".repeat(32),
        pairing_id.into(),
        "Example Phone".into(),
    )
    .with_remote_claim(Some(RemoteClaim::agent("not-the-stated-agent")));
    ScopeStamp::new(
        Principal::Reserved {
            module_id: "callosum".into(),
        },
        "example-relay",
        1,
        ScopeKind::Federated,
    )
    .with_attributes(ScopeAttributes::new().with_federated(Some(facts)))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    tag: String,
    request: Value,
    frame: String,
    answer: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    method: String,
    params: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FramedCall {
    head: Call,
    payload_b64: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppendHead {
    upload_id: String,
    offset: u64,
}

fn decode<T: DeserializeOwned + Serialize>(value: &Value) -> T {
    let decoded: T = serde_json::from_value(value.clone()).expect("contract shape");
    // A successful deserialize alone can silently discard fields in an answer.
    assert_eq!(serde_json::to_value(&decoded).unwrap(), *value);
    decoded
}

fn check_attributed_phone_usage(params: &Value, answer: &Value) -> UsageRecord {
    let _: UsageReadRequest = decode(params);
    let page: UsageReadAnswer = decode(answer);
    let [entry] = page.entries.as_slice() else {
        panic!("the sample must contain exactly one usage record")
    };
    let record = entry.record.clone().unwrap();
    check_usage_record(&record).unwrap();
    assert_eq!(record.principal, "reserved:callosum");
    let caller = record.caller.as_ref().unwrap();
    assert_eq!(caller.agent_id.as_deref(), Some("example-agent"));
    assert_eq!(caller.device.as_ref().unwrap().class, "phone");
    record
}

#[test]
fn phone_dictation_samples_match_the_contract() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-dictation-v1");
    let mut exchanges = BTreeMap::new();
    let mut files = BTreeSet::new();
    for entry in std::fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        assert!(path.is_file());
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if name != "SHA256SUMS" {
            assert!(files.insert(name));
        }
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let exchange: Exchange = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(path.file_stem().unwrap().to_str().unwrap(), exchange.tag);
        assert!(exchanges.insert(exchange.tag.clone(), exchange).is_none());
    }
    assert_eq!(
        exchanges.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "call_ended_ok",
            "call_started_call_id_reuse",
            "call_started_ok",
            "call_started_token_call_mismatch",
            "call_started_vendor_call_mismatch",
            "token_call_id_reuse",
            "token_ok",
            "token_privacy_local_only",
            "token_realtime_lane_full",
            "token_unknown_agent",
            "token_unsupported",
            "token_vendor_unavailable",
            "usage_read_with_caller",
            "watch_ended",
            "watch_started",
        ]
    );
    for exchange in exchanges.values() {
        let call: Call = serde_json::from_value(exchange.request.clone()).unwrap();
        let answer = match exchange.frame.as_str() {
            "response" => {
                let body = exchange
                    .answer
                    .as_object()
                    .expect("response body is an object");
                assert_eq!(body.len(), 1);
                body.get("result").expect("response has result")
            }
            "error" => {
                assert!(exchange.answer.get("result").is_none());
                let refusal: Refusal = decode(&exchange.answer);
                let prefix = if call.method == "realtime.token" {
                    "token_"
                } else {
                    "call_started_"
                };
                assert_eq!(
                    exchange.tag.strip_prefix(prefix),
                    Some(refusal.code.as_str())
                );
                &exchange.answer
            }
            "stream_data" => {
                assert_eq!(call.method, "realtime.watch");
                &exchange.answer
            }
            other => panic!("unknown frame {other}"),
        };
        match call.method.as_str() {
            "realtime.token" => {
                let request: TokenRequest = decode(&call.params);
                if exchange.frame == "response" {
                    assert_eq!(exchange.tag, "token_ok");
                    assert_eq!(request.purpose, RealtimePurpose::Dictation);
                    let token: TokenAnswer = decode(answer);
                    assert_eq!(token.provider, "openai");
                    assert_eq!(token.model, request.model);
                    assert_eq!(
                        token.connect_url.as_deref(),
                        Some("https://api.openai.com/v1/realtime/calls")
                    );
                } else {
                    assert_eq!(exchange.frame, "error");
                }
            }
            "realtime.call_started" => {
                let request: CallStartedRequest = decode(&call.params);
                if exchange.frame == "response" {
                    assert_eq!(exchange.tag, "call_started_ok");
                    let started: CallStartedAnswer = decode(answer);
                    assert_eq!(started.call_id, request.call_id);
                    assert_eq!(started.vendor_session_id, request.vendor_session_id);
                } else {
                    assert_eq!(exchange.frame, "error");
                }
            }
            "realtime.call_ended" => {
                assert_eq!(exchange.frame, "response");
                let request: CallEndedRequest = decode(&call.params);
                let ended: CallEndedAnswer = decode(answer);
                assert_eq!(ended.call_id, request.call_id);
                assert_eq!(ended.status, CallStatus::Ended);
            }
            "realtime.watch" => {
                assert_eq!(exchange.frame, "stream_data");
                let request: WatchRequest = decode(&call.params);
                let event: WatchEvent = decode(answer);
                check_watch_event(&event).unwrap();
                assert_eq!(event.call_id, request.call_id);
                assert_eq!(exchange.tag, format!("watch_{}", event.event_type.as_str()));
                assert_eq!(
                    event.tool.is_some(),
                    event.event_type == WatchType::ToolCall
                );
            }
            "usage.read" => {
                assert_eq!(exchange.frame, "response");
                let record = check_attributed_phone_usage(&call.params, answer);
                assert_eq!(record.call_id.as_deref(), Some("example-phone-call"));
                assert_eq!(record.status, UsageStatus::Ended);
            }
            other => panic!("unexpected method {other}"),
        }
    }
    let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    let mut listed = BTreeSet::new();
    for line in sums.lines() {
        let (hash, file) = line.split_once("  ").expect("sha256sum format");
        assert!(files.contains(file), "unrecognized checksum file {file}");
        assert!(
            listed.insert(file.to_owned()),
            "duplicate checksum file {file}"
        );
        assert_eq!(
            hash,
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(directory.join(file)).unwrap())
            )
        );
    }
    assert_eq!(
        listed, files,
        "checksums cover every file except SHA256SUMS itself"
    );
}

#[test]
fn phone_voice_message_samples_match_the_contract() {
    check_voice_message_sample_contract(
        "phone-voice-message",
        &[
            "context_full",
            "context_unchanged",
            "result_done",
            "result_done_bias",
            "result_job_not_done",
            "status_done",
            "status_failed",
            "status_queued",
            "status_running",
            "submit_accepted",
            "submit_input_too_large",
            "submit_missing_decision",
            "submit_ok_agent",
            "submit_privacy_local_only",
            "submit_routing_refused",
            "upload_append_framed",
            "upload_append_json",
            "upload_begin",
            "upload_commit",
            "upload_status",
            "usage_read_with_caller",
        ],
        None,
    );
}

#[test]
fn desktop_voice_message_samples_match_the_contract() {
    check_voice_message_sample_contract(
        "desktop-voice-message",
        &[
            "context_full",
            "context_refused_plain_direct",
            "result_done_bias",
            "result_job_not_done",
            "result_no_speech",
            "status_done",
            "status_failed",
            "status_queued",
            "status_running",
            "submit_accepted",
            "submit_input_too_large",
            "submit_missing_decision",
            "submit_privacy_local_only",
            "submit_routing_refused",
            "upload_append_framed",
            "upload_append_json",
            "upload_begin",
            "upload_commit",
            "upload_status",
        ],
        Some("example-agent"),
    );
}

fn check_voice_message_sample_contract(set: &str, expected: &[&str], accepted_agent: Option<&str>) {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../samples")
        .join(set);
    let mut exchanges = BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let mut exchange: Exchange = serde_json::from_slice(&std::fs::read(&path).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        assert_eq!(path.file_stem().unwrap().to_str().unwrap(), exchange.tag);
        // The file holds the frame body as sent; the checks below read the
        // answer inside a response's envelope, and a refusal as it stands.
        match exchange.frame.as_str() {
            "response" => {
                let Value::Object(mut body) = exchange.answer.take() else {
                    panic!("{}: a response body is an object", exchange.tag)
                };
                exchange.answer = body
                    .remove("result")
                    .unwrap_or_else(|| panic!("{}: response lacks result", exchange.tag));
                assert!(body.is_empty(), "{}: envelope has extra keys", exchange.tag);
            }
            "error" => assert!(
                exchange.answer.get("result").is_none() && exchange.answer.get("code").is_some(),
                "{}: an error body is the bare refusal",
                exchange.tag
            ),
            other => panic!("{}: unknown frame {other}", exchange.tag),
        }
        assert!(exchanges.insert(exchange.tag.clone(), exchange).is_none());
    }
    assert_eq!(
        exchanges.keys().map(String::as_str).collect::<Vec<_>>(),
        expected
    );

    for exchange in exchanges.values() {
        if exchange.tag == "upload_append_framed" {
            let framed: FramedCall = serde_json::from_value(exchange.request.clone()).unwrap();
            assert_eq!(framed.head.method, "media.upload_append");
            let head: AppendHead = decode(&framed.head.params);
            let bytes = STANDARD.decode(framed.payload_b64).unwrap();
            let answer: UploadAppendAnswer = decode(&exchange.answer);
            assert_eq!(answer.received, head.offset + bytes.len() as u64);
            let json: UploadAppendRequest =
                decode(&exchanges["upload_append_json"].request["params"]);
            assert_eq!(head.upload_id, json.upload_id);
            assert_eq!(head.offset, json.offset);
            assert_eq!(bytes, STANDARD.decode(json.data).unwrap());
            continue;
        }
        let call: Call = serde_json::from_value(exchange.request.clone()).unwrap();
        match call.method.as_str() {
            "media.upload_begin" => {
                let _: UploadBeginRequest = decode(&call.params);
                let _: UploadBeginAnswer = decode(&exchange.answer);
            }
            "media.upload_append" => {
                let request: UploadAppendRequest = decode(&call.params);
                check_upload_append(&request, request.offset).unwrap();
                let answer: UploadAppendAnswer = decode(&exchange.answer);
                assert_eq!(
                    answer.received,
                    request.offset + STANDARD.decode(request.data).unwrap().len() as u64
                );
            }
            "media.upload_status" => {
                let _: UploadStatusRequest = decode(&call.params);
                let _: UploadStatusAnswer = decode(&exchange.answer);
            }
            "media.upload_commit" => {
                let _: UploadCommitRequest = decode(&call.params);
                let _: UploadCommitAnswer = decode(&exchange.answer);
            }
            "media.submit" => {
                let request: SubmitRequest = decode(&call.params);
                if matches!(exchange.tag.as_str(), "submit_accepted" | "submit_ok_agent") {
                    assert_eq!(exchange.frame, "response");
                    assert!(request.decision_id.is_some());
                    assert_eq!(
                        request.agent_id.as_deref(),
                        (exchange.tag == "submit_ok_agent")
                            .then_some("example-agent")
                            .or(accepted_agent)
                    );
                    assert_eq!(
                        request.kind,
                        cortexkit_role_media::describe::Kind::Transcribe
                    );
                    let JobInput::Transcribe(input) = &request.input else {
                        panic!("transcribe input")
                    };
                    assert_eq!(input.audio.mime, "audio/wav");
                    assert_eq!(
                        serde_json::to_value(&input.audio).unwrap(),
                        exchanges["submit_accepted"].request["params"]["input"]["audio"]
                    );
                    assert!(input.language.is_none());
                    assert_eq!(
                        serde_json::to_value(&input.bias.as_ref().unwrap().terms).unwrap(),
                        exchanges["context_full"].answer["terms"]
                    );
                    let _: SubmitAnswer = decode(&exchange.answer);
                } else {
                    let refusal: Refusal = decode(&exchange.answer);
                    match exchange.tag.as_str() {
                        "submit_routing_refused" => {
                            assert_eq!(refusal.code, "routing_refused");
                            assert_eq!(refusal.detail.members["routing_code"], "unknown_decision");
                        }
                        "submit_missing_decision" => {
                            assert!(request.decision_id.is_none());
                            assert_eq!(refusal.code, "invalid_params");
                            assert_eq!(refusal.detail.members["field"], "decision_id");
                        }
                        "submit_input_too_large" => assert_eq!(refusal.code, "input_too_large"),
                        "submit_privacy_local_only" => {
                            assert_eq!(refusal.code, "privacy_local_only");
                        }
                        _ => panic!("unexpected submit tag"),
                    }
                }
            }
            "usage.read" => {
                assert_eq!(exchange.frame, "response");
                let record = check_attributed_phone_usage(&call.params, &exchange.answer);
                let job_id = exchanges["submit_ok_agent"].answer["job_id"]
                    .as_str()
                    .unwrap();
                assert_eq!(record.job_id.as_deref(), Some(job_id));
                assert_eq!(record.record_id, format!("{job_id}/1"));
                assert_eq!(record.model, "gpt-transcribe");
                assert_eq!(record.status, UsageStatus::Done);
            }
            "media.status" => {
                let _: StatusRequest = decode(&call.params);
                let answer: StatusAnswer = decode(&exchange.answer);
                check_status(&answer).unwrap();
                assert_eq!(exchange.tag, format!("status_{}", answer.status.as_str()));
            }
            "media.result" => {
                let _: ResultRequest = decode(&call.params);
                if matches!(
                    exchange.tag.as_str(),
                    "result_done" | "result_done_bias" | "result_no_speech"
                ) {
                    assert_eq!(exchange.frame, "response");
                    let output: JobOutput = decode(&exchange.answer);
                    let JobOutput::Transcribe(output) = output else {
                        panic!("transcribe result")
                    };
                    check_transcribe_output(&output).unwrap();
                    assert_eq!(output.no_speech, exchange.tag == "result_no_speech");
                    if exchange.tag == "result_done_bias" {
                        let applied = output.bias_applied.unwrap();
                        assert!(applied.terms_used > 0);
                        assert!(applied.terms_dropped > 0);
                        assert_eq!(
                            applied.terms_used + applied.terms_dropped,
                            exchanges["context_full"].answer["terms"]
                                .as_array()
                                .unwrap()
                                .len()
                        );
                        assert_eq!(
                            exchange.request["params"]["job_id"],
                            exchanges["submit_accepted"].answer["job_id"]
                        );
                    }
                } else {
                    let refusal: Refusal = decode(&exchange.answer);
                    assert_eq!(refusal.code, "job_not_done");
                }
            }
            "context.for_agent" => {
                let request: ContextRequest = decode(&call.params);
                if exchange.tag == "context_refused_plain_direct" {
                    assert_eq!(exchange.frame, "error");
                    assert_eq!(exchange.request, exchanges["context_full"].request);
                    let refusal: Refusal = decode(&exchange.answer);
                    assert_eq!(refusal.code, "unknown_agent");
                    continue;
                }
                let answer: ContextAnswer = decode(&exchange.answer);
                match answer {
                    ContextAnswer::Bias(pack) => {
                        assert_eq!(exchange.tag, "context_full");
                        assert!(request.if_version.is_none());
                        check_pack(&ContextAnswer::Bias(pack)).unwrap();
                    }
                    ContextAnswer::Unchanged(pack) => {
                        assert_eq!(exchange.tag, "context_unchanged");
                        assert!(pack.unchanged);
                        assert_eq!(request.if_version.as_deref(), Some(pack.version.as_str()));
                        assert_eq!(pack.version, exchanges["context_full"].answer["version"]);
                    }
                    _ => panic!("expected bias pack"),
                }
            }
            method => panic!("unexpected sample method {method}"),
        }
    }

    let begin: UploadBeginRequest = decode(&exchanges["upload_begin"].request["params"]);
    let append: UploadAppendRequest = decode(&exchanges["upload_append_json"].request["params"]);
    let bytes = STANDARD.decode(append.data).unwrap();
    assert_eq!(begin.bytes, bytes.len() as u64);
    assert_eq!(begin.sha256, format!("{:x}", Sha256::digest(&bytes)));
    let commit: UploadCommitAnswer = decode(&exchanges["upload_commit"].answer);
    assert_eq!(commit.bytes, begin.bytes);
    assert_eq!(commit.sha256, begin.sha256);
    assert_eq!(commit.mime, begin.mime);
}
