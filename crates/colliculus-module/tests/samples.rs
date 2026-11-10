use std::{collections::BTreeMap, path::Path};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{bias::*, errors::Refusal, jobs::*, objects::*};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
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

#[test]
fn phone_voice_message_samples_match_the_contract() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-voice-message");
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
    let expected = [
        "context_full",
        "context_unchanged",
        "result_done",
        "result_job_not_done",
        "status_done",
        "status_failed",
        "status_queued",
        "status_running",
        "submit_accepted",
        "submit_input_too_large",
        "submit_missing_decision",
        "submit_routing_refused",
        "upload_append_framed",
        "upload_append_json",
        "upload_begin",
        "upload_commit",
        "upload_status",
    ];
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
                if exchange.tag == "submit_accepted" {
                    assert!(request.decision_id.is_some());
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
                        _ => panic!("unexpected submit tag"),
                    }
                }
            }
            "media.status" => {
                let _: StatusRequest = decode(&call.params);
                let answer: StatusAnswer = decode(&exchange.answer);
                check_status(&answer).unwrap();
                assert_eq!(exchange.tag, format!("status_{}", answer.status.as_str()));
            }
            "media.result" => {
                let _: ResultRequest = decode(&call.params);
                if exchange.tag == "result_done" {
                    let output: JobOutput = decode(&exchange.answer);
                    let JobOutput::Transcribe(output) = output else {
                        panic!("transcribe result")
                    };
                    check_transcribe_output(&output).unwrap();
                } else {
                    let refusal: Refusal = decode(&exchange.answer);
                    assert_eq!(refusal.code, "job_not_done");
                }
            }
            "context.for_agent" => {
                let request: ContextRequest = decode(&call.params);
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
