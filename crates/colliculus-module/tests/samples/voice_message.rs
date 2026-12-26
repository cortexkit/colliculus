//! Voice-message exchanges are served by the real handler and attempt runner.

use super::{harness::Harness, phone_scope};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit, MediaPrivacy, PrivacyRule},
    describe::{Engine, Kind, LatencyClass},
};
use cortexkit_role_media_conformance::{
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{Agent, MediaSubject, Principals, Script, ScriptStep},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};
use subc_client_rs::HandlerOutcome;
use subc_protocol::scope::ScopeStamp;

#[path = "desktop_voice_message.rs"]
mod desktop_voice_message;
#[path = "local_speech.rs"]
mod local_speech;

const PRINCIPAL: &str = "reserved:callosum";
const AGENT: &str = "example-agent";
const MODEL: &str = "gpt-transcribe";
const USAGE_READER: &str = "example-usage-reader";
pub(super) const WAV: &str =
    "UklGRiwAAABXQVZFZm10IBAAAAABAAEAQB8AAIA+AAACABAAZGF0YQgAAAAAALAEUPsAAA==";
const BIAS_LIMIT: usize = 1;

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-voice-message")
}

async fn subject() -> Harness {
    let subject = Harness::with_sample_feed_id("example-voice-message-feed")
        .await
        .unwrap();
    configure_subject(
        &subject,
        vec![
            Agent::new(AGENT, PRINCIPAL),
            Agent::new("example-colleague", PRINCIPAL),
        ],
    )
    .await;
    subject
}

async fn configure_subject(subject: &Harness, agents: Vec<Agent>) {
    subject.fixtures.config.write().unwrap().privacy.insert(
        Kind::Transcribe,
        PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
    );
    subject
        .configure_engines(vec![Engine::new(
            Kind::Transcribe,
            "openai".into(),
            MODEL.into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        )
        .with_max_input_bytes(52)
        .with_bias_limit(BiasLimit::new(BiasUnit::Phrase, BIAS_LIMIT as u64))])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(USAGE_READER, agents))
        .await
        .unwrap();
    let routing = RecordingRoutingPeer::new();
    routing.set_admission_ttl_ms(60_000);
    subject
        .configure_peers(routing, RecordingVendor::new())
        .await
        .unwrap();
}

#[derive(Clone, Copy)]
enum Route<'a> {
    Principal(&'a str),
    DesktopApp,
}

async fn exchange(
    subject: &Harness,
    tag: &str,
    method: &str,
    params: Value,
    payload: Option<&[u8]>,
) -> Value {
    Route::Principal(PRINCIPAL)
        .exchange(subject, tag, method, params, payload)
        .await
}

impl Route<'_> {
    async fn exchange(
        self,
        subject: &Harness,
        tag: &str,
        method: &str,
        params: Value,
        payload: Option<&[u8]>,
    ) -> Value {
        let head = json!({"method":method, "params":params});
        let handler = subject.handler().await;
        let (request, outcome) = if let Some(payload) = payload {
            let outcome = match self {
                Self::Principal(principal) => {
                    handler
                        .request_payload_as(principal, method, params, payload)
                        .await
                }
                Self::DesktopApp => {
                    handler
                        .request_payload_as_desktop_app(method, params, payload)
                        .await
                }
            };
            (
                json!({"head":head,"payload_b64":STANDARD.encode(payload)}),
                outcome,
            )
        } else {
            let body = serde_json::to_vec(&head).unwrap();
            let outcome = match self {
                Self::Principal(principal) => handler.request_as(principal, &body).await,
                Self::DesktopApp => handler.request_as_desktop_app(&body).await,
            };
            (head, outcome)
        };
        exchange_frame(tag, request, outcome)
    }
}

async fn scoped_exchange(
    subject: &Harness,
    tag: &str,
    principal: &str,
    scope: Option<&ScopeStamp>,
    method: &str,
    params: Value,
) -> Value {
    let request = json!({"method":method, "params":params});
    let body = serde_json::to_vec(&request).unwrap();
    let outcome = subject
        .handler()
        .await
        .request_as_scoped(principal, scope, &body)
        .await;
    exchange_frame(tag, request, outcome)
}

fn exchange_frame(tag: &str, request: Value, outcome: HandlerOutcome) -> Value {
    let (frame, answer) = match outcome {
        HandlerOutcome::Response(bytes) => {
            ("response", serde_json::from_slice::<Value>(&bytes).unwrap())
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => (
            "error",
            json!({"code":code,"message":message,"detail":detail}),
        ),
        other => panic!("{tag}: expected a unary frame, got {other:?}"),
    };
    json!({"tag":tag,"request":request,"frame":frame,"answer":answer})
}

async fn upload(subject: &Harness, bytes: &[u8], framed: bool) -> (String, Vec<Value>) {
    upload_as(Route::Principal(PRINCIPAL), subject, bytes, framed).await
}

async fn upload_as(
    route: Route<'_>,
    subject: &Harness,
    bytes: &[u8],
    framed: bool,
) -> (String, Vec<Value>) {
    let begin = route.exchange(
        subject,
        "upload_begin",
        "media.upload_begin",
        json!({
            "mime":"audio/wav", "bytes":bytes.len(), "sha256":format!("{:x}", Sha256::digest(bytes))
        }),
        None,
    )
    .await;
    let id = begin["answer"]["result"]["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut params = json!({"upload_id":id,"offset":0});
    if !framed {
        params["data"] = json!(STANDARD.encode(bytes));
    }
    let append = route
        .exchange(
            subject,
            if framed {
                "upload_append_framed"
            } else {
                "upload_append_json"
            },
            "media.upload_append",
            params,
            framed.then_some(bytes),
        )
        .await;
    assert_eq!(append["answer"]["result"]["received"], bytes.len());
    let status = route
        .exchange(
            subject,
            "upload_status",
            "media.upload_status",
            json!({"upload_id":id}),
            None,
        )
        .await;
    let commit = route
        .exchange(
            subject,
            "upload_commit",
            "media.upload_commit",
            json!({"upload_id":id}),
            None,
        )
        .await;
    assert_eq!(commit["answer"]["result"]["state"], "committed");
    (id, vec![begin, append, status, commit])
}

fn submit(audio: Value, client: &str) -> Value {
    json!({"client_job_id":client,"kind":"transcribe","model":MODEL,
        "decision_id":"example-decision-voice","input":{"audio":audio}})
}

fn transcript() -> Value {
    // The vendor fixture supplies transcript content, never bias accounting.
    json!({"text":"Please open the example project.","words":[],"no_speech":false,"language":"en"})
}

fn normalize(value: &mut Value, ids: &BTreeMap<String, String>) {
    match value {
        Value::String(value) => {
            if let Some(id) = ids.get(value) {
                value.clone_from(id);
            }
        }
        Value::Array(values) => values.iter_mut().for_each(|value| normalize(value, ids)),
        Value::Object(values) => values.values_mut().for_each(|value| normalize(value, ids)),
        _ => {}
    }
}

async fn attributed_job(
    wav: &[u8],
    terms: &[Value],
    ids: &mut BTreeMap<String, String>,
) -> [Value; 2] {
    // A fresh subject has its own usage records, so the page read below holds
    // only this scenario's job.
    let subject = subject().await;
    let (upload_id, _) = upload(&subject, wav, false).await;
    ids.insert(upload_id.clone(), "example-upload-voice".into());
    let audio = json!({"mime":"audio/wav","bytes":wav.len(),
        "sha256":format!("{:x}",Sha256::digest(wav)),"object_id":upload_id});
    let mut params = submit(audio, "example-phone-message-agent");
    params["input"]["bias"] = json!({"terms":terms});
    params["agent_id"] = json!(AGENT);
    let scope = phone_scope("example-pairing");
    subject.hold_engine(MODEL).await.unwrap();
    subject
        .script_engine(MODEL, Script::new(vec![ScriptStep::Output(transcript())]))
        .await
        .unwrap();
    let accepted = scoped_exchange(
        &subject,
        "submit_ok_agent",
        PRINCIPAL,
        Some(&scope),
        "media.submit",
        params.clone(),
    )
    .await;
    assert_eq!(accepted["frame"], "response");
    let job_id = accepted["answer"]["result"]["job_id"].as_str().unwrap();
    ids.insert(job_id.into(), "example-job-voice-agent".into());
    ids.insert(format!("{job_id}/1"), "example-job-voice-agent/1".into());

    let replay = scoped_exchange(
        &subject,
        "replay",
        PRINCIPAL,
        Some(&phone_scope("other-pairing")),
        "media.submit",
        params.clone(),
    )
    .await;
    assert_eq!(replay["answer"], accepted["answer"]);
    let mut omitted = params.clone();
    omitted.as_object_mut().unwrap().remove("agent_id");
    let refusal = scoped_exchange(
        &subject,
        "replay_without_agent",
        PRINCIPAL,
        Some(&scope),
        "media.submit",
        omitted,
    )
    .await;
    assert_eq!(refusal["answer"]["code"], "client_job_id_reuse");
    assert_eq!(refusal["answer"]["detail"]["field"], "agent_id");
    params["device"] = json!({"class":"phone"});
    let forged = scoped_exchange(
        &subject,
        "submit_with_device",
        PRINCIPAL,
        Some(&scope),
        "media.submit",
        params,
    )
    .await;
    assert_eq!(forged["answer"]["code"], "invalid_params");
    subject.release_engine(MODEL).await.unwrap();
    subject.handler().await.settle().await.unwrap();

    let inputs = subject.engine_inputs(MODEL).await.unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0]["bias"]["terms"], json!(&terms[..BIAS_LIMIT]));
    let usage = scoped_exchange(
        &subject,
        "usage_read_with_caller",
        USAGE_READER,
        None,
        "usage.read",
        json!({"limit":10}),
    )
    .await;
    let entries = usage["answer"]["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    let record = &entries[0]["record"];
    assert_eq!(record["job_id"], job_id);
    assert_eq!(record["principal"], PRINCIPAL);
    assert_eq!(record["status"], "done");
    assert_eq!(
        record["caller"],
        json!({"agent_id":AGENT, "purpose":"voice_message", "device": {
            "class":"phone", "fingerprint":"a".repeat(32), "pairing_id":"example-pairing", "name":"Example Phone"
        }})
    );
    subject.shutdown().await.unwrap();
    [accepted, usage]
}

async fn served() -> BTreeMap<String, Vec<u8>> {
    let subject = subject().await;
    let mut exchanges = vec![];
    let mut ids = BTreeMap::new();
    let context = exchange(
        &subject,
        "context_full",
        "context.for_agent",
        json!({"agent_id":AGENT,"purpose":"bias"}),
        None,
    )
    .await;
    assert_eq!(context["frame"], "response");
    let terms = context["answer"]["result"]["terms"]
        .as_array()
        .unwrap()
        .clone();
    assert!(terms.len() > BIAS_LIMIT);
    assert_eq!(
        context["answer"]["result"]["privacy"]["transcribe"]["bias_remote"],
        true
    );
    let unchanged = exchange(
        &subject,
        "context_unchanged",
        "context.for_agent",
        json!({
            "agent_id":AGENT,"purpose":"bias","if_version":context["answer"]["result"]["version"]
        }),
        None,
    )
    .await;
    assert_eq!(unchanged["answer"]["result"]["unchanged"], true);
    exchanges.extend([context, unchanged]);

    let wav = STANDARD.decode(WAV).unwrap();
    let (upload_id, uploads) = upload(&subject, &wav, false).await;
    ids.insert(upload_id.clone(), "example-upload-voice".into());
    exchanges.extend(uploads);
    let audio = json!({"mime":"audio/wav","bytes":wav.len(),
        "sha256":format!("{:x}",Sha256::digest(&wav)),"object_id":upload_id});
    subject.hold_engine(MODEL).await.unwrap();
    subject
        .script_engine(
            MODEL,
            Script::new(vec![ScriptStep::Pause, ScriptStep::Output(transcript())]),
        )
        .await
        .unwrap();
    let mut params = submit(audio.clone(), "example-phone-message-1");
    params["input"]["bias"] = json!({"terms":terms});
    let accepted = exchange(&subject, "submit_accepted", "media.submit", params, None).await;
    let job = accepted["answer"]["result"]["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    ids.insert(job.clone(), "example-job-voice".into());
    exchanges.push(accepted);
    exchanges.push(
        exchange(
            &subject,
            "status_queued",
            "media.status",
            json!({"job_id":job}),
            None,
        )
        .await,
    );
    exchanges.push(
        exchange(
            &subject,
            "result_job_not_done",
            "media.result",
            json!({"job_id":job}),
            None,
        )
        .await,
    );
    subject.release_engine(MODEL).await.unwrap();
    let running = exchange(
        &subject,
        "status_running",
        "media.status",
        json!({"job_id":job}),
        None,
    )
    .await;
    assert_eq!(running["answer"]["result"]["status"], "running");
    exchanges.push(running);
    subject.release_engine(MODEL).await.unwrap();
    exchanges.push(
        exchange(
            &subject,
            "status_done",
            "media.status",
            json!({"job_id":job}),
            None,
        )
        .await,
    );
    let biased = exchange(
        &subject,
        "result_done_bias",
        "media.result",
        json!({"job_id":job}),
        None,
    )
    .await;
    assert_eq!(
        biased["answer"]["result"]["bias_applied"],
        json!({
            "terms_used":BIAS_LIMIT,"terms_dropped":terms.len()-BIAS_LIMIT,"prompt_used":false
        })
    );
    let inputs = subject.engine_inputs(MODEL).await.unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0]["bias"]["terms"], json!(&terms[..BIAS_LIMIT]));
    assert!(inputs[0].get("language").is_none());
    exchanges.push(biased);

    subject
        .script_engine(MODEL, Script::new(vec![ScriptStep::Output(transcript())]))
        .await
        .unwrap();
    let plain = exchange(
        &subject,
        "plain_setup",
        "media.submit",
        submit(audio.clone(), "example-phone-message-unbiased"),
        None,
    )
    .await;
    let plain_job = plain["answer"]["result"]["job_id"].as_str().unwrap();
    ids.insert(plain_job.into(), "example-job-unbiased".into());
    subject.handler().await.settle().await.unwrap();
    exchanges.push(
        exchange(
            &subject,
            "result_done",
            "media.result",
            json!({"job_id":plain_job}),
            None,
        )
        .await,
    );

    subject.script_engine(MODEL, Script::new(vec![ScriptStep::Failure(json!({
        "code":"engine_empty_result","class":"permanent","message":"The engine returned an empty transcript"
    }))])).await.unwrap();
    let failed = exchange(
        &subject,
        "failed_setup",
        "media.submit",
        submit(audio.clone(), "example-phone-message-failed"),
        None,
    )
    .await;
    let failed_job = failed["answer"]["result"]["job_id"].as_str().unwrap();
    ids.insert(failed_job.into(), "example-job-failed".into());
    subject.handler().await.settle().await.unwrap();
    exchanges.push(
        exchange(
            &subject,
            "status_failed",
            "media.status",
            json!({"job_id":failed_job}),
            None,
        )
        .await,
    );

    let mut missing = submit(audio.clone(), "example-phone-message-3");
    missing.as_object_mut().unwrap().remove("decision_id");
    exchanges.push(
        exchange(
            &subject,
            "submit_missing_decision",
            "media.submit",
            missing,
            None,
        )
        .await,
    );
    subject
        .fixtures
        .routing
        .read()
        .unwrap()
        .peer()
        .refuse_next(json!({"code":"unknown_decision","detail":{}}));
    let mut refused = submit(audio.clone(), "example-phone-message-2");
    refused["decision_id"] = json!("example-unknown-decision");
    let refused = exchange(
        &subject,
        "submit_routing_refused",
        "media.submit",
        refused,
        None,
    )
    .await;
    assert_eq!(refused["answer"]["code"], "routing_refused");
    exchanges.push(refused);
    let mut oversized = wav.clone();
    oversized.push(0);
    let (long_id, _) = upload(&subject, &oversized, false).await;
    ids.insert(long_id.clone(), "example-upload-long-recording".into());
    exchanges.push(exchange(&subject, "submit_input_too_large", "media.submit", submit(json!({
        "mime":"audio/wav","bytes":oversized.len(),"sha256":format!("{:x}",Sha256::digest(&oversized)),"object_id":long_id
    }), "example-phone-message-4"), None).await);
    subject
        .configure_media_rule(Kind::Transcribe, MediaPrivacy::LocalOnly)
        .await
        .unwrap();
    exchanges.push(
        exchange(
            &subject,
            "submit_privacy_local_only",
            "media.submit",
            submit(audio, "example-phone-message-5"),
            None,
        )
        .await,
    );

    subject.shutdown().await.unwrap();
    let framed_subject = self::subject().await;
    let (framed_id, framed) = upload(&framed_subject, &wav, true).await;
    ids.insert(framed_id, "example-upload-voice".into());
    exchanges.extend(
        framed
            .into_iter()
            .filter(|sample| sample["tag"] == "upload_append_framed"),
    );
    framed_subject.shutdown().await.unwrap();
    exchanges.extend(attributed_job(&wav, &terms, &mut ids).await);

    canonical_exchanges(exchanges, &ids)
}

fn canonical_exchanges(
    exchanges: Vec<Value>,
    ids: &BTreeMap<String, String>,
) -> BTreeMap<String, Vec<u8>> {
    exchanges
        .into_iter()
        .map(|mut sample| {
            normalize(&mut sample, ids);
            let name = format!("{}.json", sample["tag"].as_str().unwrap());
            let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
            bytes.push(b'\n');
            (name, bytes)
        })
        .collect()
}

fn checksums(directory: &std::path::Path) -> String {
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
async fn phone_voice_message_samples_replay_served_handler_bytes() {
    check_drift(
        &directory(),
        served().await,
        "COLLICULUS_REGENERATE_VOICE_MESSAGE_SAMPLES",
    );
}

fn check_drift(
    directory: &std::path::Path,
    served: BTreeMap<String, Vec<u8>>,
    regenerate_var: &str,
) {
    if std::env::var(regenerate_var).as_deref() == Ok("1") {
        for (name, bytes) in &served {
            std::fs::write(directory.join(name), bytes).unwrap();
        }
        std::fs::write(directory.join("SHA256SUMS"), checksums(directory)).unwrap();
    }
    let files: std::collections::BTreeSet<_> = std::fs::read_dir(directory)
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
