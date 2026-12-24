//! Generates desktop voice-message samples served over a local route the daemon marks as the Alfonso desktop app.

use super::{
    canonical_exchanges, check_drift, configure_subject, submit, transcript, upload_as, Route,
    AGENT, BIAS_LIMIT, MODEL, WAV,
};
use crate::harness::Harness;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{bias::MediaPrivacy, describe::Kind};
use cortexkit_role_media_conformance::subject::{Agent, MediaSubject, Script, ScriptStep};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

const DESKTOP: Route<'_> = Route::DesktopApp;

async fn subject() -> Harness {
    let subject = Harness::new().await.unwrap();
    // The local operator does not own the agents. The context call must enter
    // through the desktop app identity, not the agent-owner exception.
    configure_subject(
        &subject,
        vec![
            Agent::new(AGENT, "reserved:example-owner"),
            Agent::new("example-colleague", "reserved:example-owner"),
        ],
    )
    .await;
    subject
}

async fn exchange(subject: &Harness, tag: &str, method: &str, params: Value) -> Value {
    DESKTOP.exchange(subject, tag, method, params, None).await
}

fn audio(bytes: &[u8], id: &str) -> Value {
    json!({"mime":"audio/wav","bytes":bytes.len(),
        "sha256":format!("{:x}",Sha256::digest(bytes)),"object_id":id})
}

fn job_id(sample: &Value) -> &str {
    assert_eq!(sample["frame"], "response");
    sample["answer"]["result"]["job_id"].as_str().unwrap()
}

async fn context(subject: &Harness) -> [Value; 2] {
    let params = json!({"agent_id":AGENT,"purpose":"bias"});
    let full = exchange(subject, "context_full", "context.for_agent", params.clone()).await;
    assert_eq!(full["frame"], "response");
    assert_eq!(
        full["answer"]["result"]["privacy"]["transcribe"]["bias_remote"],
        true
    );
    let refused = Route::Principal("direct")
        .exchange(
            subject,
            "context_refused_plain_direct",
            "context.for_agent",
            params,
            None,
        )
        .await;
    assert_eq!(refused["frame"], "error");
    assert_eq!(refused["answer"]["code"], "unknown_agent");
    [full, refused]
}

async fn biased_job(
    subject: &Harness,
    audio: &Value,
    terms: &[Value],
    ids: &mut BTreeMap<String, String>,
) -> [Value; 6] {
    subject.hold_engine(MODEL).await.unwrap();
    subject
        .script_engine(
            MODEL,
            Script::new(vec![ScriptStep::Pause, ScriptStep::Output(transcript())]),
        )
        .await
        .unwrap();
    let mut params = submit(audio.clone(), "example-desktop-message");
    params["agent_id"] = json!(AGENT);
    params["input"]["bias"] = json!({"terms":terms});
    let accepted = exchange(subject, "submit_accepted", "media.submit", params).await;
    let id = job_id(&accepted);
    ids.insert(id.into(), "example-job-voice".into());
    let job = json!({"job_id":id});
    let queued = exchange(subject, "status_queued", "media.status", job.clone()).await;
    let not_done = exchange(subject, "result_job_not_done", "media.result", job.clone()).await;
    subject.release_engine(MODEL).await.unwrap();
    let running = exchange(subject, "status_running", "media.status", job.clone()).await;
    assert_eq!(running["answer"]["result"]["status"], "running");
    subject.release_engine(MODEL).await.unwrap();
    let done = exchange(subject, "status_done", "media.status", job.clone()).await;
    let biased = exchange(subject, "result_done_bias", "media.result", job).await;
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
    [accepted, queued, running, done, not_done, biased]
}

async fn terminal_job(
    subject: &Harness,
    audio: &Value,
    ids: &mut BTreeMap<String, String>,
    tag: &str,
    method: &str,
    step: ScriptStep,
) -> Value {
    subject
        .script_engine(MODEL, Script::new(vec![step]))
        .await
        .unwrap();
    let accepted = exchange(
        subject,
        "terminal_job_setup",
        "media.submit",
        submit(audio.clone(), &format!("example-desktop-{tag}")),
    )
    .await;
    let id = job_id(&accepted);
    ids.insert(id.into(), format!("example-job-{tag}").replace('_', "-"));
    subject.handler().await.settle().await.unwrap();
    exchange(subject, tag, method, json!({"job_id":id})).await
}

async fn submit_refusals(
    subject: &Harness,
    uploaded: &Value,
    wav: &[u8],
    ids: &mut BTreeMap<String, String>,
) -> [Value; 3] {
    let mut missing = submit(uploaded.clone(), "example-desktop-missing-decision");
    missing.as_object_mut().unwrap().remove("decision_id");
    let missing = exchange(subject, "submit_missing_decision", "media.submit", missing).await;

    subject
        .fixtures
        .routing
        .read()
        .unwrap()
        .peer()
        .refuse_next(json!({"code":"unknown_decision","detail":{}}));
    let mut refused = submit(uploaded.clone(), "example-desktop-unknown-decision");
    refused["decision_id"] = json!("example-unknown-decision");
    let refused = exchange(subject, "submit_routing_refused", "media.submit", refused).await;

    let mut oversized = wav.to_vec();
    oversized.push(0);
    let (long_id, _) = upload_as(DESKTOP, subject, &oversized, false).await;
    ids.insert(long_id.clone(), "example-upload-long-recording".into());
    let too_large = exchange(
        subject,
        "submit_input_too_large",
        "media.submit",
        submit(audio(&oversized, &long_id), "example-desktop-too-large"),
    )
    .await;
    [missing, refused, too_large]
}

async fn served() -> BTreeMap<String, Vec<u8>> {
    let subject = subject().await;
    let [full, refused] = context(&subject).await;
    let terms = full["answer"]["result"]["terms"]
        .as_array()
        .unwrap()
        .clone();
    assert!(terms.len() > BIAS_LIMIT);
    let mut exchanges = vec![full, refused];

    let wav = STANDARD.decode(WAV).unwrap();
    let (id, uploads) = upload_as(DESKTOP, &subject, &wav, false).await;
    let uploaded = audio(&wav, &id);
    let mut ids = BTreeMap::from([(id, "example-upload-voice".into())]);
    exchanges.extend(uploads);
    exchanges.extend(biased_job(&subject, &uploaded, &terms, &mut ids).await);
    exchanges.push(
        terminal_job(
            &subject,
            &uploaded,
            &mut ids,
            "status_failed",
            "media.status",
            ScriptStep::Failure(json!({
                "code":"engine_empty_result","class":"permanent",
                "message":"The engine returned an empty transcript"
            })),
        )
        .await,
    );
    exchanges.push(
        terminal_job(
            &subject,
            &uploaded,
            &mut ids,
            "result_no_speech",
            "media.result",
            ScriptStep::Output(json!({"text":"","words":[],"no_speech":true})),
        )
        .await,
    );
    exchanges.extend(submit_refusals(&subject, &uploaded, &wav, &mut ids).await);

    // The append forms are alternatives at offset zero, each on a fresh upload.
    let (framed_id, framed) = upload_as(DESKTOP, &subject, &wav, true).await;
    ids.insert(framed_id, "example-upload-voice".into());
    exchanges.extend(
        framed
            .into_iter()
            .filter(|exchange| exchange["tag"] == "upload_append_framed"),
    );
    subject
        .configure_media_rule(Kind::Transcribe, MediaPrivacy::LocalOnly)
        .await
        .unwrap();
    exchanges.push(
        exchange(
            &subject,
            "submit_privacy_local_only",
            "media.submit",
            submit(uploaded, "example-desktop-local-only"),
        )
        .await,
    );
    subject.shutdown().await.unwrap();
    canonical_exchanges(exchanges, &ids)
}

#[tokio::test]
async fn desktop_voice_message_samples_replay_served_handler_bytes() {
    check_drift(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/desktop-voice-message"),
        served().await,
        "COLLICULUS_REGENERATE_DESKTOP_VOICE_MESSAGE_SAMPLES",
    );
}
