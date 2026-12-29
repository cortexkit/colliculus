use super::{gpt_live, harness::Harness, voice_message::WAV};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    usage::{check_usage_record, UsagePurpose, UsageRecord, UsageStatus},
};
use cortexkit_role_media_conformance::subject::{
    MediaSubject, Principals, Request, Script, ScriptStep,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, time::Duration};

const READER: &str = "reserved:astrocyte";
const MODEL: &str = "example-transcription-model";
const STREAM: &str = "example-dictation-model";
const FORMAT: &str = "audio/L16;rate=24000;channels=1";

async fn subject() -> Harness {
    let subject = Harness::new().await.unwrap();
    subject
        .configure_engines(vec![
            Engine::new(
                Kind::Transcribe,
                "openai".into(),
                MODEL.into(),
                false,
                vec!["audio/wav".into()],
                LatencyClass::Batch,
            ),
            Engine::new(
                Kind::StreamTranscribe,
                "openai".into(),
                STREAM.into(),
                false,
                vec![FORMAT.into()],
                LatencyClass::Realtime,
            ),
        ])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(READER, vec![]))
        .await
        .unwrap();
    subject
}

async fn call(subject: &Harness, principal: &str, method: &str, params: Value) -> Value {
    subject
        .call_as(principal, Request::new(method, params))
        .await
        .unwrap()["result"]
        .clone()
}

async fn job(subject: &Harness, client_id: &str, step: ScriptStep, desktop_app: bool) -> String {
    subject
        .script_engine(MODEL, Script::new(vec![step]))
        .await
        .unwrap();
    let audio = STANDARD.decode(WAV).unwrap();
    let mut params = json!({
        "client_job_id":client_id, "kind":"transcribe", "model":MODEL,
        "decision_id":"example-transcription-selection",
        "input":{"audio":{"mime":"audio/wav","data":WAV,"bytes":audio.len(),"sha256":format!("{:x}", Sha256::digest(audio))}}
    });
    if client_id == "example-fonso-job" {
        params["agent_id"] = json!("example-fonso");
    }
    let handler = subject.handler().await;
    let admitted = if desktop_app {
        let body = serde_json::to_vec(&json!({"method":"media.submit","params":params})).unwrap();
        let subc_client_rs::HandlerOutcome::Response(bytes) =
            handler.request_as_desktop_app(&body).await
        else {
            panic!("desktop transcription was refused");
        };
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
    } else {
        call(subject, "direct", "media.submit", params).await
    };
    handler.settle().await.unwrap();
    admitted["job_id"].as_str().unwrap().into()
}

async fn read(subject: &Harness) -> Vec<UsageRecord> {
    let answer = call(subject, READER, "usage.read", json!({"limit":20})).await;
    serde_json::from_value::<cortexkit_role_media::usage::UsageReadAnswer>(answer)
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.record.unwrap())
        .collect()
}

fn record_for(records: &[UsageRecord], job: &str) -> UsageRecord {
    let mut records = records
        .iter()
        .filter(|record| record.job_id.as_deref() == Some(job));
    let record = records.next().unwrap();
    assert!(records.next().is_none());
    record.clone()
}

fn insert(samples: &mut BTreeMap<String, Vec<u8>>, name: &str, mut record: UsageRecord) {
    if let Some(id) = &mut record.job_id {
        assert_eq!(record.record_id, format!("{id}/1"));
        let job = match name {
            "failed-old-reader" | "failed-new-reader" => "failed",
            _ => name,
        };
        *id = format!("example-{job}");
        record.record_id = format!("{id}/1");
    } else {
        record.record_id = format!("example-{name}-record");
    }
    check_usage_record(&record).unwrap();
    let mut bytes = serde_json::to_vec_pretty(&serde_json::to_value(record).unwrap()).unwrap();
    bytes.push(b'\n');
    assert!(samples.insert(format!("{name}.json"), bytes).is_none());
}

async fn job_samples(subject: &Harness, samples: &mut BTreeMap<String, Vec<u8>>) {
    let failed = job(
        subject,
        "example-lost-reply",
        ScriptStep::Failure(json!({
            "code":"vendor_unavailable", "class":"transient", "message":"Vendor did not reply"
        })),
        false,
    )
    .await;
    let old = record_for(&read(subject).await, &failed);
    assert_eq!(old.status, UsageStatus::Failed);
    assert!(!old.incomplete);
    let local_catalog = &subject.fixtures.inputs.recording;
    local_catalog.script(
        "catalog_list",
        vec![Ok(json!({"modules":[
            {"module_id":"astrocyte", "provides":[cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY]}
        ]}))],
    );
    let new = record_for(&read(subject).await, &failed);
    let mut expected = old.clone();
    expected.incomplete = true;
    assert_eq!(new, expected);
    insert(samples, "failed-old-reader", old);
    insert(samples, "failed-new-reader", new);

    let cancelled = job(subject, "example-cancelled-job", ScriptStep::Pause, false).await;
    call(
        subject,
        "direct",
        "media.cancel",
        json!({"job_id":cancelled}),
    )
    .await;
    subject.handler().await.settle().await.unwrap();
    let transcript =
        || ScriptStep::Output(json!({"text":"Example message", "words":[], "no_speech":false}));
    let app = job(subject, "example-app-job", transcript(), true).await;
    let fonso = job(subject, "example-fonso-job", transcript(), false).await;

    local_catalog.script(
        "catalog_list",
        vec![Ok(json!({"modules":[
            {"module_id":"astrocyte", "provides":[cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY]}
        ]}))],
    );
    let records = read(subject).await;
    let cancelled = record_for(&records, &cancelled);
    assert_eq!(cancelled.status, UsageStatus::Cancelled);
    assert!(cancelled.incomplete);
    insert(samples, "cancelled", cancelled);
    let app = record_for(&records, &app);
    let caller = app.caller.as_ref().unwrap();
    assert_eq!(caller.purpose, Some(UsagePurpose::VoiceMessage));
    assert!(caller.agent_id.is_none() && caller.device.is_none());
    insert(samples, "voice-message", app);
    let fonso = record_for(&records, &fonso);
    assert_eq!(
        fonso.caller.as_ref().unwrap().agent_id.as_deref(),
        Some("example-fonso")
    );
    assert!(fonso.caller.as_ref().unwrap().purpose.is_none());
    insert(samples, "agent-media", fonso);
}

async fn dictation_record() -> UsageRecord {
    let subject = subject().await;
    const ID: &str = "example-dictation";
    subject.script_engine(STREAM, Script::new(vec![ScriptStep::Final(json!({
        "segment":0,"text":"Example dictation","words":[]
    }))]).with_measurements(vec![json!({
        "role":"input_audio", "unit":"second", "quantity":"1", "measure":"billed", "source":"vendor_reply"
    })])).await.unwrap();
    let handler = subject.handler().await;
    subject.fixtures.live.prepare(STREAM, "direct", ID);
    let open = serde_json::to_vec(&json!({"method":"media.stream_transcribe", "params":{
        "stream_id":ID, "model":STREAM, "format":FORMAT, "decision_id":"example-dictation-selection"
    }}))
    .unwrap();
    let audio = async {
        for params in [
            json!({"stream_id":ID,"seq":0,"data":STANDARD.encode([0;32])}),
            json!({"stream_id":ID,"seq":1,"end":true}),
        ] {
            let body = serde_json::to_vec(&json!({"method":"media.stream_audio", "params":params}))
                .unwrap();
            assert!(matches!(
                handler.request_as_desktop_app(&body).await,
                subc_client_rs::HandlerOutcome::Response(_)
            ));
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(handler.request_as_desktop_app(&open), audio)
    })
    .await
    .expect("dictation did not end");
    let subc_client_rs::HandlerOutcome::Response(bytes) = result else {
        panic!("desktop dictation was refused");
    };
    let answer: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(answer["result"]["segments"][0]["text"], "Example dictation");
    let [record] = <[UsageRecord; 1]>::try_from(read(&subject).await).unwrap();
    assert_eq!(record.stream_id.as_deref(), Some(ID));
    let caller = record.caller.as_ref().unwrap();
    assert_eq!(caller.purpose, Some(UsagePurpose::Dictation));
    assert!(caller.agent_id.is_none() && caller.device.is_none());
    subject.shutdown().await.unwrap();
    record
}

#[tokio::test]
async fn usage_incomplete_samples_replay_served_records() {
    let subject = subject().await;
    let mut samples = BTreeMap::new();
    job_samples(&subject, &mut samples).await;
    subject.shutdown().await.unwrap();
    insert(&mut samples, "dictation", dictation_record().await);
    insert(
        &mut samples,
        "voice-call",
        gpt_live::voice_call_usage_record().await,
    );
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/usage-incomplete-v1");
    gpt_live::replay(
        &directory,
        "COLLICULUS_REGENERATE_USAGE_INCOMPLETE_SAMPLES",
        samples,
    );
}
