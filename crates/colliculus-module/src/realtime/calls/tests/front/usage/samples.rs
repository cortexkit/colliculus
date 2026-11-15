use super::*;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/astrocyte-voice-call-v1")
}

async fn served_page() -> (Vec<u8>, Vec<u8>) {
    let f = FrontFixture::new();
    let token = f.token("reader", f.request()).await.unwrap();
    async fn call(f: &FrontFixture, principal: &str, request: &[u8]) -> Vec<u8> {
        match f.handler.request_as(principal, request).await {
            subc_client_rs::HandlerOutcome::Response(bytes) => bytes,
            subc_client_rs::HandlerOutcome::ErrorWithDetail { code, detail, .. } => {
                panic!("sample request refused: {code}, {detail:?}")
            }
            _ => panic!("sample request must succeed"),
        }
    }
    call(
        &f,
        "reader",
        &serde_json::to_vec(&json!({"method":"realtime.call_started","params":{
            "call_id":f.request().call_id,"token_ref":token.token_ref,
            "vendor_session_id":"invented-vendor-call"
        }}))
        .unwrap(),
    )
    .await;
    let updates = f.adapter.calls.lock().unwrap().last().unwrap().2.clone();
    updates.send(response("invented-response")).unwrap();
    updates
        .send(transcription("3.125", Unit::Second, Measure::Billed))
        .unwrap();
    runtime::until(|| row(&f).transcription_usage.is_some()).await;
    call(
        &f,
        "reader",
        br#"{"method":"realtime.call_ended","params":{"call_id":"invented-call"}}"#,
    )
    .await;
    let request = br#"{"method":"usage.read","params":{"after_seq":0,"limit":10}}"#.to_vec();
    let reply = call(&f, "reserved:astrocyte", &request).await;
    let value: Value = serde_json::from_slice(&reply).unwrap();
    let records = value["result"]["entries"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|entry| entry["record"]["auth_method"] == "api_key"));
    let records: Vec<UsageRecord> = records
        .iter()
        .map(|entry| serde_json::from_value(entry["record"].clone()).unwrap())
        .collect();
    let tokens = records
        .iter()
        .find(|record| record.model == "gpt-realtime-2.1")
        .unwrap();
    assert_eq!(
        tokens
            .measurements
            .iter()
            .map(|m| m.role.clone())
            .collect::<Vec<_>>(),
        vec![
            Role::Input,
            Role::InputAudio,
            Role::CacheRead,
            Role::CachedInputAudio,
            Role::Output,
            Role::OutputAudio
        ]
    );
    assert!(tokens
        .measurements
        .iter()
        .all(|m| m.unit == Unit::Token && m.measure == Measure::Billed));
    let seconds = records
        .iter()
        .find(|record| record.model == "gpt-live-transcribe")
        .unwrap();
    assert_eq!(seconds.measurements.len(), 1);
    assert_eq!(seconds.measurements[0].unit, Unit::Second);
    assert_eq!(seconds.measurements[0].quantity, "3.125");
    assert_eq!(tokens.call_id, seconds.call_id);
    assert_eq!(tokens.decision_id, seconds.decision_id);
    f.f.calls.shutdown().await;
    (request, reply)
}

#[tokio::test(start_paused = true)]
async fn astrocyte_voice_call_sample_matches_served_bytes() {
    let (request, reply) = served_page().await;
    for (name, bytes) in [
        ("usage_read.request.json", request),
        ("usage_read.response.json", reply),
    ] {
        assert_eq!(
            std::fs::read(directory().join(name)).unwrap(),
            bytes,
            "{name}: exact handler bytes"
        );
    }
    let files: std::collections::BTreeSet<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        files,
        [
            "README.md",
            "SHA256SUMS",
            "usage_read.request.json",
            "usage_read.response.json"
        ]
        .map(str::to_owned)
        .into()
    );
    let sums = std::fs::read_to_string(directory().join("SHA256SUMS")).unwrap();
    assert_eq!(sums, checksums());
}

fn checksums() -> String {
    [
        "README.md",
        "usage_read.request.json",
        "usage_read.response.json",
    ]
    .into_iter()
    .map(|name| {
        format!(
            "{:x}  {name}\n",
            Sha256::digest(std::fs::read(directory().join(name)).unwrap())
        )
    })
    .collect()
}

#[tokio::test(start_paused = true)]
#[ignore = "maintainer generator: rewrites the exact served Astrocyte usage page and checksums"]
async fn regenerate_astrocyte_voice_call_sample() {
    let (request, reply) = served_page().await;
    std::fs::create_dir_all(directory()).unwrap();
    std::fs::write(directory().join("usage_read.request.json"), request).unwrap();
    std::fs::write(directory().join("usage_read.response.json"), reply).unwrap();
    std::fs::write(directory().join("SHA256SUMS"), checksums()).unwrap();
}
