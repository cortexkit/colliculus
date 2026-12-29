use super::{engine_state, key, Fixture, PARAKEET, QWEN};
use crate::{peers::local_speech::Presence, service::Handler};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::PathBuf};
use subc_client_rs::HandlerOutcome;

async fn read(handler: &Handler, principal: &str) -> Value {
    match handler
        .request_as(principal, br#"{"method":"colliculus.engines","params":{}}"#)
        .await
    {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => {
            json!({"code":code,"message":message,"detail":detail})
        }
        _ => panic!("expected a query reply or a refusal"),
    }
}

fn pretty(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    bytes
}

#[tokio::test]
async fn engines_read_samples_replay_served_handler_bytes() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/engines-read-v1");
    let (f, fake, speech) = Fixture::with_local_ai().await;
    let mut unusable = key("openai");
    unusable.usable = false;
    f.keys(vec![unusable]);
    fake.install(QWEN, Some(4.0));
    speech.refresh().await;

    let handler = f.handler(f.sets.initialize().await.unwrap());
    handler.recover().await.unwrap();
    let mixed = read(&handler, "reserved:callosum").await;
    let refused = read(&handler, "direct").await;
    let result = &mixed["result"];
    assert_eq!(
        engine_state(result, "openai", "gpt-transcribe"),
        "sign_in_again"
    );
    assert_eq!(
        engine_state(result, "google", "gemini-4-hydrogen"),
        "needs_key"
    );
    assert_eq!(engine_state(result, "local", QWEN), "ready");
    assert_eq!(engine_state(result, "local", PARAKEET), "not_installed");
    assert_eq!(result["automatic"], "local/qwen3-asr-1.7b");
    assert_eq!(refused["code"], "not_admitted");
    assert_eq!(refused["detail"]["causes"][0]["code"], "not_allowed_here");

    fake.set_presence(Presence::Absent);
    speech.refresh().await;
    f.sets.recompute().await.unwrap();
    let no_local = read(&handler, "reserved:callosum").await;
    let result = &no_local["result"];
    assert_eq!(engine_state(result, "local", QWEN), "not_installed");
    assert_eq!(engine_state(result, "local", PARAKEET), "not_installed");
    assert!(result.get("automatic").is_none());

    let mut files = BTreeMap::from([
        ("README.md", fs::read(directory.join("README.md")).unwrap()),
        ("mixed.json", pretty(&mixed)),
        ("no_local_engine.json", pretty(&no_local)),
        ("refused_plain_direct.json", pretty(&refused)),
    ]);
    let checksums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.insert("SHA256SUMS", checksums.into_bytes());
    if std::env::var("COLLICULUS_REGENERATE_ENGINES_READ_SAMPLES").as_deref() == Ok("1") {
        for (name, bytes) in &files {
            fs::write(directory.join(name), bytes).unwrap();
        }
    }
    let mut names: Vec<_> = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, files.keys().copied().collect::<Vec<_>>());
    for (name, bytes) in files {
        assert_eq!(
            fs::read(directory.join(name)).unwrap(),
            bytes,
            "{name}: served reply"
        );
    }
}
