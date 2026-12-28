use super::{choose_voice_message_model, Fixture, PARAKEET, QWEN};
use crate::service::lifecycle::ManagedHandler;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::PathBuf};
use subc_client_rs::ModuleHandler;

fn pretty(value: &impl Serialize) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    bytes
}

#[tokio::test]
async fn voice_message_model_samples_replay_served_handler_bytes() {
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/voice-message-model-v1");
    let (f, fake, speech) = Fixture::with_local_ai().await;
    f.keys(vec![]);
    fake.install(QWEN, Some(4.0));
    fake.install(PARAKEET, Some(17.0));
    speech.refresh().await;

    let handler = f.handler(f.sets.initialize().await.unwrap());
    let managed = ManagedHandler::new("example-config".into(), "colliculus".into());
    let schema = managed.config_declaration().unwrap().schema;
    let mut files = BTreeMap::from([
        ("README.md", fs::read(directory.join("README.md")).unwrap()),
        ("settings-schema.json", pretty(&schema)),
    ]);
    for (route, file) in [
        ("automatic", "declaration-automatic.json"),
        ("local/parakeet-tdt-0.6b-v3", "declaration-parakeet.json"),
        ("google/gemini-4-hydrogen", "declaration-gemini.json"),
    ] {
        speech.configure(choose_voice_message_model(route));
        f.sets.recompute().await.unwrap();
        files.insert(file, pretty(&handler.manifest().unwrap().role_declarations));
    }

    let checksums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.insert("SHA256SUMS", checksums.into_bytes());
    let regenerate =
        std::env::var("COLLICULUS_REGENERATE_VOICE_MESSAGE_MODEL_SAMPLES").as_deref() == Ok("1");
    if regenerate {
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
            "{name}: served bytes"
        );
    }
}
