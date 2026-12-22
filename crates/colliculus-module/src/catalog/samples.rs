//! Writes or compares the app samples of a withdrawn or unchecked catalog.

use serde_json::Value;
use std::path::{Path, PathBuf};

const FILES: [&str; 10] = [
    "call-key-unchecked.json",
    "call-key-withdrawn.json",
    "computer-dictation-ended.json",
    "gemini-call-ended.json",
    "gpt-live-call-ended.json",
    "openai-call-ended.json",
    "phone-dictation-ended.json",
    "voice-message-failed.json",
    "voice-message-unchecked.json",
    "voice-message-withdrawn.json",
];

fn directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/catalog-trust-v1")
}

fn updating() -> bool {
    std::env::var_os("UPDATE_CATALOG_TRUST_SAMPLES").is_some()
}

pub(crate) fn sample(name: &str, value: Value) {
    assert!(FILES.contains(&name), "{name} is not listed");
    let served = serde_json::to_string_pretty(&value).unwrap() + "\n";
    let path = directory().join(name);
    if updating() {
        std::fs::write(path, served).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            served,
            "{name} drifted"
        );
    }
}

#[test]
fn catalog_trust_sample_inventory_and_checksums() {
    use sha2::{Digest, Sha256};
    if updating() {
        return;
    }
    let mut found: Vec<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    found.sort();
    let names: Vec<_> = std::iter::once("README.md").chain(FILES).collect();
    let mut expected = names.clone();
    expected.push("SHA256SUMS");
    expected.sort_unstable();
    assert_eq!(found, expected);
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(directory().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(directory().join("SHA256SUMS")).unwrap(),
        sums
    );
}
