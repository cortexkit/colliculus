//! What AI Model Routing is asked when a key has reached its own spending limit.

use super::{
    spend::{transcribing, two_keys},
    *,
};
use crate::budget::tests::{key_limit, Fake};
use cortexkit_role_budget::Verdict;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

const REGENERATE: &str = "COLLICULUS_REGENERATE_OTHER_KEY_SAMPLES";
const TTL_MS: u64 = 60_000;

/// Each run mints a new job id, and the id of a further admission is a digest of
/// the ids before it.
fn with_fixed_ids(job: &str, exchanges: Vec<Value>) -> Vec<Value> {
    let mut text = serde_json::to_string(&exchanges)
        .unwrap()
        .replace(job, "00000000-0000-4000-8000-000000000001");
    let mut from = 0;
    let mut minted = Vec::<String>::new();
    while let Some(at) = text[from..].find("/k-") {
        let start = from + at + 3;
        let id = text[start..start + 32].to_owned();
        if !minted.contains(&id) {
            minted.push(id);
        }
        from = start + 32;
    }
    for (index, id) in minted.iter().enumerate() {
        text = text.replace(id, &format!("{:032x}", index + 1));
    }
    serde_json::from_str(&text).unwrap()
}

fn requests<'a>(exchanges: &'a [Value], method: &str) -> Vec<&'a Value> {
    exchanges
        .iter()
        .map(|exchange| &exchange["request"])
        .filter(|request| request["method"] == method)
        .map(|request| &request["params"])
        .collect()
}

/// The second key is allowed only after its admission had to be renewed.
async fn changed_key() -> Vec<Value> {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Refuse {
            limit: key_limit("fixture-credential"),
        },
        Verdict::wait(1_000),
        Verdict::allow_with_hold("example-key-hold", 500_000),
    ]);
    let engine = transcribing();
    let f = two_keys(engine.clone(), &fake).await;
    let job = f.submit().await;
    // The clock of these tests stands still while anything is ready to run, so
    // the question can't be repeated before the renewal.
    fake.wait_for_calls(3).await;
    f.peer.advance_clock(TTL_MS / 2);
    f.services
        .routing
        .fire_timer(f.peer.now_ms())
        .await
        .unwrap();
    // An attempt that waits for an answer counts as settled.
    fake.wait_for_calls(4).await;
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    assert_eq!(fake.asked().len(), 4);

    let exchanges = with_fixed_ids(&job, f.routing_fake.exchanges());
    let asked = requests(&exchanges, "route.account_for");
    assert_eq!(asked.len(), 3);
    let second = asked[1]["admission_id"].as_str().unwrap();
    assert_eq!(
        asked[1]["other_key"]["admission_id"],
        asked[0]["admission_id"]
    );
    assert_eq!(asked[2]["mode"], "renew");
    assert_eq!(asked[2]["admission_id"], format!("{second}/renew/1"));
    let released = requests(&exchanges, "route.account_release");
    assert_eq!(
        released,
        [&json!({"admission_id": asked[0]["admission_id"]})]
    );
    for report in requests(&exchanges, "route.account_observe") {
        assert_eq!(report["admission_id"], second);
    }
    exchanges
}

async fn no_key_left() -> Vec<Value> {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Refuse {
            limit: key_limit("fixture-credential"),
        },
        Verdict::Refuse {
            limit: key_limit("second-reference"),
        },
    ]);
    let engine = transcribing();
    let f = two_keys(engine.clone(), &fake).await;
    let job = f.submit().await;
    f.settle().await;
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert_eq!(
        f.status(&job).await.failure.unwrap().code,
        "spend_limit_reached"
    );

    let exchanges = with_fixed_ids(&job, f.routing_fake.exchanges());
    let asked = requests(&exchanges, "route.account_for");
    assert_eq!(asked.len(), 3);
    assert_eq!(
        asked[2]["other_key"]["admission_id"],
        asked[1]["admission_id"]
    );
    assert_eq!(
        asked[2]["other_key"]["limited_keys"],
        json!(["fixture-credential", "second-reference"])
    );
    exchanges
}

#[tokio::test(start_paused = true)]
async fn other_key_samples_replay_the_requests_to_routing() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/other-key-v1");
    let pretty =
        |value: &[Value]| (serde_json::to_string_pretty(value).unwrap() + "\n").into_bytes();
    let mut files = BTreeMap::from([
        ("README.md", fs::read(directory.join("README.md")).unwrap()),
        ("changed_key.json", pretty(&changed_key().await)),
        ("no_key_left.json", pretty(&no_key_left().await)),
    ]);
    let checksums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.insert("SHA256SUMS", checksums.into_bytes());
    if std::env::var(REGENERATE).as_deref() == Ok("1") {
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
        assert_eq!(fs::read(directory.join(name)).unwrap(), bytes, "{name}");
    }
}
