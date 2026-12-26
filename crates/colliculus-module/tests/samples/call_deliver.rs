//! Records the finished GPT-Live call's outgoing management requests.

use super::{gpt_live as gpt, harness::Harness};
use colliculus_module::peers::{
    fake::{CallDeliveryFake, RunnerReply},
    voice_call_delivery::{Route, METHOD},
};
use cortexkit_role_media_conformance::subject::MediaSubject;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

const REGENERATE: &str = "COLLICULUS_REGENERATE_CALL_DELIVER_SAMPLES";
const START_MS: u64 = 1_800_000_000_000;

fn advance_clock(subject: &Harness, ms: u64) {
    subject
        .fixtures
        .routing
        .read()
        .unwrap()
        .peer()
        .advance_clock(ms);
}

async fn request(peer: &CallDeliveryFake, index: usize) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(call) = peer.wire.calls().get(index) {
                assert_eq!(call.method, METHOD);
                break json!({"method": call.method, "params": call.params});
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the module sent the handover")
}

async fn call(with_card: bool) -> (Value, Option<Value>) {
    let subject = gpt::subject().await;
    let peer = Arc::new(CallDeliveryFake::new(Route::Coordinate(
        "example-coordination".into(),
    )));
    let accepted = RunnerReply::Answer(json!({"accepted": true, "duplicate": with_card}));
    let replies = if with_card {
        vec![RunnerReply::Unavailable, accepted]
    } else {
        vec![accepted]
    };
    peer.wire.script(METHOD, replies);
    *subject.fixtures.call_delivery.write().unwrap() = Some(peer.clone());
    if with_card {
        subject.fixtures.display.script(
            "display.write",
            vec![RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec())],
        );
    }
    subject.restart().await.unwrap();
    advance_clock(&subject, START_MS);
    gpt::mint(&subject, "handover_setup", gpt::offer("1")).await;
    gpt::vendor_event(
        &subject,
        json!({
            "type": "session.input_transcript.delta", "event_id": "example-line-1",
            "delta": "Please publish the release.", "start_ms": 1_000, "end_ms": 1_900
        }),
    );
    advance_clock(&subject, 12_000);
    gpt::ended(&subject, "handover_end", None).await;
    let first = request(&peer, 0).await;
    assert_eq!(first["params"].get("notice_record").is_some(), with_card);
    assert_eq!(first["params"]["said_at_ms"], START_MS + 12_000);
    let repeated = if with_card {
        advance_clock(&subject, 5_000);
        tokio::time::advance(Duration::from_secs(5)).await;
        let repeated = request(&peer, 1).await;
        assert_eq!(repeated, first);
        Some(repeated)
    } else {
        None
    };
    subject.shutdown().await.unwrap();
    (first, repeated)
}

#[tokio::test(start_paused = true)]
async fn voice_call_deliver_samples_replay_the_finished_calls_handover() {
    let (with_card, repeated) = call(true).await;
    let (without_card, _) = call(false).await;
    let files: BTreeMap<_, _> = [
        ("with-card.json", with_card),
        ("without-card.json", without_card),
        ("repeated.json", repeated.unwrap()),
    ]
    .into_iter()
    .map(|(name, sample)| {
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        (name.to_owned(), bytes)
    })
    .collect();
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/voice-call-deliver-v1");
    gpt::replay(&directory, REGENERATE, files);
}
