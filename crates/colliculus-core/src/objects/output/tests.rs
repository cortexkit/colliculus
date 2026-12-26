use super::*;
use crate::{clock::Clock, objects::Objects, store::Store};
use cortexkit_role_media::{
    jobs::{ImageOutput, SynthesizeOutput, TranscribeOutput},
    objects::ReadRequest,
};
use std::sync::{Arc, Mutex};

struct ZeroClock;
impl Clock for ZeroClock {
    fn now_ms(&self) -> u64 {
        0
    }
}

fn objects() -> Objects {
    let mut store = Store::in_memory().unwrap();
    store.migrate(crate::objects::migrations()).unwrap();
    Objects::new(Arc::new(Mutex::new(store)), Arc::new(ZeroClock))
}

fn inline(bytes: &[u8]) -> MediaValue {
    MediaValue::new(
        "audio/wav".into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
}

async fn read(objects: &Objects, value: &MediaValue) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < value.bytes as usize {
        let answer = objects
            .read(
                "alice",
                ReadRequest::new(value.object_id.clone().unwrap(), bytes.len() as u64, 65_536),
            )
            .await
            .unwrap();
        let chunk = STANDARD.decode(answer.data).unwrap();
        assert!(!chunk.is_empty());
        bytes.extend(chunk);
    }
    bytes
}

#[tokio::test]
async fn oversized_media_is_chunk_readable_and_keeps_its_facts() {
    let objects = objects();
    let bytes: Vec<_> = (0..2_200_000).map(|i| (i % 251) as u8).collect();
    let original = inline(&bytes).with_duration_ms(1_000);
    let output = objects
        .prepare_output(
            "alice",
            "job",
            JobOutput::Synthesize(SynthesizeOutput::new(original.clone())),
        )
        .await
        .unwrap();
    let JobOutput::Synthesize(output) = output else {
        panic!("synthesis shape changed")
    };
    assert!(output.audio.data.is_none());
    assert!(output.audio.object_id.is_some());
    assert_eq!(output.audio.sha256, original.sha256);
    assert_eq!(output.audio.duration_ms, Some(1_000));
    assert_eq!(read(&objects, &output.audio).await, bytes);
    assert!(objects
        .read(
            "bob",
            ReadRequest::new(output.audio.object_id.unwrap(), 0, 1)
        )
        .await
        .is_err());
}

#[tokio::test]
async fn encoded_budget_externalizes_largest_inline_value_first() {
    let objects = objects();
    let large = inline(&vec![2; 1_600_000]).with_width(10).with_height(20);
    let small = inline(&vec![1; 1_000_000]).with_width(2).with_height(3);
    let output = objects
        .prepare_output(
            "alice",
            "job",
            JobOutput::Image(ImageOutput::new(vec![small.clone(), large])),
        )
        .await
        .unwrap();
    assert!(serde_json::to_vec(&output).unwrap().len() <= MESSAGE_MAX);
    let JobOutput::Image(output) = output else {
        panic!("image shape changed")
    };
    assert_eq!(output.images[0], small);
    assert!(output.images[1].object_id.is_some());
    assert_eq!(output.images[1].width, Some(10));
}

#[tokio::test]
async fn oversized_non_media_output_is_preserved_as_whole_json() {
    let objects = objects();
    let original = JobOutput::Transcribe(TranscribeOutput::new(
        "x".repeat(MESSAGE_MAX + 1),
        vec![],
        false,
    ));
    let output = objects
        .prepare_output("alice", "job", original.clone())
        .await
        .unwrap();
    assert!(serde_json::to_vec(&output).unwrap().len() <= MESSAGE_MAX);
    let JobOutput::Object(output) = output else {
        panic!("missing whole-output object")
    };
    assert_eq!(output.output_object.mime, "application/json");
    assert_eq!(
        serde_json::from_slice::<JobOutput>(&read(&objects, &output.output_object).await).unwrap(),
        original
    );
}

#[tokio::test]
async fn output_is_stored_in_one_step_and_only_with_the_digest_it_claims() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(crate::objects::migrations()).unwrap();
    // Complete bytes need no staged upload, which a failure could leave behind.
    store
        .connection()
        .execute_batch(
            "CREATE TRIGGER no_uploads BEFORE INSERT ON object_uploads
             BEGIN SELECT RAISE(ABORT, 'staged'); END;",
        )
        .unwrap();
    let store = Arc::new(Mutex::new(store));
    let objects = Objects::new(store.clone(), Arc::new(ZeroClock));
    let large = inline(&vec![3; CHUNK_MAX as usize * 2 + 1]);
    let mut wrong = large.clone();
    wrong.sha256 = "0".repeat(64);
    let synthesize = |value| JobOutput::Synthesize(SynthesizeOutput::new(value));
    let error = objects
        .prepare_output("alice", "job", synthesize(wrong))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_output");
    let count = |table: &str| -> i64 {
        store
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    };
    assert_eq!(count("object_ids"), 0);

    objects
        .prepare_output("alice", "job", synthesize(large))
        .await
        .unwrap();
    assert_eq!(count("object_values"), 1);
    assert_eq!(count("object_chunks"), 3);
    assert_eq!(count("object_job_references WHERE ended_at IS NULL"), 1);
}
