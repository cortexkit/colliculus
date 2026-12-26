use super::*;
use crate::{peers::fake::RecordingContextInputs, peers::PeerError};
use colliculus_core::{
    store::Store,
    usage::{Usage, UsageService},
};
use cortexkit_role_media::usage::{UsageAckRequest, UsageReadAnswer, UsageReadRequest};
use serde_json::json;
use std::sync::Mutex;

const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
const SWEEP_MS: u64 = 30 * DAY_MS + 2;
const READER: &str = "reserved:astrocyte";

async fn usage_with_entries(peers: &RecordingContextInputs, insert: &str) -> Usage {
    let mut store = Store::in_memory().unwrap();
    crate::service::migrate(&mut store).unwrap();
    store.connection().execute_batch(insert).unwrap();
    let usage = Usage::for_spending_tracker(Arc::new(Mutex::new(store)))
        .with_reader_presence(Arc::new(UsageReaderCatalog(Arc::new(peers.clone()))));
    usage.startup().await.unwrap();
    usage
}

async fn read(usage: &Usage, after: u64) -> UsageReadAnswer {
    usage
        .read(READER, UsageReadRequest::new(10).with_after_seq(after))
        .await
        .unwrap()
}

fn calls(peers: &RecordingContextInputs) -> Vec<String> {
    peers.calls().into_iter().map(|call| call.method).collect()
}

#[tokio::test]
async fn prunes_old_unacknowledged_usage_when_reader_is_absent() {
    let peers = RecordingContextInputs::new();
    peers.script(
        "catalog_list",
        vec![Ok(json!({"modules": [{
            "module_id": "other-module", "nonce_verified": true, "capabilities": ["budget/v1"],
        }]}))],
    );
    peers.script("supervisor_list", vec![Ok(json!({"modules": []}))]);
    let usage = usage_with_entries(
        &peers,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1001)
         INSERT INTO usage_entries(bytes,written_at_ms) SELECT x'ff',1 FROM n;
         INSERT INTO usage_entries(bytes,written_at_ms) VALUES (x'ff',2), (x'ff',3);",
    )
    .await;
    let before = read(&usage, 0).await;
    assert_eq!(before.entries[0].seq, 1);
    assert_eq!(before.feed.as_ref().unwrap().head_seq, 1003);

    usage.fire_timer(SWEEP_MS).await.unwrap();

    let page = read(&usage, 0).await;
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.seq)
            .collect::<Vec<_>>(),
        [1002, 1003]
    );
    assert_eq!(page.last_seq, Some(1003));
    assert_eq!(page.feed, before.feed);
    assert_eq!(usage.bus_next().await.unwrap().unwrap().seq, 1002);
    assert_eq!(
        usage
            .ack(READER, UsageAckRequest::new(0))
            .await
            .unwrap()
            .acked_through_seq,
        0
    );
    assert_eq!(
        usage
            .ack(READER, UsageAckRequest::new(1002))
            .await
            .unwrap()
            .acked_through_seq,
        1002
    );
    assert_eq!(read(&usage, 0).await.entries[0].seq, 1003);
    assert!(usage.ack(READER, UsageAckRequest::new(1004)).await.is_err());
    assert_eq!(calls(&peers), ["catalog_list", "supervisor_list"]);
}

#[tokio::test]
async fn an_incomplete_catalog_cannot_prune_unread_usage() {
    let peers = RecordingContextInputs::new();
    peers.script(
        "catalog_list",
        vec![
            Ok(json!({"modules": [], "catalog_complete": false})),
            Ok(json!({"modules": [], "catalog_complete": true})),
        ],
    );
    peers.script("supervisor_list", vec![Ok(json!({"modules": []}))]);
    let usage = usage_with_entries(
        &peers,
        "INSERT INTO usage_entries(bytes,written_at_ms) VALUES (x'ff',1);",
    )
    .await;

    usage.fire_timer(SWEEP_MS).await.unwrap();
    assert_eq!(read(&usage, 0).await.last_seq, Some(1));

    usage.fire_timer(SWEEP_MS + DAY_MS).await.unwrap();
    assert!(read(&usage, 0).await.entries.is_empty());
    assert_eq!(calls(&peers), ["catalog_list", "catalog_list"]);
}

#[tokio::test]
async fn each_due_sweep_checks_if_the_reader_is_still_installed() {
    let peers = RecordingContextInputs::new();
    let none = json!({"modules": []});
    peers.script(
        "catalog_list",
        vec![
            Ok(json!({"modules": [{"module_id": "astrocyte", "nonce_verified": false}]})),
            Ok(json!({"modules": [{
                "module_id": "astrocyte", "state": "restarting", "nonce_verified": false,
            }]})),
            Ok(none.clone()),
            Ok(none.clone()),
            Ok(none.clone()),
        ],
    );
    peers.script(
        "supervisor_list",
        vec![
            Ok(json!({"modules": [{
                "module_id": "astrocyte", "state": "stopped", "enabled": false,
                "configured_enabled": true, "live": false,
            }]})),
            Ok(json!({"modules": [{
                "module_id": "astrocyte", "state": "disabled", "enabled": false,
                "configured_enabled": false, "live": false,
            }]})),
            Ok(none),
        ],
    );
    let usage = usage_with_entries(
        &peers,
        "INSERT INTO usage_entries(bytes,written_at_ms) VALUES (x'ff',1);",
    )
    .await;

    usage.fire_timer(SWEEP_MS).await.unwrap();
    assert_eq!(read(&usage, 0).await.last_seq, Some(1));
    usage.fire_timer(SWEEP_MS + 1).await.unwrap();
    assert_eq!(calls(&peers), ["catalog_list"]);
    for day in 1..=3 {
        usage.fire_timer(SWEEP_MS + day * DAY_MS).await.unwrap();
        assert_eq!(
            read(&usage, 0).await.last_seq,
            Some(1),
            "sweep on day {day}"
        );
    }
    usage.fire_timer(SWEEP_MS + 4 * DAY_MS).await.unwrap();
    assert!(read(&usage, 0).await.entries.is_empty());
    assert_eq!(calls(&peers)[..2], ["catalog_list", "catalog_list"]);
    assert_eq!(
        calls(&peers)[2..],
        ["catalog_list", "supervisor_list"].repeat(3)
    );
}

#[tokio::test]
async fn missing_or_ambiguous_lookup_keeps_old_unacknowledged_usage() {
    let peers = RecordingContextInputs::new();
    let malformed = json!({"modules": [{"module_id": null}]});
    let none = json!({"modules": []});
    peers.script(
        "catalog_list",
        vec![
            Err(PeerError::Unavailable),
            Ok(malformed),
            Ok(none.clone()),
            Ok(none),
        ],
    );
    peers.script(
        "supervisor_list",
        vec![
            Err(PeerError::Unavailable),
            Ok(json!({"modules": [{"module_id": "other"}, {"module_id": "other"}]})),
        ],
    );
    let usage = usage_with_entries(
        &peers,
        "INSERT INTO usage_entries(bytes,written_at_ms) VALUES (x'ff',1), (x'ff',1);",
    )
    .await;
    usage.ack(READER, UsageAckRequest::new(1)).await.unwrap();

    for day in 0..4 {
        usage.fire_timer(SWEEP_MS + day * DAY_MS).await.unwrap();
        assert_eq!(
            usage.bus_next().await.unwrap().unwrap().seq,
            2,
            "sweep on day {day}"
        );
    }
    assert_eq!(
        calls(&peers),
        [
            "catalog_list",
            "catalog_list",
            "catalog_list",
            "supervisor_list",
            "catalog_list",
            "supervisor_list",
        ]
    );
}
