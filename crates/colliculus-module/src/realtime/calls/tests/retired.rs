//! Start-up over the rows an earlier version kept of `openai_realtime` calls and
//! phone dictation. `test-vectors/retired-calls-v1` holds rows it wrote itself.

use super::openai_live::token::{allow, LiveFixture, AGENT, PRINCIPAL, TTL};
use super::*;
use crate::budget::tests::Fake as BudgetFake;
use colliculus_core::store::Store;

const READER: &str = "reserved:astrocyte";
/// The rows' own time, in which the running calls started and the others ended.
const ENDED_AT: u64 = 61_000;
const MONTH: u64 = 30 * 24 * 60 * 60 * 1_000;

fn rows() -> Value {
    serde_json::from_str(include_str!(
        "../../../../test-vectors/retired-calls-v1/records.json"
    ))
    .unwrap()
}

fn insert_record(store: &Store, row: &Value) {
    store
        .connection()
        .execute(
            "INSERT INTO realtime_records(kind,principal,work_id,record_id,body)
             VALUES (?1,?2,?3,?4,?5)",
            (
                row["kind"].as_str(),
                row["principal"].as_str(),
                row["work_id"].as_str(),
                row["record_id"].as_str(),
                serde_json::to_vec(&row["body"]).unwrap(),
            ),
        )
        .unwrap();
}

/// A running call of the retired protocol, under another caller and call id.
pub(super) fn insert(calls: &Calls, principal: &str, call: &str) {
    let mut row = rows()["realtime_records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["work_id"] == "open-voice-call")
        .unwrap()
        .clone();
    row["principal"] = json!(principal);
    row["work_id"] = json!(call);
    row["body"]["usage"]["principal"] = json!(principal);
    row["body"]["usage"]["call_id"] = json!(call);
    row["body"]["work"]["Call"]["binding"]["request"]["call_id"] = json!(call);
    row["body"]["work"]["Call"]["binding"]["answer"]["call_id"] = json!(call);
    insert_record(&calls.inputs.store.lock().unwrap(), &row);
}

fn insert_all(store: &Store) {
    let rows = rows();
    let list = |table: &str| rows[table].as_array().unwrap().clone();
    for row in list("realtime_records") {
        insert_record(store, &row);
    }
    for row in list("realtime_ended_calls") {
        store
            .connection()
            .execute(
                "INSERT INTO realtime_ended_calls(principal,call_id,answer,ended_at_ms)
                 VALUES (?1,?2,?3,?4)",
                (
                    row["principal"].as_str(),
                    row["call_id"].as_str(),
                    serde_json::to_vec(&row["answer"]).unwrap(),
                    row["ended_at_ms"].as_i64(),
                ),
            )
            .unwrap();
    }
    for row in list("usage_entries") {
        store
            .connection()
            .execute(
                "INSERT INTO usage_entries(seq,record_id,bytes,written_at_ms)
                 VALUES (?1,?2,?3,?4)",
                (
                    row["seq"].as_i64(),
                    row["record_id"].as_str(),
                    serde_json::to_vec(&row["bytes"]).unwrap(),
                    row["written_at_ms"].as_i64(),
                ),
            )
            .unwrap();
    }
}

async fn request(
    handler: &crate::service::Handler,
    principal: &str,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    match handler.request_as(principal, &body).await {
        subc_client_rs::HandlerOutcome::Response(bytes) => {
            Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].take())
        }
        subc_client_rs::HandlerOutcome::ErrorWithDetail { code, .. } => Err(code),
        other => panic!("{method}: unexpected outcome {other:?}"),
    }
}

async fn feed(handler: &crate::service::Handler) -> Vec<Value> {
    let page = request(
        handler,
        READER,
        "usage.read",
        json!({"after_seq":0,"limit":100}),
    )
    .await
    .unwrap();
    page["entries"].as_array().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn startup_over_old_calls_ends_them_with_every_charge_and_later_deletes_them() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    insert_all(&f.calls.inputs.store.lock().unwrap());
    f.advance(ENDED_AT);
    let handler = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL).await;

    // The charges already in the feed stand as they were, and the two running calls
    // add what they had recorded, the voice call for both models it paid.
    let entries = feed(&handler).await;
    let old = rows();
    let before: Vec<_> = old["usage_entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["bytes"].clone())
        .collect();
    let records: Vec<_> = entries.iter().map(|e| e["record"].clone()).collect();
    assert_eq!(records[..3], before[..]);
    let mut added: Vec<_> = old["realtime_records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| &row["body"])
        .filter(|body| body["terminal"] == false)
        .flat_map(|body| [&body["usage"], &body["transcription_usage"]])
        .filter(|usage| usage.is_object())
        .map(|usage| {
            let mut usage = usage.clone();
            usage["status"] = json!("ended");
            usage["finished_at_ms"] = json!(f.calls.now());
            usage
        })
        .collect();
    assert_eq!(added.len(), 3);
    let by_id = |record: &Value| record["record_id"].as_str().unwrap().to_owned();
    let mut published = records[3..].to_vec();
    added.sort_by_key(by_id);
    published.sort_by_key(by_id);
    assert_eq!(published, added);

    // Only the running calls still held an admission; every session for quick
    // questions ends, also the one the old version left behind.
    until(|| {
        old["realtime_records"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| {
                f.calls
                    .store
                    .retired_call(PRINCIPAL, row["work_id"].as_str().unwrap())
                    .unwrap()
                    .is_some_and(|record| {
                        record.terminal && !record.cleanup_pending && record.forks.is_empty()
                    })
            })
    })
    .await;
    assert_eq!(f.routes("run_finished"), 2);
    assert_eq!(f.runner_calls("session.fork_end"), 2);
    assert_eq!(f.lane.in_use(), 0);

    // A phone that still asks about such a call learns that it has ended.
    for row in old["realtime_records"].as_array().unwrap() {
        let call = row["work_id"].as_str().unwrap();
        assert_eq!(
            request(
                &handler,
                PRINCIPAL,
                "realtime.call_ended",
                json!({"call_id":call})
            )
            .await,
            Ok(json!({"call_id":call,"status":"ended"}))
        );
        let watch = f
            .calls
            .watch(PRINCIPAL, WatchRequest::new(call.into()))
            .unwrap();
        assert_eq!(watch.initial.event_type, WatchType::Ended);
        let start = json!({"call_id":call,"token_ref":"example","vendor_session_id":"example"});
        let token = json!({"call_id":call,"agent_id":AGENT,"purpose":"voice_front",
            "model":colliculus_engines::openai_live::MODEL,"decision_id":"invented-decision",
            "protocols":["openai_live"]});
        for (method, params) in [("realtime.call_started", start), ("realtime.token", token)] {
            assert_eq!(
                request(&handler, PRINCIPAL, method, params).await,
                Err("call_id_reuse".into())
            );
        }
    }

    // Another start changes nothing, and neither did any of these requests.
    f.calls.recover().await.unwrap();
    assert_eq!(feed(&handler).await, entries);
    {
        let store = f.calls.inputs.store.lock().unwrap();
        let migrations: i64 = store
            .connection()
            .query_row("SELECT count(*) FROM colliculus_migrations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(migrations, 19, "an older version must still open the store");
    }

    // A month after their end the rows are deleted like any other call's.
    f.advance(MONTH + 60_000);
    f.calls.fire_timer(f.calls.now()).await.unwrap();
    let left: i64 = f
        .calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT (SELECT count(*) FROM realtime_records)
                + (SELECT count(*) FROM realtime_ended_calls)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
    f.calls.shutdown().await;
}
