use super::*;
use crate::{
    store::Store,
    usage::{Usage, UsageService},
};
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    realtime::{CallStartedAnswer, CallStartedRequest, CallStatus},
    usage::*,
};
use cortexkit_role_routing::account::*;
use rusqlite::params;
use std::sync::{Arc, Mutex};

mod prune;

struct Fixture {
    db: Arc<Mutex<Store>>,
    live: RealtimeStore,
}

impl Fixture {
    fn new() -> Self {
        Self::open(Store::in_memory().unwrap())
    }

    fn open(mut db: Store) -> Self {
        db.migrate(crate::jobs::migrations()).unwrap();
        db.migrate(crate::routing::migrations()).unwrap();
        db.migrate(crate::usage::migrations()).unwrap();
        db.migrate(migrations()).unwrap();
        let db = Arc::new(Mutex::new(db));
        Self {
            live: RealtimeStore::new(db.clone()),
            db,
        }
    }

    fn stream(&self, id: &str, started: bool) -> Record {
        let row = self
            .live
            .begin_stream(template(id, false), admission(), base())
            .unwrap();
        if started {
            self.live.mark_stream_started(&row.usage.record_id).unwrap()
        } else {
            row
        }
    }

    /// A running call of the retired protocol.
    fn call(&self, id: &str) -> Record {
        self.call_with(id, |_| {})
    }

    /// The row an earlier version wrote for a call of the retired protocol, with
    /// members this version no longer reads.
    fn call_with(&self, id: &str, change: impl FnOnce(&mut serde_json::Value)) -> Record {
        let side = serde_json::json!({"total": null, "missing_total": false, "degraded": false});
        let mut body = serde_json::json!({
            "usage": template(id, true),
            "transcription_model": "invented-transcription-model",
            "transcription_usage": null,
            "response_totals": {"input": side, "output": side},
            "admission": admission(),
            "base_url": base(),
            "renewal_sequence": 0,
            "work": {"Call": {"binding": binding(id), "ended_answer": null}},
            "terminal": false,
            "cleanup_pending": false,
            "admission_release_attempted": false,
            "admission_released": false,
            "admission_served": false,
            "forks": [],
        });
        change(&mut body);
        self.db
            .lock()
            .unwrap()
            .connection()
            .execute(
                "INSERT INTO realtime_records(kind,principal,work_id,record_id,body)
                 VALUES ('call','alice',?1,?2,?3)",
                params![
                    id,
                    body["usage"]["record_id"].as_str(),
                    serde_json::to_vec(&body).unwrap()
                ],
            )
            .unwrap();
        self.live.retired_call("alice", id).unwrap().unwrap()
    }

    fn entries(&self) -> Vec<(i64, UsageRecord)> {
        let db = self.db.lock().unwrap();
        let mut statement = db
            .connection()
            .prepare("SELECT seq,bytes FROM usage_entries ORDER BY seq")
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get::<_, Vec<u8>>(1)?)))
            .unwrap()
            .map(|row| {
                let (seq, bytes) = row.unwrap();
                (seq, serde_json::from_slice(&bytes).unwrap())
            })
            .collect()
    }
}

fn base() -> String {
    "http://127.0.0.1:8123/v1".into()
}

/// A call that talked: it also paid a second model that wrote down the words.
fn voice(f: &Fixture, measurements: &[Measurement], transcribed: &str) -> Record {
    let mut companion = template("companion", true).with_measurements(vec![seconds(transcribed)]);
    companion.call_id = Some("voice".into());
    companion.model = "invented-transcription-model".into();
    f.call_with("voice", |body| {
        body["usage"]["model"] = "invented-voice-model".into();
        body["usage"]["measurements"] = serde_json::to_value(measurements).unwrap();
        body["transcription_usage"] = serde_json::to_value(companion).unwrap();
    })
}

#[test]
fn recovery_rearms_only_unreleased_terminal_legacy_stream_cleanup() {
    let f = Fixture::new();
    let old = f.stream("legacy", true);
    f.live
        .finish_stream("alice", "legacy", UsageStatus::Done, None, 20)
        .unwrap();
    f.live.clear_cleanup(&old.usage.record_id).unwrap();
    let released = f.stream("released", true);
    f.live
        .finish_stream("alice", "released", UsageStatus::Done, None, 20)
        .unwrap();
    f.live
        .mark_admission_released(&released.usage.record_id)
        .unwrap();
    f.live.clear_cleanup(&released.usage.record_id).unwrap();
    let running = f.stream("interrupted", true);
    assert!(!running.terminal);
    assert!(!running.cleanup_pending);
    let before = f.live.stream("alice", "legacy").unwrap().unwrap();
    let pending = f.live.recover(30).unwrap();
    assert_eq!(pending.len(), 2);
    let legacy = pending
        .iter()
        .find(|record| record.usage.stream_id.as_deref() == Some("legacy"))
        .expect("cleared legacy cleanup must be re-armed");
    assert!(legacy.cleanup_pending);
    assert!(legacy.admission_release_attempted);
    assert_eq!(legacy.usage, before.usage);
    let interrupted = pending
        .iter()
        .find(|record| record.usage.stream_id.as_deref() == Some("interrupted"))
        .unwrap();
    assert!(interrupted.terminal);
    assert_eq!(
        interrupted.usage.failure.as_ref().unwrap().code,
        "module_restarted",
        "the terminal-only legacy selector must preserve running-stream restart handling"
    );
    assert!(
        !f.live
            .stream("alice", "released")
            .unwrap()
            .unwrap()
            .cleanup_pending
    );
}

#[test]
fn recovery_skips_unreadable_or_admissionless_streams_but_not_malformed_calls() {
    let f = Fixture::new();
    let bad = f.stream("unreadable", true);
    let missing = f.stream("admissionless", true);
    let mut body = serde_json::to_value(&missing).unwrap();
    body.as_object_mut().unwrap().remove("admission");
    {
        let db = f.db.lock().unwrap();
        db.connection()
            .execute(
                "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
                params![b"not json".as_slice(), bad.usage.record_id],
            )
            .unwrap();
        db.connection()
            .execute(
                "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
                params![serde_json::to_vec(&body).unwrap(), missing.usage.record_id],
            )
            .unwrap();
    }
    assert!(f.live.recover(30).unwrap().is_empty());
    let call = f.call("malformed");
    f.db.lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
            params![b"not json".as_slice(), call.usage.record_id],
        )
        .unwrap();
    assert_eq!(f.live.recover(40).unwrap_err().code, "storage_unavailable");
}

#[test]
fn call_release_marker_is_durable_and_legacy_records_default_to_unreleased() {
    let f = Fixture::new();
    let call = f.call("release-marker");
    assert!(!call.admission_released);
    assert!(!call.admission_release_attempted);
    assert!(!call.admission_served);
    let mut legacy = serde_json::to_value(&call).unwrap();
    legacy.as_object_mut().unwrap().remove("admission_released");
    legacy.as_object_mut().unwrap().remove("admission_served");
    legacy
        .as_object_mut()
        .unwrap()
        .remove("admission_release_attempted");
    let legacy: Record = serde_json::from_value(legacy).unwrap();
    assert!(!legacy.admission_released);
    assert!(!legacy.admission_release_attempted);
    assert!(!legacy.admission_served);
    f.live
        .mark_admission_release_attempted(&call.usage.record_id)
        .unwrap();
    f.live
        .mark_admission_released(&call.usage.record_id)
        .unwrap();
    let reopened = RealtimeStore::new(f.db.clone());
    let stored = reopened
        .retired_call("alice", "release-marker")
        .unwrap()
        .unwrap();
    assert!(stored.admission_released);
    assert!(stored.admission_release_attempted);
    assert_eq!(stored.usage, call.usage);
    assert_eq!(stored.forks, call.forks);
    reopened
        .mark_admission_released(&call.usage.record_id)
        .unwrap();
    assert!(
        reopened
            .retired_call("alice", "release-marker")
            .unwrap()
            .unwrap()
            .admission_released
    );
}

#[test]
fn companion_feed_failure_rolls_back_both_records_and_ended_answer() {
    let f = Fixture::new();
    let call = voice(&f, &[], "2.5");
    f.db.lock().unwrap().connection().execute_batch(
        "CREATE TRIGGER fail_companion AFTER INSERT ON usage_entries WHEN json_extract(NEW.bytes, '$.model') = 'invented-transcription-model' BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
    ).unwrap();
    assert_eq!(f.live.recover(20).unwrap_err().code, "storage_unavailable");
    assert!(f.entries().is_empty());
    assert!(f
        .live
        .call_ended_answer("alice", "voice")
        .unwrap()
        .is_none());
    assert!(
        !f.live
            .retired_call("alice", "voice")
            .unwrap()
            .unwrap()
            .terminal
    );
    f.db.lock()
        .unwrap()
        .connection()
        .execute_batch("DROP TRIGGER fail_companion")
        .unwrap();
    f.live.recover(21).unwrap();
    let entries = f.entries();
    assert_eq!(entries.len(), 2);
    for (_, usage) in &entries {
        assert_eq!(usage.status, UsageStatus::Ended);
        assert_eq!(usage.finished_at_ms, 21);
        assert_eq!(usage.decision_id, call.usage.decision_id);
        assert_eq!(usage.credential_ref, call.usage.credential_ref);
    }
    assert!(entries[0].1.measurements.is_empty());
    assert_eq!(entries[1].1.model, "invented-transcription-model");
    assert_eq!(entries[1].1.measurements, vec![seconds("2.5")]);
}

#[test]
fn restart_publishes_both_models_and_repairs_missing_companion_without_changing_bytes() {
    let f = Fixture::new();
    let billed = Measurement::new(
        MeasurementRole::Input,
        Unit::Token,
        "7".into(),
        Measure::Billed,
        Source::VendorReply,
    );
    voice(&f, std::slice::from_ref(&billed), "3.203");
    assert!(f.entries().is_empty());
    RealtimeStore::new(f.db.clone()).recover(100).unwrap();
    let before = f.entries();
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].1.measurements, vec![billed]);
    assert_eq!(before[1].1.measurements, vec![seconds("3.203")]);
    assert!(f
        .live
        .call_ended_answer("alice", "voice")
        .unwrap()
        .is_some());
    f.live.recover(200).unwrap();
    assert_eq!(f.entries(), before);
    // An older writer may have persisted a terminal call but omitted its companion feed entry.
    f.db.lock().unwrap().connection().execute_batch("DROP TRIGGER usage_entries_no_delete; DELETE FROM usage_entries WHERE json_extract(bytes, '$.model') = 'invented-transcription-model';").unwrap();
    assert_eq!(f.entries().len(), 1);
    f.live.recover(300).unwrap();
    let repaired = f.entries();
    assert_eq!(repaired.len(), 2);
    assert_eq!(repaired[0], before[0]);
    assert_eq!(repaired[1].1, before[1].1);
    f.live.recover(400).unwrap();
    assert_eq!(f.entries(), repaired);
}

#[tokio::test]
async fn restart_does_not_republish_pruned_calls_or_streams() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let f = Fixture::open(Store::open(&path).unwrap());
    f.call("old-call");
    f.live.recover(20).unwrap();
    f.stream("old-stream", true);
    f.live
        .finish_stream("alice", "old-stream", UsageStatus::Done, None, 21)
        .unwrap();
    let usage = Usage::new(f.db.clone(), "reader".into());
    usage.ack("reader", UsageAckRequest::new(2)).await.unwrap();
    let now = crate::usage::RETENTION_MS + 22;
    usage.fire_timer(now).await.unwrap();
    assert!(f.entries().is_empty());
    drop(usage);
    drop(f);

    let f = Fixture::open(Store::open(&path).unwrap());
    f.live.recover(now).unwrap();
    assert!(f.entries().is_empty());
}

#[test]
fn legacy_records_default_forks_and_cleanup_waits_for_every_target() {
    let f = Fixture::new();
    let forks: Vec<_> = ["runner-a", "runner-b"]
        .into_iter()
        .map(|runner| ForkRecord {
            fork_id: "same-id-on-different-runners".into(),
            target: crate::context::HeadSession {
                runner_module: runner.into(),
                harness: "invented-harness".into(),
                session: "invented-session".into(),
                residence_epoch: 1,
            },
        })
        .collect();
    let row = f.call_with("fork-call", |body| {
        body["forks"] = serde_json::to_value(&forks).unwrap();
    });
    let mut legacy = serde_json::to_value(&row).unwrap();
    legacy.as_object_mut().unwrap().remove("forks");
    legacy
        .as_object_mut()
        .unwrap()
        .remove("transcription_usage");
    assert!(serde_json::from_value::<Record>(legacy)
        .unwrap()
        .forks
        .is_empty());
    f.live.recover(100).unwrap();
    f.live.clear_cleanup(&row.usage.record_id).unwrap();
    assert!(
        f.live
            .retired_call("alice", "fork-call")
            .unwrap()
            .unwrap()
            .cleanup_pending
    );
    f.live
        .remove_fork(&row.usage.record_id, &forks[0], 250)
        .unwrap();
    let pending = f.live.recover(200).unwrap();
    assert_eq!(pending[0].forks, vec![forks[1].clone()]);
    f.live.clear_cleanup(&row.usage.record_id).unwrap();
    assert!(
        f.live
            .retired_call("alice", "fork-call")
            .unwrap()
            .unwrap()
            .cleanup_pending
    );
    f.live
        .remove_fork(&row.usage.record_id, &forks[1], 250)
        .unwrap();
    f.live.clear_cleanup(&row.usage.record_id).unwrap();
    assert!(f.live.recover(300).unwrap().is_empty());
}

fn admission() -> AccountForAnswer {
    AccountForAnswer::new(
        Admission {
            id: "invented-admission".into(),
            state: "admitted".into(),
        },
        Account {
            provider: "openai".into(),
            account_id: "invented-account".into(),
            credential_id: "invented-credential".into(),
            method: "api_key".into(),
        },
        AccountPin::new(
            "invented-pin",
            1,
            20_000,
            10_000,
            10_000,
            AccountMode::Admit,
        ),
        AccountReason {
            code: AccountReasonCode::Decision,
            decision_id: "invented-decision".into(),
            policy_version: "1".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "fresh".into(),
        },
    )
}

fn template(id: &str, call: bool) -> UsageRecord {
    let mut record = UsageRecord::new(
        format!("record-{id}"),
        "alice".into(),
        "openai".into(),
        "gpt-live-transcribe".into(),
        ChargeBasis::Vendor,
        UsageStatus::Cancelled,
    )
    .with_times(10, 10)
    .with_decision_id("invented-decision".into())
    .with_credential_ref("invented-credential".into())
    .with_auth_method(AuthMethod::ApiKey);
    if call {
        record.call_id = Some(id.into());
    } else {
        record.stream_id = Some(id.into());
    }
    record
}

fn binding(id: &str) -> CallBinding {
    CallBinding {
        request: CallStartedRequest::new(
            id.into(),
            "invented-opaque-reference".into(),
            "invented-vendor-call".into(),
        ),
        answer: CallStartedAnswer::new(id.into(), "invented-vendor-call".into()),
        vendor_session_id: "invented-vendor-session".into(),
    }
}

fn seconds(quantity: &str) -> Measurement {
    Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        quantity.into(),
        Measure::Billed,
        Source::VendorReply,
    )
}

#[test]
fn terminal_call_usage_and_cleanup_mark_are_one_transaction() {
    let f = Fixture::new();
    f.call("call");
    f.live
        .record_usage("record-call", &[seconds("2.5")])
        .unwrap();
    f.db.lock().unwrap().connection().execute_batch(
        "CREATE TRIGGER fail_usage AFTER INSERT ON usage_entries BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
    ).unwrap();
    let error = f.live.recover(20).unwrap_err();
    assert_eq!(error.code, "storage_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Transient);
    let still_attached = f.live.retired_call("alice", "call").unwrap().unwrap();
    assert!(!still_attached.terminal);
    assert!(!still_attached.cleanup_pending);
    assert!(f.live.call_ended_answer("alice", "call").unwrap().is_none());
    assert!(f.entries().is_empty());
    f.db.lock()
        .unwrap()
        .connection()
        .execute_batch("DROP TRIGGER fail_usage")
        .unwrap();
    f.live.recover(21).unwrap();
    let answer = f.live.end_call("alice", "call", 25).unwrap();
    assert_eq!(answer.status, CallStatus::Ended);
    let ended = f.live.retired_call("alice", "call").unwrap().unwrap();
    assert!(ended.terminal && ended.cleanup_pending);
    assert_eq!(ended.usage.status, UsageStatus::Ended);
    assert_eq!(ended.usage.finished_at_ms, 21);
    let entries = f.entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, 1);
    assert_eq!(entries[0].1.measurements, vec![seconds("2.5")]);
    assert_eq!(entries[0].1, ended.usage);
    assert_eq!(f.live.end_call("alice", "call", 30).unwrap(), answer);
    assert_eq!(f.entries(), entries);
}

#[test]
fn restart_ends_streams_from_persisted_reports_not_audio_or_elapsed_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let f = Fixture::open(Store::open(&path).unwrap());
        f.stream("without-report", true);
        f.stream("with-report", true);
        f.stream("unstarted", false);
        f.live
            .record_usage("record-with-report", &[seconds("1.25")])
            .unwrap();
        assert!(f.entries().is_empty());
    }
    let f = Fixture::open(Store::open(&path).unwrap());
    let pending = f.live.recover(500).unwrap();
    assert_eq!(pending.len(), 3);
    let entries = f.entries();
    assert_eq!(entries.len(), 2);
    for (_, entry) in &entries {
        assert_eq!(entry.status, UsageStatus::Failed);
        assert_eq!(entry.failure.as_ref().unwrap().code, "module_restarted");
        assert_eq!(entry.finished_at_ms, 500);
        check_usage_record(entry).unwrap();
    }
    let empty = entries
        .iter()
        .find(|(_, entry)| entry.stream_id.as_deref() == Some("without-report"))
        .unwrap();
    assert!(empty.1.measurements.is_empty());
    let reported = entries
        .iter()
        .find(|(_, entry)| entry.stream_id.as_deref() == Some("with-report"))
        .unwrap();
    assert_eq!(reported.1.measurements, vec![seconds("1.25")]);
    assert!(f
        .live
        .begin_stream(template("without-report", false), admission(), base())
        .is_err());
    assert_eq!(f.live.recover(900).unwrap(), pending);
    assert_eq!(f.entries(), entries);
    for record in pending {
        f.live
            .mark_admission_released(&record.usage.record_id)
            .unwrap();
        f.live.clear_cleanup(&record.usage.record_id).unwrap();
    }
    assert!(f.live.recover(1000).unwrap().is_empty());
}

#[test]
fn vendor_report_deltas_sum_exactly_and_preserve_observed_dimensions() {
    let f = Fixture::new();
    f.stream("stream", true);
    let observed = Measurement::new(
        MeasurementRole::Input,
        Unit::Token,
        "7".into(),
        Measure::Observed,
        Source::VendorReply,
    );
    f.live
        .record_usage("record-stream", &[seconds("1.20"), observed.clone()])
        .unwrap();
    f.live
        .record_usage("record-stream", &[seconds("2.003")])
        .unwrap();
    let persisted = f.live.stream("alice", "stream").unwrap().unwrap();
    assert_eq!(
        persisted.usage.measurements,
        vec![seconds("3.203"), observed.clone()]
    );
    assert!(f.entries().is_empty());
    f.live
        .finish_stream("alice", "stream", UsageStatus::Done, None, 900_000)
        .unwrap();
    assert_eq!(
        f.entries()[0].1.measurements,
        vec![seconds("3.203"), observed]
    );
    assert!(f
        .live
        .record_usage("record-stream", &[seconds("10")])
        .is_err());
}

#[test]
fn malformed_or_overflowing_report_leaves_prior_totals_unchanged() {
    let f = Fixture::new();
    f.stream("stream", true);
    f.live
        .record_usage("record-stream", &[seconds("9223372036854775807")])
        .unwrap();
    let before = f.live.stream("alice", "stream").unwrap().unwrap();
    for invalid in ["1", "-1", "01", "0.0000000001"] {
        assert!(f
            .live
            .record_usage("record-stream", &[seconds(invalid)])
            .is_err());
        assert_eq!(f.live.stream("alice", "stream").unwrap().unwrap(), before);
    }
}

#[test]
fn calls_without_usage_keep_measurements_empty_on_restart() {
    let f = Fixture::new();
    f.call("call");
    let pending = f.live.recover(80_000).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].usage.status, UsageStatus::Ended);
    assert!(f.entries()[0].1.measurements.is_empty());
    assert!(pending[0].cleanup_pending);
    f.live.clear_cleanup("record-call").unwrap();
    assert!(f.live.recover(80_001).unwrap().is_empty());
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn recovery_repairs_missing_usage_by_record_id_and_retains_terminal_bytes() {
    let f = Fixture::new();
    let mut old = f.call("call");
    old.usage.status = UsageStatus::Ended;
    old.usage.finished_at_ms = 40;
    old.usage.measurements = vec![seconds("4.125")];
    old.terminal = true;
    old.cleanup_pending = true;
    if let Work::Call { ended_answer, .. } = &mut old.work {
        *ended_answer = Some(CallEndedAnswer::new("call".into(), CallStatus::Ended));
    }
    // Simulate a durable terminal row from a writer that omitted the feed entry.
    f.db.lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE realtime_records SET body=?1 WHERE record_id='record-call'",
            [serde_json::to_vec(&old).unwrap()],
        )
        .unwrap();
    assert!(f.entries().is_empty());
    assert_eq!(f.live.recover(100).unwrap(), vec![old.clone()]);
    assert_eq!(f.entries(), vec![(1, old.usage.clone())]);
    assert_eq!(f.live.recover(200).unwrap(), vec![old.clone()]);
    assert_eq!(f.entries(), vec![(1, old.usage)]);
}

#[test]
fn cleanup_survives_repeated_stops_and_replays_do_not_clear_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let f = Fixture::open(Store::open(&path).unwrap());
        f.call("call");
        f.live.recover(20).unwrap();
    }
    for now in [30, 40] {
        let f = Fixture::open(Store::open(&path).unwrap());
        let pending = f.live.recover(now).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].cleanup_pending);
        assert_eq!(pending[0].usage.finished_at_ms, 20);
        assert_eq!(pending[0].base_url, base());
        assert_eq!(
            pending[0].admission.account.credential_id,
            "invented-credential"
        );
        assert_eq!(
            f.live.end_call("alice", "call", now).unwrap().status,
            CallStatus::Ended
        );
        assert!(
            f.live
                .retired_call("alice", "call")
                .unwrap()
                .unwrap()
                .cleanup_pending
        );
        assert_eq!(f.entries().len(), 1);
    }
    let f = Fixture::open(Store::open(&path).unwrap());
    f.live.clear_cleanup("record-call").unwrap();
    assert!(f.live.recover(50).unwrap().is_empty());
    assert_eq!(
        f.live
            .call_ended_answer("alice", "call")
            .unwrap()
            .unwrap()
            .status,
        CallStatus::Ended
    );
}

#[test]
fn unknown_end_is_scoped_tombstone_without_usage_admission_or_cleanup() {
    let f = Fixture::new();
    let answer = f.live.end_call("bob", "call", 10).unwrap();
    assert_eq!(answer, f.live.end_call("bob", "call", 99).unwrap());
    assert!(f.live.retired_call("bob", "call").unwrap().is_none());
    assert!(f.entries().is_empty());
    assert!(f.live.recover(100).unwrap().is_empty());
    let mut other = template("call", true);
    other.principal = "bob".into();
    assert_eq!(
        f.live
            .begin_openai_live(other, admission(), base(), openai_live_setup())
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    f.call("call");
    assert!(f.live.retired_call("alice", "call").unwrap().is_some());
    assert!(f.live.call_ended_answer("alice", "call").unwrap().is_none());
}

#[test]
fn confirmed_binding_and_key_survive_without_any_unattached_token_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let random = || {
        let mut bytes = [0; 32];
        bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        bytes
    };
    let key;
    {
        let f = Fixture::open(Store::open(&path).unwrap());
        key = f.live.token_reference_key(&random()).unwrap();
        assert_eq!(format!("{key:?}"), "TokenReferenceKey([REDACTED])");
        let count: i64 =
            f.db.lock()
                .unwrap()
                .connection()
                .query_row("SELECT count(*) FROM realtime_records", [], |row| {
                    row.get(0)
                })
                .unwrap();
        assert_eq!(count, 0);
        assert!(f.live.recover(20).unwrap().is_empty());
        assert!(f.entries().is_empty());
        f.call("call");
    }
    let f = Fixture::open(Store::open(&path).unwrap());
    assert!(key.as_bytes() == f.live.token_reference_key(&random()).unwrap().as_bytes());
    let record = f.live.retired_call("alice", "call").unwrap().unwrap();
    assert_eq!(
        record.work,
        Work::Call {
            binding: Box::new(binding("call")),
            ended_answer: None
        }
    );
    let stored = serde_json::to_value(&record).unwrap();
    assert!(stored.get("token").is_none());
    assert!(f.live.retired_call("bob", "call").unwrap().is_none());
    f.live.recover(20).unwrap();
    assert_eq!(
        f.live.retired_call("alice", "call").unwrap().unwrap().work,
        Work::Call {
            binding: Box::new(binding("call")),
            ended_answer: Some(CallEndedAnswer::new("call".into(), CallStatus::Ended))
        }
    );
}

#[test]
fn refused_setup_is_discarded_but_started_streams_and_scopes_are_retained() {
    let f = Fixture::new();
    f.stream("stream", false);
    assert!(f
        .live
        .record_usage("record-stream", &[seconds("1")])
        .is_err());
    f.live.discard_stream_setup("alice", "stream").unwrap();
    assert!(f.live.stream("alice", "stream").unwrap().is_none());
    assert!(f.entries().is_empty());
    f.stream("stream", true);
    assert!(f.live.stream("bob", "stream").unwrap().is_none());
    assert!(f.live.discard_stream_setup("alice", "stream").is_err());
    let done = f
        .live
        .finish_stream("alice", "stream", UsageStatus::Done, None, 40)
        .unwrap();
    assert!(done.terminal && done.cleanup_pending);
    assert_eq!(done.usage.status, UsageStatus::Done);
    assert!(f.entries()[0].1.measurements.is_empty());
    let failed = Failure::new(
        "vendor_unavailable".into(),
        RefusalClass::Transient,
        "vendor unavailable".into(),
    );
    assert_eq!(
        f.live
            .finish_stream("alice", "stream", UsageStatus::Failed, Some(failed), 50)
            .unwrap(),
        done
    );
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn renewal_preserves_original_admission_and_pinned_base() {
    let f = Fixture::new();
    f.stream("stream", true);
    let mut renewed = admission();
    renewed.pin.generation = 2;
    renewed.pin.lease_valid_until_ms = 30_000;
    f.live
        .update_admission("record-stream", renewed.clone(), 1)
        .unwrap();
    assert!(f
        .live
        .update_admission("record-stream", renewed.clone(), 1)
        .is_err());
    let pending = f.live.recover(80).unwrap();
    assert_eq!(pending[0].admission, renewed);
    assert_eq!(pending[0].renewal_sequence, 1);
    assert_eq!(pending[0].base_url, base());
}

#[tokio::test]
async fn usage_finalize_accepts_non_job_records_without_job_templates() {
    let f = Fixture::new();
    let usage = Usage::new(f.db.clone(), "reader".into());
    let call = template("call", true).with_times(10, 40);
    let mut ended = call.clone();
    ended.status = UsageStatus::Ended;
    usage.finalize(ended.clone()).await.unwrap();
    ended.measurements = vec![seconds("100")];
    usage.finalize(ended).await.unwrap();
    let mut stream = template("stream", false).with_times(10, 50);
    stream.status = UsageStatus::Done;
    usage.finalize(stream.clone()).await.unwrap();
    assert_eq!(f.entries().len(), 2);
    assert!(f.entries()[0].1.measurements.is_empty());
    assert_eq!(f.entries()[1].1, stream);
    assert_eq!(
        usage
            .read("reader", UsageReadRequest::new(10))
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    assert!(usage.finalize(call).await.is_err());
    let attempts: i64 =
        f.db.lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM usage_attempts", [], |row| row.get(0))
            .unwrap();
    assert_eq!(attempts, 0);
    // A record id cannot be replayed by another principal to shadow their work.
    let mut wrong = template("call", true);
    wrong.status = UsageStatus::Ended;
    wrong.principal = "bob".into();
    assert!(usage.finalize(wrong).await.is_err());
    let count: i64 =
        f.db.lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT count(*) FROM usage_entries WHERE record_id=?1",
                params!["record-call"],
                |row| row.get(0),
            )
            .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn realtime_records_name_their_api_key_payment_whatever_the_caller_set() {
    // Astrocyte leaves a vendor record unpriced unless it says how the vendor was paid.
    let f = Fixture::new();
    let mut stream = template("auth-stream", false);
    stream.auth_method = None;
    let mut call = template("auth-call", true);
    call.auth_method = None;
    let stream = f.live.begin_stream(stream, admission(), base()).unwrap();
    let call = f
        .live
        .begin_openai_live(call, admission(), base(), openai_live_setup())
        .unwrap();
    assert_eq!(stream.usage.auth_method, Some(AuthMethod::ApiKey));
    assert_eq!(call.usage.auth_method, Some(AuthMethod::ApiKey));
}

fn openai_live_setup() -> OpenaiLiveSetup {
    OpenaiLiveSetup {
        agent_id: "invented-agent".into(),
        purpose: cortexkit_role_media::realtime::RealtimePurpose::VoiceFront,
        offer_sha256: "ab".repeat(32),
        fork: live_fork(),
        hold_id: Some(Hold::legacy("invented-hold")),
    }
}

fn live_fork() -> ForkRecord {
    ForkRecord {
        fork_id: "invented-fork".into(),
        target: crate::context::HeadSession {
            runner_module: "invented-runner".into(),
            harness: "invented-harness".into(),
            session: "invented-session".into(),
            residence_epoch: 1,
        },
    }
}

#[test]
fn openai_live_reservation_owns_its_call_id_and_is_left_to_the_module() {
    use cortexkit_role_media::realtime::{CallProtocol, RealtimePurpose};
    let f = Fixture::new();
    let mut usage = template("live", true);
    usage.model = "gpt-live-1.2".into();
    let record = f
        .live
        .begin_openai_live(usage.clone(), admission(), base(), openai_live_setup())
        .unwrap();
    let Work::OpenaiLive(live) = &record.work else {
        panic!("reservation is not an openai_live record");
    };
    assert_eq!(live.model, "gpt-live-1.2");
    assert_eq!(live.agent_id, "invented-agent");
    assert!(!record.terminal);
    assert_eq!(
        f.live.call_protocol("alice", "live").unwrap(),
        Some(CallProtocol::OpenAiLive)
    );
    assert_eq!(f.live.call_protocol("bob", "live").unwrap(), None);
    assert!(f
        .live
        .openai_live_binding("alice", "live")
        .unwrap()
        .is_some());
    assert!(f.live.retired_call("alice", "live").unwrap().is_none());
    assert!(f.live.gemini_binding("alice", "live").unwrap().is_none());
    // The same key can't be reserved again, by another protocol either.
    assert_eq!(
        f.live
            .begin_openai_live(usage, admission(), base(), openai_live_setup())
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    assert_eq!(
        f.live
            .begin_gemini(
                template("live", true),
                admission(),
                base(),
                GeminiSetup {
                    agent_id: "invented-agent".into(),
                    purpose: RealtimePurpose::VoiceFront,
                    fork: live_fork(),
                    hold_id: None,
                }
            )
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    // Only the module may end it: the end of an unknown call refuses and writes nothing.
    assert_eq!(
        f.live.end_call("alice", "live", 20).unwrap_err().code,
        "invalid_usage_record"
    );
    assert!(f.live.call_ended_answer("alice", "live").unwrap().is_none());
    let pending = f.live.recover(30).unwrap();
    assert_eq!(pending.len(), 1);
    assert!(!pending[0].terminal);
    assert!(f.entries().is_empty());
    // A tombstone alone is not a recorded call.
    f.live.end_call("alice", "gone", 40).unwrap();
    assert_eq!(f.live.call_protocol("alice", "gone").unwrap(), None);
    // Only voice-front reservations are accepted.
    let mut dictation = openai_live_setup();
    dictation.purpose = RealtimePurpose::new("dictation");
    assert_eq!(
        f.live
            .begin_openai_live(template("other", true), admission(), base(), dictation)
            .unwrap_err()
            .code,
        "invalid_usage_record"
    );
}

#[test]
fn a_running_call_keeps_every_fork_until_it_is_removed_and_an_ended_one_takes_no_more() {
    let f = Fixture::new();
    let other = ForkRecord {
        fork_id: "invented-second-fork".into(),
        ..live_fork()
    };
    let gemini = GeminiSetup {
        agent_id: "invented-agent".into(),
        purpose: cortexkit_role_media::realtime::RealtimePurpose::VoiceFront,
        fork: live_fork(),
        hold_id: None,
    };
    let gemini = f
        .live
        .begin_gemini(template("gemini", true), admission(), base(), gemini)
        .unwrap();
    for record in [gemini, reserve_live(&f, "live")] {
        let id = &record.usage.record_id;
        f.live.add_fork(id, other.clone(), 30).unwrap();
        f.live.remove_fork(id, &live_fork(), 35).unwrap();
        f.live.add_fork(id, live_fork(), 36).unwrap();
        let ended = match record.work {
            Work::Gemini(_) => f
                .live
                .end_pending_gemini(id, GeminiPendingEnd::CallEnded, None, 40)
                .unwrap()
                .unwrap(),
            _ => {
                let end = OpenaiLiveEnd::default();
                f.live.end_openai_live(id, end, 40).unwrap().0
            }
        };
        assert_eq!(ended.forks, [other.clone(), live_fork()]);
        let refused = f.live.add_fork(id, live_fork(), 50).unwrap_err();
        assert_eq!(refused.code, "call_id_reuse");
        f.live.remove_fork(id, &live_fork(), 60).unwrap();
        let pending = f.live.recover(70).unwrap();
        let row = pending
            .iter()
            .find(|row| &row.usage.record_id == id)
            .unwrap();
        assert_eq!(row.forks, std::slice::from_ref(&other));
    }
}

#[test]
fn openai_live_records_written_before_later_fields_still_decode() {
    let work: Work = serde_json::from_value(serde_json::json!({"OpenaiLive": {}})).unwrap();
    let Work::OpenaiLive(binding) = work else {
        panic!("not an openai_live record");
    };
    assert_eq!(
        binding.purpose,
        cortexkit_role_media::realtime::RealtimePurpose::VoiceFront
    );
    assert!(binding.model.is_empty() && binding.offer_sha256.is_empty());
    assert!(binding.hold_id.is_none() && binding.attached.is_none());
    assert!(binding.ended_answer.is_none() && !binding.lease_end_pending);
    assert!(binding.transcript.is_none());
}

#[test]
fn openai_live_transcript_is_dropped_when_the_previous_version_saves_the_row() {
    // The previous binding had all these members but no conversation checkpoint.
    #[derive(Serialize, Deserialize)]
    struct PreviousBinding {
        agent_id: String,
        purpose: RealtimePurpose,
        model: String,
        offer_sha256: String,
        hold_id: Option<Hold>,
        attached: Option<OpenaiLiveAttach>,
        ended_answer: Option<CallEndedAnswer>,
        #[serde(default)]
        lease_end_pending: bool,
        usage: Option<OpenaiLiveUsage>,
        video_ms: Option<u64>,
        #[serde(default)]
        delegations: Vec<String>,
        #[serde(default)]
        transcript_pending: bool,
    }
    #[derive(Serialize, Deserialize)]
    enum PreviousWork {
        OpenaiLive(Box<PreviousBinding>),
    }
    #[derive(Serialize, Deserialize)]
    struct PreviousRecord {
        work: PreviousWork,
        #[serde(flatten)]
        other: serde_json::Map<String, serde_json::Value>,
    }

    let f = Fixture::new();
    let record = reserve_live(&f, "invented-legacy-call");
    let record_id = &record.usage.record_id;
    let read = || -> Vec<u8> {
        f.db.lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT body FROM realtime_records WHERE record_id = ?1",
                [record_id],
                |row| row.get(0),
            )
            .unwrap()
    };
    let write = |body: Vec<u8>| {
        f.db.lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE realtime_records SET body = ?1 WHERE record_id = ?2",
                params![body, record_id],
            )
            .unwrap();
    };
    write(serde_json::to_vec(&serde_json::from_slice::<PreviousRecord>(&read()).unwrap()).unwrap());
    let current = || {
        f.live
            .openai_live_binding(&record.usage.principal, "invented-legacy-call")
            .unwrap()
            .unwrap()
    };
    assert!(live(&current()).transcript.is_none());

    let words = "the imaginary orchard";
    f.live
        .change_openai_live(
            record_id,
            OpenaiLiveChange::Transcript(OpenaiLiveTranscript {
                lines: vec![OpenaiLiveLine {
                    voice: false,
                    text: words.into(),
                    end_ms: 60,
                    requests: vec![],
                }],
                person_start_ms: Some(0),
                ..Default::default()
            }),
        )
        .unwrap();
    assert!(!format!("{:?}", current()).contains(words));
    assert!(String::from_utf8(read()).unwrap().contains(words));

    let mut previous: PreviousRecord = serde_json::from_slice(&read()).unwrap();
    let PreviousWork::OpenaiLive(binding) = &mut previous.work;
    binding.video_ms = Some(15);
    write(serde_json::to_vec(&previous).unwrap());
    let read_again = current();
    assert_eq!(live(&read_again).video_ms, Some(15));
    assert!(live(&read_again).transcript.is_none());
    assert!(!String::from_utf8(read()).unwrap().contains(words));
}

fn reserve_live(f: &Fixture, call_id: &str) -> Record {
    let mut usage = template(call_id, true);
    usage.model = "gpt-live-1.2".into();
    usage.started_at_ms = 5;
    f.live
        .begin_openai_live(usage, admission(), base(), openai_live_setup())
        .unwrap()
}

fn live(record: &Record) -> &OpenaiLiveBinding {
    match &record.work {
        Work::OpenaiLive(binding) => binding,
        _ => panic!("not an openai_live record"),
    }
}

#[tokio::test(start_paused = true)]
async fn budget_hold_owner_round_trips_the_realtime_record_without_rewriting_bytes() {
    for (owner, stored) in [
        ("astrocyte", "invented-hold"),
        (
            "other-tracker",
            r#"{"owner":"other-tracker","id":"invented-hold"}"#,
        ),
    ] {
        let f = Fixture::new();
        let mut usage = template("live", true);
        usage.model = "gpt-live-1.2".into();
        let expected = Hold {
            owner: owner.into(),
            id: "invented-hold".into(),
        };
        let row = f
            .live
            .begin_openai_live(
                usage,
                admission(),
                base(),
                OpenaiLiveSetup {
                    hold_id: Some(expected.clone()),
                    ..openai_live_setup()
                },
            )
            .unwrap();
        let body = || -> Vec<u8> {
            f.db.lock()
                .unwrap()
                .connection()
                .query_row(
                    "SELECT body FROM realtime_records WHERE record_id=?1",
                    [&row.usage.record_id],
                    |r| r.get(0),
                )
                .unwrap()
        };
        let before = body();
        let text = String::from_utf8(before.clone()).unwrap();
        assert!(text.contains(&format!(
            "\"hold_id\":{}",
            serde_json::to_string(stored).unwrap()
        )));
        let reread = f
            .live
            .openai_live_binding("alice", "live")
            .unwrap()
            .unwrap();
        assert_eq!(live(&reread).hold_id.as_ref(), Some(&expected));
        f.live
            .change_openai_live(
                &row.usage.record_id,
                OpenaiLiveChange::Budget {
                    budget_id: None,
                    hold_id: None,
                },
            )
            .unwrap();
        assert_eq!(body(), before);
    }
}

#[test]
fn openai_live_attach_then_end_publishes_one_incomplete_record_and_tracks_teardown() {
    let f = Fixture::new();
    let reserved = reserve_live(&f, "live");
    let id = reserved.usage.record_id.clone();
    assert_eq!(live(&reserved).hold_id, Some(Hold::legacy("invented-hold")));
    assert_eq!(reserved.forks, [live_fork()]);
    let answer = OpenaiLiveAnswer::new("v=0 invented answer 198.51.100.7".into());
    assert!(!format!("{answer:?}").contains("198.51.100.7"));
    assert_eq!(
        f.live
            .attach_openai_live(&id, Some((String::new(), answer.clone())), 10)
            .unwrap_err()
            .code,
        "invalid_usage_record"
    );
    let attached = f
        .live
        .attach_openai_live(&id, Some(("live_invented".into(), answer.clone())), 10)
        .unwrap();
    assert!(attached.admission_served && !attached.terminal);
    assert_eq!(attached.usage.started_at_ms, 10);
    assert_eq!(
        live(&attached).attached,
        Some(OpenaiLiveAttach {
            vendor_session_id: Some("live_invented".into()),
            answer: Some(answer.clone()),
        })
    );
    assert!(!format!("{attached:?}").contains("198.51.100.7"));
    // A second attach of the same call is refused and changes nothing.
    assert!(f.live.attach_openai_live(&id, None, 11).is_err());

    let failure = Failure::new(
        "vendor_unavailable".into(),
        RefusalClass::Transient,
        "invented".into(),
    );
    let (ended, first) = f
        .live
        .end_openai_live(
            &id,
            OpenaiLiveEnd {
                failure: Some(failure.clone()),
                incomplete: true,
                message: Some(end_message()),
                ..Default::default()
            },
            20,
        )
        .unwrap();
    assert!(first && ended.terminal && ended.cleanup_pending);
    assert!(live(&ended).transcript_pending);
    assert_eq!(ended.end_message.as_deref(), Some(&end_message()));
    let ended_answer = f.live.call_ended_answer("alice", "live").unwrap().unwrap();
    assert_eq!(ended_answer.failure, Some(failure.clone()));
    assert_eq!(live(&ended).ended_answer, Some(ended_answer));
    let entries = f.entries();
    assert_eq!(entries.len(), 1);
    let usage = &entries[0].1;
    assert_eq!(usage.status, UsageStatus::Ended);
    assert!(usage.incomplete && usage.failure.is_none() && usage.measurements.is_empty());
    assert_eq!((usage.started_at_ms, usage.finished_at_ms), (10, 20));
    // A later end changes nothing and writes no second record.
    let (again, first) = f
        .live
        .end_openai_live(&id, OpenaiLiveEnd::default(), 30)
        .unwrap();
    assert!(!first);
    assert_eq!(again.usage.finished_at_ms, 20);
    assert_eq!(f.entries().len(), 1);
    assert!(f.live.attach_openai_live(&id, None, 31).is_err());

    // Each teardown step clears its own mark; the last one clears the record's.
    f.live
        .complete_openai_live_duty(&id, OpenaiLiveDuty::Hold)
        .unwrap();
    f.live
        .complete_openai_live_duty(&id, OpenaiLiveDuty::LeaseEnd)
        .unwrap();
    f.live
        .complete_openai_live_duty(&id, OpenaiLiveDuty::Transcript)
        .unwrap();
    f.live.remove_fork(&id, &live_fork(), 30).unwrap();
    let row = f
        .live
        .openai_live_binding("alice", "live")
        .unwrap()
        .unwrap();
    assert!(row.cleanup_pending);
    f.live.mark_admission_released(&id).unwrap();
    let row = f
        .live
        .openai_live_binding("alice", "live")
        .unwrap()
        .unwrap();
    assert!(!row.cleanup_pending && live(&row).hold_id.is_none());
    assert!(!serde_json::to_string(&row).unwrap().contains(SPOKEN));
    // The message is done, so nothing can bring its text back.
    assert!(f.live.save_end_message(&id, &end_message(), 30).is_err());
    assert!(f.live.recover(40).unwrap().is_empty());
}

const SPOKEN: &str = "invented words";

fn end_message() -> EndMessage {
    EndMessage {
        text: SPOKEN.into(),
        card: serde_json::json!({"lines": [SPOKEN]}),
        sends: vec![EndSend {
            send_id: "invented-end".into(),
            target: live_fork().target,
            failure: None,
        }],
        until_ms: 30,
        delivery: EndDelivery::Undecided,
    }
}

#[test]
fn an_older_build_reads_a_call_whose_message_is_under_way() {
    let f = Fixture::new();
    let id = reserve_live(&f, "live").usage.record_id;
    f.live.attach_openai_live(&id, None, 10).unwrap();
    let end = OpenaiLiveEnd {
        message: Some(end_message()),
        ..Default::default()
    };
    let (ended, _) = f.live.end_openai_live(&id, end, 20).unwrap();
    assert!(!format!("{ended:?}").contains(SPOKEN));
    // What it knows is all there, and what it doesn't is one extra member.
    let mut stored = serde_json::to_value(&ended).unwrap();
    assert!(stored
        .as_object_mut()
        .unwrap()
        .remove("end_message")
        .is_some());
    let mut old: Record = serde_json::from_value(stored).unwrap();
    assert!(live(&old).transcript_pending && old.cleanup_pending);
    old.end_message = ended.end_message.clone();
    assert_eq!(old, ended);
    // Saving goes on from what was reached, also after a restart.
    let mut message = end_message();
    message.sends[0].failure = Some("routing_refused".into());
    f.live.save_end_message(&id, &message, 21).unwrap();
    let pending = f.live.recover(22).unwrap();
    assert_eq!(pending[0].end_message.as_deref(), Some(&message));
    assert!(message.outstanding().is_none());
}

#[test]
fn a_message_written_without_a_delivery_choice_still_opens() {
    let message = end_message();
    let mut stored = serde_json::to_value(&message).unwrap();
    assert!(stored.as_object_mut().unwrap().remove("delivery").is_some());
    let decoded: EndMessage = serde_json::from_value(stored).unwrap();
    assert_eq!(decoded, message);
}

#[test]
fn openai_live_end_before_attach_writes_no_usage() {
    let f = Fixture::new();
    let id = reserve_live(&f, "live").usage.record_id;
    assert_eq!(
        f.live
            .complete_openai_live_duty(&id, OpenaiLiveDuty::Hold)
            .unwrap_err()
            .code,
        "invalid_usage_record"
    );
    let (ended, first) = f
        .live
        .end_openai_live(&id, OpenaiLiveEnd::default(), 20)
        .unwrap();
    assert!(first && ended.terminal);
    assert!(live(&ended).attached.is_none() && live(&ended).lease_end_pending);
    // No conversation happened, so there is no transcript to send.
    assert!(!live(&ended).transcript_pending);
    assert!(f.entries().is_empty());
    assert_eq!(
        f.live
            .call_ended_answer("alice", "live")
            .unwrap()
            .unwrap()
            .failure,
        None
    );
    assert_eq!(
        f.live.attach_openai_live(&id, None, 21).unwrap_err().code,
        "call_id_reuse"
    );
    // Recovery still hands the record back until its teardown is done.
    assert_eq!(f.live.recover(30).unwrap().len(), 1);
}

#[test]
fn openai_live_progress_is_kept_until_the_end_and_never_changes_an_ended_call() {
    let f = Fixture::new();
    let id = reserve_live(&f, "live").usage.record_id;
    f.live.attach_openai_live(&id, None, 10).unwrap();
    let usage = OpenaiLiveUsage {
        active_seconds: Some("12.5".into()),
        paused_seconds: Some("0".into()),
    };
    f.live
        .change_openai_live(&id, OpenaiLiveChange::Usage(usage.clone()))
        .unwrap();
    for handled in ["delegation-a", "delegation-a", "delegation-b"] {
        f.live
            .change_openai_live(&id, OpenaiLiveChange::Delegation(handled))
            .unwrap();
    }
    f.live
        .change_openai_live(&id, OpenaiLiveChange::Video(90_400))
        .unwrap();
    let row = f
        .live
        .change_openai_live(
            &id,
            OpenaiLiveChange::Budget {
                budget_id: Some("invented-budget"),
                hold_id: None,
            },
        )
        .unwrap();
    assert_eq!(live(&row).usage, Some(usage));
    assert_eq!(live(&row).delegations, ["delegation-a", "delegation-b"]);
    assert_eq!(live(&row).video_ms, Some(90_400));
    assert_eq!(
        row.usage.budget_request_id.as_deref(),
        Some("invented-budget")
    );
    // The record already names its hold, so an extension can't replace it.
    assert!(f
        .live
        .change_openai_live(
            &id,
            OpenaiLiveChange::Budget {
                budget_id: None,
                hold_id: Some(&Hold::legacy("other-hold")),
            },
        )
        .is_err());
    // Older ids give way once the cap is reached.
    for n in 0..OPENAI_LIVE_DELEGATIONS_MAX {
        f.live
            .change_openai_live(&id, OpenaiLiveChange::Delegation(&format!("later-{n}")))
            .unwrap();
    }
    let row = f
        .live
        .openai_live_binding("alice", "live")
        .unwrap()
        .unwrap();
    assert_eq!(live(&row).delegations.len(), OPENAI_LIVE_DELEGATIONS_MAX);
    assert_eq!(live(&row).delegations[0], "later-0");

    f.live
        .end_openai_live(&id, OpenaiLiveEnd::default(), 20)
        .unwrap();
    assert_eq!(
        f.live
            .change_openai_live(&id, OpenaiLiveChange::Video(1))
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    let row = f
        .live
        .openai_live_binding("alice", "live")
        .unwrap()
        .unwrap();
    assert_eq!(live(&row).video_ms, Some(90_400));
}
