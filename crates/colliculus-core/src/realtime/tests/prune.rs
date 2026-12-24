use super::*;
use crate::{retention::RECHECK_MS, usage::RETENTION_MS};

impl Fixture {
    fn count(&self, table: &str) -> i64 {
        self.db
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    fn rows(&self) -> (i64, i64) {
        (
            self.count("realtime_records"),
            self.count("realtime_ended_calls"),
        )
    }

    fn released(&self, record: &Record) {
        self.live
            .mark_admission_released(&record.usage.record_id)
            .unwrap();
        self.live.clear_cleanup(&record.usage.record_id).unwrap();
    }

    fn edit(&self, record: &Record, change: impl FnOnce(&mut serde_json::Value)) {
        let db = self.db.lock().unwrap();
        let body: Vec<u8> = db
            .connection()
            .query_row(
                "SELECT body FROM realtime_records WHERE record_id=?1",
                [&record.usage.record_id],
                |row| row.get(0),
            )
            .unwrap();
        let mut body = serde_json::from_slice(&body).unwrap();
        change(&mut body);
        db.connection()
            .execute(
                "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
                params![serde_json::to_vec(&body).unwrap(), record.usage.record_id],
            )
            .unwrap();
    }
}

#[tokio::test]
async fn ended_calls_and_streams_go_thirty_days_after_their_end() {
    let f = Fixture::new();
    let call = f.call("call");
    f.live.recover(100).unwrap();
    f.call("running");
    let stream = f.stream("stream", true);
    f.live
        .finish_stream("alice", "stream", UsageStatus::Done, None, 200)
        .unwrap();
    // An end for a call this computer never saw leaves only its mark.
    f.live.end_call("alice", "unseen", 100).unwrap();
    f.released(&call);
    f.released(&stream);
    let entries = f.entries();
    assert_eq!(entries.len(), 2);

    assert_eq!(f.live.next_timer_ms().unwrap(), Some(100 + RETENTION_MS));
    f.live.fire_timer(99 + RETENTION_MS).await.unwrap();
    assert_eq!(f.rows(), (3, 2));
    f.live.fire_timer(100 + RETENTION_MS).await.unwrap();
    assert_eq!(f.rows(), (2, 0));
    assert_eq!(f.live.next_timer_ms().unwrap(), Some(200 + RETENTION_MS));
    f.live.fire_timer(200 + RETENTION_MS).await.unwrap();
    assert!(
        !f.live
            .retired_call("alice", "running")
            .unwrap()
            .unwrap()
            .terminal
    );
    assert_eq!(f.rows(), (1, 0));
    assert_eq!(f.live.next_timer_ms().unwrap(), None);
    assert_eq!(f.entries(), entries);
}

#[tokio::test]
async fn a_call_waits_for_its_clean_up_and_keeps_its_ended_mark_until_then() {
    let f = Fixture::new();
    let call = f.call("call");
    f.live.recover(0).unwrap();
    f.live.fire_timer(RETENTION_MS).await.unwrap();
    assert_eq!(f.rows(), (1, 1));
    assert_eq!(
        f.live.next_timer_ms().unwrap(),
        Some(RETENTION_MS + RECHECK_MS),
        "a kept record must not leave the timer due"
    );
    f.released(&call);
    f.live.fire_timer(RETENTION_MS + RECHECK_MS).await.unwrap();
    assert_eq!(f.rows(), (0, 0));
}

#[tokio::test]
async fn a_stream_waits_for_its_unacknowledged_finish_report() {
    let f = Fixture::new();
    let stream = f.stream("stream", true);
    f.live
        .finish_stream("alice", "stream", UsageStatus::Done, None, 0)
        .unwrap();
    // As older builds left it: the mark is gone, the report unanswered.
    f.live.clear_cleanup(&stream.usage.record_id).unwrap();
    f.live.fire_timer(RETENTION_MS).await.unwrap();
    assert_eq!(f.count("realtime_records"), 1);
    f.released(&stream);
    f.live.fire_timer(RETENTION_MS + RECHECK_MS).await.unwrap();
    assert_eq!(f.count("realtime_records"), 0);
}

#[tokio::test]
async fn a_record_waits_while_recovery_would_still_write_its_usage_entry() {
    let f = Fixture::new();
    let call = f.call("call");
    f.live.recover(0).unwrap();
    f.released(&call);
    f.db.lock()
        .unwrap()
        .connection()
        .execute_batch("DROP TRIGGER usage_entries_no_delete; DELETE FROM usage_entries")
        .unwrap();
    f.live.fire_timer(RETENTION_MS).await.unwrap();
    assert_eq!(f.rows(), (1, 1));
    f.live.fire_timer(RETENTION_MS + RECHECK_MS).await.unwrap();
    assert_eq!(f.rows(), (0, 0));
}

#[tokio::test]
async fn a_vendor_cancel_that_is_still_retried_keeps_its_call() {
    let f = Fixture::new();
    let mut usage = template("call", true);
    usage.model = "gemini-live-1".into();
    let call = f
        .live
        .begin_gemini(
            usage,
            admission(),
            base(),
            GeminiSetup {
                agent_id: "invented-agent".into(),
                purpose: cortexkit_role_media::realtime::RealtimePurpose::VoiceFront,
                fork: ForkRecord {
                    fork_id: "invented-fork".into(),
                    target: crate::context::HeadSession {
                        runner_module: "invented-runner".into(),
                        harness: "invented-harness".into(),
                        session: "invented-session".into(),
                        residence_epoch: 1,
                    },
                },
                hold_id: None,
            },
        )
        .unwrap();
    let id = &call.usage.record_id;
    f.live
        .record_gemini_interaction(id, "invented-interaction".into(), 0)
        .unwrap();
    let ended = f
        .live
        .end_pending_gemini(id, GeminiPendingEnd::AdmissionLapsed, None, 0)
        .unwrap()
        .unwrap();
    f.live.mark_admission_released_at(id, 0).unwrap();
    for duty in [GeminiDuty::Fork(&ended.forks[0]), GeminiDuty::Slot] {
        f.live.complete_gemini_duty(id, duty, 0).unwrap();
    }
    f.live.fire_timer(RETENTION_MS).await.unwrap();
    assert_eq!(f.rows(), (1, 1));
    f.live
        .complete_gemini_duty(id, GeminiDuty::Cancel, RETENTION_MS)
        .unwrap();
    f.live.fire_timer(RETENTION_MS + RECHECK_MS).await.unwrap();
    assert_eq!(f.rows(), (0, 0));
}

#[tokio::test]
async fn an_unreadable_old_stream_goes_and_an_unreadable_call_stays() {
    let f = Fixture::new();
    let stream = f.stream("stream", true);
    f.live
        .finish_stream("alice", "stream", UsageStatus::Done, None, 0)
        .unwrap();
    let call = f.call("call");
    f.live.recover(0).unwrap();
    for record in [&stream, &call] {
        f.edit(record, |body| {
            body.as_object_mut().unwrap().remove("admission");
        });
    }
    f.live.fire_timer(RETENTION_MS).await.unwrap();
    assert!(f.live.stream("alice", "stream").unwrap().is_none());
    assert_eq!(f.rows(), (1, 1));
}

#[tokio::test]
async fn a_full_batch_of_old_records_is_followed_by_the_next() {
    let f = Fixture::new();
    for n in 0..401 {
        f.live.end_call("alice", &format!("unseen-{n}"), n).unwrap();
        let id = format!("stream-{n}");
        let stream = f.stream(&id, true);
        f.live
            .finish_stream("alice", &id, UsageStatus::Done, None, n)
            .unwrap();
        f.released(&stream);
    }
    f.live.fire_timer(RETENTION_MS + 400).await.unwrap();
    assert_eq!(f.rows(), (0, 0));
}

#[test]
fn records_from_before_the_index_are_found_through_it() {
    let mut db = Store::in_memory().unwrap();
    db.migrate(&migrations()[..1]).unwrap();
    db.connection()
        .execute_batch(
            r#"INSERT INTO realtime_records VALUES
               ('stream','alice','ended','a',CAST('{"terminal":true,"usage":{"finished_at_ms":7}}' AS BLOB)),
               ('stream','alice','running','b',CAST('{"terminal":false,"usage":{"finished_at_ms":3}}' AS BLOB)),
               ('stream','alice','broken','c',CAST('not json' AS BLOB));"#,
        )
        .unwrap();
    db.migrate(migrations()).unwrap();
    let live = RealtimeStore::new(Arc::new(Mutex::new(db)));
    assert_eq!(live.next_timer_ms().unwrap(), Some(7 + RETENTION_MS));
}
