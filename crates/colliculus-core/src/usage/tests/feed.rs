use super::*;
use crate::{
    store::{read_u64, Void},
    usage::RETENTION_MS,
};
use std::{
    fs,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

const WITNESS: &str = "media.sqlite.usage-high-water";
const DAY_MS: u64 = 24 * 60 * 60 * 1000;

struct RetentionClock(AtomicU64);

impl Clock for RetentionClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

impl RetentionClock {
    fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

fn with_clock(mut f: Fixture, clock: Arc<RetentionClock>) -> Fixture {
    f.usage = Arc::new(Usage::new(f.store.clone(), "reader".into()).with_clock(clock));
    f
}

fn entries(f: &Fixture) -> Vec<u64> {
    let store = f.store.lock().unwrap();
    let mut statement = store
        .connection()
        .prepare("SELECT seq FROM usage_entries ORDER BY seq")
        .unwrap();
    statement
        .query_map([], |row| read_u64(row, 0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn open(path: &Path) -> Fixture {
    Fixture::from_store(Store::open(path).unwrap())
}

fn persisted_witness(directory: &Path) -> UsageFeed {
    serde_json::from_slice(&fs::read(directory.join(WITNESS)).unwrap()).unwrap()
}

async fn commit_job(f: &Fixture, name: &str) {
    f.seed(name, true, "running");
    f.usage.attempt_started("alice", name, 1, 12).await.unwrap();
    f.usage
        .finalize_attempt(f.record(name), Ok(output()))
        .await
        .unwrap();
}

async fn read(f: &Fixture, after: u64, limit: u64) -> UsageReadAnswer {
    let page = f
        .usage
        .read("reader", UsageReadRequest::new(limit).with_after_seq(after))
        .await
        .unwrap();
    check_usage_answer(&page).unwrap();
    page
}

#[tokio::test]
async fn store_creation_mints_feed_id() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let first = open(&path);
    first.usage.startup().await.unwrap();
    let original = read(&first, 0, 1).await.feed.unwrap();
    assert!(!original.id.is_empty());
    assert_eq!(persisted_witness(directory.path()), original);
    drop(first);

    // A reinstall can leave the sidecar behind while replacing the database.
    fs::remove_file(&path).unwrap();
    let replacement = open(&path);
    replacement.usage.startup().await.unwrap();
    let new_feed = read(&replacement, 0, 1).await.feed.unwrap();
    assert_ne!(new_feed.id, original.id);
    assert_eq!(persisted_witness(directory.path()), new_feed);
    drop(replacement);

    let restarted = open(&path);
    restarted.usage.startup().await.unwrap();
    assert_eq!(read(&restarted, 0, 1).await.feed.unwrap(), new_feed);
}

#[tokio::test]
async fn upgraded_store_mints_feed_id_without_resetting_sequences() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let mut legacy = Store::open(&path).unwrap();
    legacy.migrate(&crate::usage::migrations()[..2]).unwrap();
    legacy
        .connection()
        .execute("INSERT INTO usage_entries(bytes) VALUES (x'ff')", [])
        .unwrap();
    drop(legacy);

    let upgraded = open(&path);
    upgraded.usage.startup().await.unwrap();
    let page = read(&upgraded, 0, 1).await;
    assert_eq!(page.last_seq, Some(1));
    let feed = page.feed.unwrap();
    assert!(!feed.id.is_empty());
    assert_eq!(feed.head_seq, 1);
    assert_eq!(persisted_witness(directory.path()), feed);
    commit_job(&upgraded, "post-upgrade").await;
    let current = read(&upgraded, 1, 1).await;
    assert_eq!(current.last_seq, Some(2));
    assert_eq!(current.feed.unwrap().id, feed.id);
}

#[test]
fn retention_migration_backfills_record_times_and_keeps_rows_immutable() {
    use crate::clock::SystemClock;

    let mut store = Store::in_memory().unwrap();
    let migrations = crate::usage::migrations();
    store.migrate(&migrations[..3]).unwrap();
    for bytes in [
        br#"{"started_at_ms":12,"finished_at_ms":34}"#.as_slice(),
        br#"{"started_at_ms":56}"#,
        br#"{"finished_at_ms":null}"#,
        &[0xff],
    ] {
        store
            .connection()
            .execute("INSERT INTO usage_entries(bytes) VALUES (?1)", [bytes])
            .unwrap();
    }
    let before = SystemClock.now_ms();
    store.migrate(migrations).unwrap();
    let after = SystemClock.now_ms();
    let conn = store.connection();
    let times: Vec<u64> = conn
        .prepare("SELECT written_at_ms FROM usage_entries ORDER BY seq")
        .unwrap()
        .query_map([], |row| read_u64(row, 0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(&times[..2], &[34, 56]);
    assert_eq!(times[2], times[3]);
    // SQLite reads the system clock itself, at a coarser resolution than Rust
    // on some systems (about 16 ms on Windows), so allow a second either side.
    assert!((before.saturating_sub(1_000)..=after + 1_000).contains(&times[2]));
    for sql in [
        "DELETE FROM usage_entries WHERE seq=1",
        "UPDATE usage_entries SET written_at_ms=0",
    ] {
        assert!(conn
            .execute(sql, [])
            .unwrap_err()
            .to_string()
            .contains("usage entries are immutable"));
    }
}

#[tokio::test]
async fn daily_prune_keeps_unacknowledged_and_fresh_entries_and_bus_cursor_advances() {
    let clock = Arc::new(RetentionClock(AtomicU64::new(1)));
    let f = with_clock(Fixture::new(), clock.clone());
    f.usage.fire_timer(1).await.unwrap();

    // At the next successful sweep the first entry is 30 days plus one ms old.
    let sweep = RETENTION_MS + 2;
    commit_job(&f, "expired-acked").await;
    clock.set(2);
    f.usage.seed_usage_entry(vec![0xff]).await.unwrap();
    clock.set(1);
    commit_job(&f, "expired-unacked").await;
    f.usage
        .ack("reader", UsageAckRequest::new(2))
        .await
        .unwrap();
    assert_eq!(f.usage.bus_next().await.unwrap().unwrap().seq, 1);
    f.usage.bus_advance(1).await.unwrap();

    clock.set(sweep);
    f.usage.fire_timer(clock.now_ms()).await.unwrap();
    assert_eq!(entries(&f), [2, 3]);
    assert_eq!(read(&f, 0, 10).await.last_seq, Some(3));
    let next = f.usage.bus_next().await.unwrap().unwrap();
    assert_eq!(next.seq, 2);
    f.usage.bus_advance(next.seq).await.unwrap();
    assert_eq!(f.usage.bus_next().await.unwrap().unwrap().seq, 3);

    f.usage.fire_timer(sweep + 1).await.unwrap();
    assert_eq!(entries(&f), [2, 3], "a second sweep must wait a day");
    assert_eq!(f.usage.next_timer_ms().await.unwrap(), Some(sweep + DAY_MS));
    f.usage.fire_timer(sweep + DAY_MS).await.unwrap();
    assert_eq!(entries(&f), [3]);
    assert_eq!(f.usage.bus_next().await.unwrap().unwrap().seq, 3);
}

#[tokio::test]
async fn pruning_all_batches_preserves_the_head_witness_and_next_sequence() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let f = open(&path);
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1002)
         INSERT INTO usage_entries(bytes,written_at_ms) SELECT x'ff',90 FROM n",
        )
        .unwrap();
    f.usage.startup().await.unwrap();
    f.usage
        .ack("reader", UsageAckRequest::new(1_002))
        .await
        .unwrap();
    let before = read(&f, 0, 10).await.feed.unwrap();
    let witness = fs::read(directory.path().join(WITNESS)).unwrap();
    f.usage.fire_timer(RETENTION_MS + 91).await.unwrap();
    assert!(entries(&f).is_empty());
    assert_eq!(read(&f, 0, 10).await.feed, Some(before.clone()));
    assert_eq!(fs::read(directory.path().join(WITNESS)).unwrap(), witness);
    drop(f);

    let f = open(&path);
    f.usage.startup().await.unwrap();
    assert_eq!(read(&f, 0, 10).await.feed, Some(before.clone()));
    assert_eq!(fs::read(directory.path().join(WITNESS)).unwrap(), witness);
    commit_job(&f, "next").await;
    let reply = read(&f, 1, 10).await;
    assert_eq!(reply.last_seq, Some(1_003));
    assert_eq!(reply.feed, Some(UsageFeed::new(before.id, 1_003)));
}

#[tokio::test]
async fn restart_repairs_recent_missing_job_usage_but_never_republishes_expired_usage() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let clock = Arc::new(RetentionClock(AtomicU64::new(90)));
    let f = with_clock(open(&path), clock.clone());
    commit_job(&f, "expired-pruned").await;
    for (job, ended) in [("expired-missing", 90), ("recent-missing", 100)] {
        f.seed(job, true, "running");
        f.usage.attempt_started("alice", job, 1, 12).await.unwrap();
        f.jobs
            .cancel("alice", CancelRequest::new(job.into()))
            .await
            .unwrap();
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE jobs SET ended_at_ms=?2 WHERE id=?1",
                params![job, ended],
            )
            .unwrap();
    }
    f.usage
        .ack("reader", UsageAckRequest::new(1))
        .await
        .unwrap();
    clock.set(RETENTION_MS + 100);
    f.usage.fire_timer(clock.now_ms()).await.unwrap();
    assert!(entries(&f).is_empty());
    let attempts: i64 = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT count(*) FROM usage_attempts WHERE job_id='expired-pruned'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0);
    drop(f);

    let f = with_clock(open(&path), clock);
    f.usage.startup().await.unwrap();
    let page = read(&f, 0, 10).await;
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].seq, 2);
    assert_eq!(
        page.entries[0].record.as_ref().unwrap().job_id.as_deref(),
        Some("recent-missing")
    );
}

#[tokio::test]
async fn reopened_store_preserves_wide_usage_sequences() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let mut legacy = Store::open(&path).unwrap();
    legacy.migrate(crate::usage::migrations()).unwrap();
    legacy
        .connection()
        .execute_batch(
            "INSERT INTO usage_entries(seq, bytes) VALUES
                (9223372036854775806, x'ff'), (9223372036854775807, x'ff');
             UPDATE usage_watermark SET through_seq=9223372036854775806 WHERE id=1;
             UPDATE usage_bus_cursor SET through_seq=9223372036854775806 WHERE id=1;",
        )
        .unwrap();
    drop(legacy);

    let reopened = open(&path);
    let seq = 9_223_372_036_854_775_807_u64;
    let page = read(&reopened, 0, 2).await;
    assert_eq!(page.feed.unwrap().head_seq, seq);
    assert_eq!(page.last_seq, Some(seq));
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].seq, seq);
    assert_eq!(reopened.usage.bus_next().await.unwrap().unwrap().seq, seq);

    reopened.usage.bus_advance(seq).await.unwrap();
    let ack = reopened
        .usage
        .ack("reader", UsageAckRequest::new(seq))
        .await
        .unwrap();
    assert_eq!(ack.acked_through_seq, seq);
    let cursors: (i64, i64) = reopened
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT usage_watermark.through_seq, usage_bus_cursor.through_seq
             FROM usage_watermark, usage_bus_cursor",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(cursors, (i64::MAX, i64::MAX));
}

#[tokio::test]
async fn feed_head_reports_store_head_on_empty_and_paginated_replies() {
    let f = Fixture::new();
    let empty = read(&f, 0, 2).await;
    assert!(empty.entries.is_empty());
    let feed = empty.feed.unwrap();
    assert_eq!(feed.head_seq, 0);

    commit_job(&f, "first").await;
    commit_job(&f, "second").await;
    let first = read(&f, 0, 1).await;
    assert_eq!(first.last_seq, Some(1));
    let current = UsageFeed::new(feed.id, 2);
    assert_eq!(first.feed, Some(current.clone()));
    for after in [2, u64::MAX] {
        let empty_page = read(&f, after, 1).await;
        assert!(empty_page.entries.is_empty());
        assert_eq!(empty_page.last_seq, None);
        assert_eq!(empty_page.feed.as_ref(), Some(&current));
    }

    f.usage
        .ack("reader", UsageAckRequest::new(2))
        .await
        .unwrap();
    let acknowledged = read(&f, 0, 1).await;
    assert!(acknowledged.entries.is_empty());
    assert_eq!(acknowledged.feed, Some(current));
}

#[tokio::test]
async fn store_rollback_rotates_id_and_exposes_lower_head() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let backup = directory.path().join("snapshot.sqlite");
    let f = open(&path);
    f.usage.startup().await.unwrap();
    commit_job(&f, "kept").await;
    drop(f);
    fs::copy(&path, &backup).unwrap();

    let f = open(&path);
    f.usage.startup().await.unwrap();
    commit_job(&f, "rolled-back").await;
    let witness = persisted_witness(directory.path());
    assert_eq!(
        witness.head_seq, 2,
        "commit must witness seq before any read"
    );
    let old_page = read(&f, 0, 10).await;
    let old_cursor = old_page.last_seq.unwrap();
    assert_eq!(old_page.feed.unwrap(), witness);
    drop(f);
    fs::copy(&backup, &path).unwrap();

    let restored = open(&path);
    restored.usage.startup().await.unwrap();
    let void = restored.store.lock().unwrap().unfinished_is_void().unwrap();
    assert_eq!(void, Some(Void::Elsewhere));
    let page = read(&restored, old_cursor, 10).await;
    assert!(page.entries.is_empty());
    let feed = page.feed.unwrap();
    assert_ne!(feed.id, witness.id);
    assert!(feed.head_seq < old_cursor);
    assert_eq!(feed.head_seq, 1);
    assert_eq!(persisted_witness(directory.path()), feed);

    commit_job(&restored, "replacement").await;
    let reset = read(&restored, 0, 10).await;
    assert_eq!(reset.last_seq, Some(old_cursor));
    assert_eq!(reset.feed.unwrap().id, feed.id);
    assert_eq!(
        reset.entries[1].record.as_ref().unwrap().job_id.as_deref(),
        Some("replacement")
    );
}

fn void(f: &Fixture) -> bool {
    let void = f.store.lock().unwrap().unfinished_is_void();
    void.unwrap().is_some()
}

#[tokio::test]
async fn an_older_copy_is_recognised_again_when_it_is_put_back_a_second_time() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let backup = directory.path().join("snapshot.sqlite");
    let f = open(&path);
    f.usage.startup().await.unwrap();
    let original = persisted_witness(directory.path());
    drop(f);
    fs::copy(&path, &backup).unwrap();
    let f = open(&path);
    commit_job(&f, "paid-after-the-copy").await;
    drop(f);

    for _ in 0..2 {
        fs::copy(&backup, &path).unwrap();
        let restored = open(&path);
        restored.usage.startup().await.unwrap();
        assert!(void(&restored));
        restored.usage.recovery_finished().await.unwrap();
        drop(restored);
        // An ordinary restart after it goes on with its work.
        let restarted = open(&path);
        restarted.usage.startup().await.unwrap();
        assert!(!void(&restarted));
    }
    // The first time gave the store a new id, the second time doesn't need one.
    assert_eq!(persisted_witness(directory.path()), original);
}

#[tokio::test]
async fn a_paid_attempt_that_only_started_already_makes_an_earlier_copy_old() {
    for (local, mark_written, old) in [
        (false, true, true),
        (true, true, false),
        (false, false, false),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("media.sqlite");
        let backup = directory.path().join("snapshot.sqlite");
        let f = open(&path);
        f.usage.startup().await.unwrap();
        drop(f);
        fs::copy(&path, &backup).unwrap();

        let f = open(&path);
        f.usage.startup().await.unwrap();
        f.store.lock().unwrap().usage_witness.fail_writes = !mark_written;
        f.seed("under-way", local, "running");
        f.usage
            .attempt_started("alice", "under-way", 1, 12)
            .await
            .unwrap();
        assert_eq!(f.usage.feed_witness_stale(), !mark_written);
        drop(f);
        fs::copy(&backup, &path).unwrap();
        let restored = open(&path);
        restored.usage.startup().await.unwrap();
        assert_eq!(void(&restored), old);
    }
}

#[tokio::test]
async fn a_mark_without_the_number_of_attempts_says_nothing_about_them() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let f = open(&path);
    f.usage.startup().await.unwrap();
    f.seed("paid", false, "running");
    f.usage
        .attempt_started("alice", "paid", 1, 12)
        .await
        .unwrap();
    let mark = persisted_witness(directory.path());
    drop(f);
    // The version before writes only these two.
    fs::write(
        directory.path().join(WITNESS),
        serde_json::to_vec(&mark).unwrap(),
    )
    .unwrap();
    let restarted = open(&path);
    restarted.usage.startup().await.unwrap();
    assert!(!void(&restarted));
    assert_eq!(persisted_witness(directory.path()), mark);
}

#[tokio::test]
async fn missing_unreadable_or_stale_witness_does_not_rotate() {
    for replacement in [
        None,
        Some(br#"broken"#.as_slice()),
        Some(br#"{"id":"another-feed","head_seq":99}"#.as_slice()),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("media.sqlite");
        let f = open(&path);
        f.usage.startup().await.unwrap();
        commit_job(&f, "first").await;
        let original = persisted_witness(directory.path());
        drop(f);

        let witness = directory.path().join(WITNESS);
        if let Some(bytes) = replacement {
            fs::write(&witness, bytes).unwrap();
        } else {
            fs::remove_file(&witness).unwrap();
        }

        let restarted = open(&path);
        restarted.usage.startup().await.unwrap();
        assert_eq!(persisted_witness(directory.path()), original);
        assert_eq!(read(&restarted, 0, 1).await.feed.unwrap(), original);
    }
}

#[tokio::test]
async fn a_paid_store_without_its_mark_counts_as_an_older_copy_once() {
    for (local, mark, old) in [
        (false, None, true),
        (false, Some("broken"), true),
        // Nothing was ever paid for in this store.
        (true, None, false),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("media.sqlite");
        let f = open(&path);
        f.usage.startup().await.unwrap();
        f.seed("under-way", local, "running");
        f.usage
            .attempt_started("alice", "under-way", 1, 12)
            .await
            .unwrap();
        drop(f);
        let witness = directory.path().join(WITNESS);
        match mark {
            Some(bytes) => fs::write(&witness, bytes).unwrap(),
            None => fs::remove_file(&witness).unwrap(),
        }

        let restarted = open(&path);
        restarted.usage.startup().await.unwrap();
        let void = restarted.store.lock().unwrap().unfinished_is_void();
        assert_eq!(void.unwrap(), old.then_some(Void::Elsewhere));
        restarted.usage.recovery_finished().await.unwrap();
        drop(restarted);
        // The start wrote the mark again, so the next one is an ordinary one.
        let restarted = open(&path);
        restarted.usage.startup().await.unwrap();
        let void = restarted.store.lock().unwrap().unfinished_is_void();
        assert_eq!(void.unwrap(), None);
    }
}

#[tokio::test]
async fn lagging_same_id_witness_does_not_rotate() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let f = open(&path);
    f.usage.startup().await.unwrap();
    commit_job(&f, "witnessed").await;
    let first = persisted_witness(directory.path());
    f.store.lock().unwrap().usage_witness.fail_writes = true;
    commit_job(&f, "committed-before-crash").await;
    assert_eq!(persisted_witness(directory.path()), first);
    drop(f);

    let restarted = open(&path);
    restarted.usage.startup().await.unwrap();
    let expected = UsageFeed::new(first.id, 2);
    assert_eq!(persisted_witness(directory.path()), expected);
    let page = read(&restarted, 1, 2).await;
    assert_eq!(page.last_seq, Some(2));
    assert_eq!(page.feed, Some(expected));
}

#[tokio::test]
async fn failed_witness_write_caps_page_until_refresh_succeeds() {
    let directory = tempfile::tempdir().unwrap();
    let f = open(&directory.path().join("media.sqlite"));
    f.usage.startup().await.unwrap();
    commit_job(&f, "witnessed").await;
    let first = persisted_witness(directory.path());
    f.store.lock().unwrap().usage_witness.fail_writes = true;
    commit_job(&f, "not-yet-witnessed").await;
    assert!(f.usage.feed_witness_stale());

    let expected = UsageFeed::new(first.id.clone(), 2);
    let page = read(&f, 0, 10).await;
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.last_seq, Some(1));
    assert_eq!(page.feed.as_ref(), Some(&expected));
    let held = read(&f, 1, 10).await;
    assert!(held.entries.is_empty());
    assert_eq!(held.last_seq, None);
    assert_eq!(held.feed.as_ref(), Some(&expected));
    assert_eq!(persisted_witness(directory.path()), first);

    f.store.lock().unwrap().usage_witness.fail_writes = false;
    let resumed = read(&f, 1, 10).await;
    assert_eq!(resumed.last_seq, Some(2));
    assert_eq!(resumed.feed.as_ref(), Some(&expected));
    assert!(!f.usage.feed_witness_stale());
    assert_eq!(persisted_witness(directory.path()), expected);
}

#[tokio::test]
async fn failed_startup_witness_keeps_jobs_and_bus_available() {
    let directory = tempfile::tempdir().unwrap();
    let f = open(&directory.path().join("media.sqlite"));
    f.store.lock().unwrap().usage_witness.fail_writes = true;
    f.jobs.startup().await.unwrap();
    f.usage.startup().await.unwrap();
    assert!(f.usage.feed_witness_stale());
    assert!(!directory.path().join(WITNESS).exists());

    commit_job(&f, "job").await;
    let job = f
        .jobs
        .status("alice", StatusRequest::new("job".into()))
        .await
        .unwrap();
    assert_eq!(job.status.as_str(), "done");
    assert_eq!(f.usage.bus_next().await.unwrap().unwrap().seq, 1);
    let page = read(&f, 0, 10).await;
    assert!(page.entries.is_empty());
    assert_eq!(page.feed.unwrap().head_seq, 1);
}
