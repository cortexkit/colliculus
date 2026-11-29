use super::*;
use std::{fs, path::Path};

const WITNESS: &str = "media.sqlite.usage-high-water";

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
