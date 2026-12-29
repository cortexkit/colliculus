use super::super::sweep::BATCH_ROWS;
use super::*;
use crate::{retention::RECHECK_MS, usage::RETENTION_MS};

/// Insert a synced finished job with this output text.
fn seed(store: &Store, id: &str, ended_at_ms: u64, output: &str) {
    store
        .connection()
        .execute(
            "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,output,ended_at_ms,objects_linked,objects_ended)
             VALUES (?1,'alice',?1,'{}','{}',0,'done',?2,?3,1,1)",
            params![id, output, ended_at_ms as i64],
        )
        .unwrap();
}

impl Fixture {
    fn execute(&self, sql: &str) {
        self.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(sql)
            .unwrap();
    }

    fn count(&self, table: &str) -> i64 {
        self.store
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    async fn sweep(&self, now_ms: u64) {
        self.now(now_ms);
        self.jobs.fire_timer(now_ms).await.unwrap();
    }

    /// The job is kept now and looked at again an hour later, not at once.
    async fn assert_kept(&self, now_ms: u64) {
        self.sweep(now_ms).await;
        assert_eq!(self.count("jobs"), 1);
        assert_eq!(
            self.jobs.next_timer_ms().await.unwrap(),
            Some(now_ms + RECHECK_MS)
        );
    }

    async fn assert_deleted(&self, now_ms: u64) {
        self.sweep(now_ms).await;
        assert_eq!(self.count("jobs"), 0);
        assert_eq!(self.jobs.next_timer_ms().await.unwrap(), None);
    }
}

#[tokio::test]
async fn a_job_is_deleted_a_day_after_it_ended_not_after_it_was_submitted() {
    let f = Fixture::new(LaneOptions::default(), false);
    let id = f.submit("job", Kind::Transcribe, 10).await;
    f.sweep(3 * DAY_MS).await;
    assert_eq!(f.status(&id).await.status, JobStatus::Queued);

    f.jobs.finish(&id, Ok(output())).await.unwrap();
    f.sweep(4 * DAY_MS - 60_000).await;
    assert_eq!(f.status(&id).await.status, JobStatus::Done);
    f.assert_deleted(4 * DAY_MS).await;
}

/// Otherwise the person's text would stay for as long as the owner is away. The
/// owner lets such a hold expire by itself.
#[tokio::test]
async fn a_hold_that_nobody_takes_back_does_not_keep_the_job() {
    let f = Fixture::new(LaneOptions::default(), false);
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    f.execute("UPDATE jobs SET budget_hold_id='hold'");
    f.assert_deleted(DAY_MS).await;
}

#[tokio::test]
async fn a_running_job_is_never_deleted() {
    let f = Fixture::new(LaneOptions::default(), true);
    let id = f.submit("job", Kind::Transcribe, 10).await;
    f.sweep(3 * DAY_MS).await;
    assert_eq!(f.status(&id).await.status, JobStatus::Running);

    // Its end can be stored while its task is still writing.
    f.execute("UPDATE jobs SET status='done',ended_at_ms=0,objects_ended=1");
    f.assert_kept(4 * DAY_MS).await;
    f.jobs.shutdown().await.unwrap();
    f.assert_deleted(4 * DAY_MS + RECHECK_MS).await;
}

#[tokio::test]
async fn a_job_waits_for_its_open_object_work() {
    for mark in ["objects_linked", "objects_ended"] {
        let f = Fixture::new(LaneOptions::default(), false);
        seed(&f.store.lock().unwrap(), "job", 0, "text");
        f.execute(&format!("UPDATE jobs SET {mark}=0"));
        // Dispatch would close the marks first; a sweep must not rely on it.
        f.jobs.sweep_if_due(DAY_MS).await.unwrap();
        assert_eq!(f.count("jobs"), 1, "{mark}");

        f.execute(&format!("UPDATE jobs SET {mark}=1"));
        f.assert_deleted(DAY_MS + RECHECK_MS).await;
    }
}

#[tokio::test]
async fn a_job_waits_for_its_usage_entry_and_leaves_the_entry_alone() {
    let f = Fixture::new(LaneOptions::default(), false);
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    f.execute("INSERT INTO usage_attempts(job_id,attempt,record_id,template) VALUES ('job',1,'job/1','{}')");
    f.assert_kept(DAY_MS).await;

    f.execute("INSERT INTO usage_entries(record_id,bytes) VALUES ('job/1','{}')");
    f.assert_deleted(DAY_MS + RECHECK_MS).await;
    assert_eq!(f.count("usage_attempts"), 0);
    assert_eq!(f.count("usage_entries"), 1);
}

#[tokio::test]
async fn an_entry_that_the_feed_may_have_pruned_does_not_keep_its_job() {
    let f = Fixture::new(LaneOptions::default(), false);
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    f.execute("INSERT INTO usage_attempts(job_id,attempt,record_id,template) VALUES ('job',1,'job/1','{}')");
    f.assert_kept(RETENTION_MS).await;
    f.assert_deleted(RETENTION_MS + RECHECK_MS).await;
    assert_eq!(f.count("usage_attempts"), 0);
}

struct Reader(Mutex<HashSetOfIds>);
type HashSetOfIds = std::collections::HashSet<String>;
impl JobReaders for Reader {
    fn unread(&self, _: &rusqlite::Connection) -> Result<HashSetOfIds, Refusal> {
        Ok(self.0.lock().unwrap().clone())
    }
}

/// A media task handed the first file on, and the module stopped before it
/// could let go of it. The task behind the second job isn't finished.
#[tokio::test]
async fn startup_lets_go_of_the_files_that_were_handed_on() {
    let f = Fixture::new(LaneOptions::default(), false);
    f.jobs
        .bind_readers(Arc::new(Reader(Mutex::new(["owed".into()].into()))));
    let text = serde_json::to_string(&output()).unwrap();
    for id in ["delivered", "owed"] {
        seed(&f.store.lock().unwrap(), id, 0, &text);
        f.execute(&format!(
            "INSERT INTO tool_jobs VALUES ('{id}','call');
             INSERT INTO object_ids VALUES ('{id}-file','alice','committed',0);
             INSERT INTO object_values VALUES ('{id}-file','{{}}',0,0,NULL);
             INSERT INTO object_job_references VALUES ('{id}-file','{id}',NULL);"
        ));
    }
    f.now(60_000);
    f.jobs.startup().await.unwrap();
    assert_eq!(
        f.objects.next_timer_ms().await.unwrap(),
        Some(60_000 + 3_600_000)
    );
    f.objects.fire_timer(60_000 + 3_600_000).await.unwrap();
    assert_eq!(f.count("object_values"), 1);
    assert_eq!(f.count("object_values WHERE id='owed-file'"), 1);
}

#[tokio::test]
async fn a_tool_job_waits_for_its_reader() {
    let f = Fixture::new(LaneOptions::default(), false);
    let reader = Arc::new(Reader(Mutex::new(["job".into()].into())));
    f.jobs.bind_readers(reader.clone());
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    f.execute("INSERT INTO tool_jobs VALUES ('job','call')");
    f.assert_kept(DAY_MS).await;

    reader.0.lock().unwrap().clear();
    f.assert_deleted(DAY_MS + RECHECK_MS).await;
    assert_eq!(f.count("tool_jobs"), 0);
}

#[tokio::test]
async fn a_deleted_job_leaves_no_rows_and_its_objects_still_expire() {
    let f = Fixture::new(LaneOptions::default(), false);
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    // The object was read just now. Its reference was never closed, which
    // would keep the object for ever once the job is gone.
    f.execute(&format!(
        "INSERT INTO object_ids VALUES ('object','alice','committed',1);
         INSERT INTO object_chunks VALUES ('object',0,X'00');
         INSERT INTO object_values VALUES ('object','{{}}',0,{DAY_MS},NULL);
         INSERT INTO object_job_references VALUES ('object','job',NULL);
         INSERT INTO jobs_pending_budget(operation,principal,client_job_id,digest,job_id,budget_request_id,expires_at_ms)
             VALUES ('media.submit','alice','job',X'00','job','budget',0);
         INSERT INTO job_provider_sends VALUES ('fixture',0);"
    ));
    assert_eq!(f.objects.next_timer_ms().await.unwrap(), None);
    f.assert_deleted(DAY_MS).await;
    assert_eq!(f.count("jobs_pending_budget"), 0);
    assert_eq!(f.count("job_provider_sends"), 0);
    assert_eq!(
        f.objects.next_timer_ms().await.unwrap(),
        Some(DAY_MS + 3_600_000),
        "an object stays readable for an hour after its last read"
    );
    f.objects.fire_timer(DAY_MS + 3_600_000).await.unwrap();
    assert_eq!(f.count("object_values"), 0);
    assert_eq!(f.count("object_chunks"), 0);
    assert_eq!(f.count("object_job_references"), 0);
}

#[tokio::test]
async fn sending_deletes_sends_that_no_longer_count() {
    let mut f = Fixture::new(LaneOptions::default(), true);
    f.execute("INSERT INTO job_provider_sends VALUES ('other',0),('other',1)");
    f.now(SEND_WINDOW_MS);
    // Queue without a runner, then let a remote engine's job be sent.
    f.jobs = f.replacement();
    f.submit("job", Kind::Transcribe, 10).await;
    let mut remote = f.engines[0].clone();
    remote.local = false;
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE jobs SET engine=?1",
            [serde_json::to_string(&remote).unwrap()],
        )
        .unwrap();
    f.jobs = Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        f.engines.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        Some(f.runner.clone()),
    );
    f.jobs.settle().await.unwrap();
    assert_eq!(f.snapshot()[1], ["'other'1", "'fixture'60000"]);
    f.jobs.shutdown().await.unwrap();
}

/// A store from before jobs were deleted, with a day-old job for every id.
#[tokio::test]
async fn a_thousand_large_old_jobs_go_in_batches_and_leave_no_bytes_in_the_file() {
    const JOBS: u64 = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("media.sqlite");
    let mut store = Store::open(&path).unwrap();
    store.migrate(&MIGRATIONS[..7]).unwrap();
    let marker = "spoken-text-marker";
    let large = marker.repeat(100_000 / marker.len());
    store.connection().execute_batch("BEGIN").unwrap();
    for n in 0..JOBS {
        let small = n % 2 == 0;
        seed(
            &store,
            &format!("job-{n}"),
            n,
            if small { marker } else { &large },
        );
    }
    store.connection().execute_batch("COMMIT").unwrap();
    drop(store);
    let holds_marker = || {
        std::fs::read_dir(directory.path()).unwrap().any(|entry| {
            std::fs::read(entry.unwrap().path())
                .unwrap()
                .windows(marker.len())
                .any(|bytes| bytes == marker.as_bytes())
        })
    };
    assert!(holds_marker());

    let mut store = Store::open(&path).unwrap();
    store.migrate(MIGRATIONS).unwrap();
    let f = Fixture::with_store(store, LaneOptions::default(), false);
    f.now(2 * DAY_MS);
    f.jobs.startup().await.unwrap();
    assert!(f.jobs.next_timer_ms().await.unwrap().unwrap() <= 2 * DAY_MS);

    let started = std::time::Instant::now();
    let first = f.jobs.sweep_batch(2 * DAY_MS, (-1, 0)).unwrap();
    assert_eq!(first.deleted, BATCH_ROWS as u64);
    let one_batch = started.elapsed();
    f.assert_deleted(2 * DAY_MS).await;
    println!(
        "deleted {JOBS} jobs in {:?}, the first batch in {one_batch:?}",
        started.elapsed()
    );
    assert!(!holds_marker());
}

#[tokio::test]
async fn a_batch_of_very_large_jobs_ends_before_its_row_limit() {
    let f = Fixture::new(LaneOptions::default(), false);
    let output = "x".repeat(5 * 1024 * 1024);
    for n in 0..5 {
        seed(&f.store.lock().unwrap(), &format!("job-{n}"), 0, &output);
    }
    let first = f.jobs.sweep_batch(DAY_MS, (-1, 0)).unwrap();
    assert_eq!(first.deleted, 4);
    f.assert_deleted(DAY_MS).await;
}

#[tokio::test]
async fn kept_jobs_do_not_stop_the_batches_behind_them() {
    let f = Fixture::new(LaneOptions::default(), false);
    for n in 0..=BATCH_ROWS as u64 {
        seed(&f.store.lock().unwrap(), &format!("kept-{n}"), 0, "text");
    }
    f.execute("INSERT INTO usage_attempts(job_id,attempt,record_id,template) SELECT id,1,id||'/1','{}' FROM jobs");
    seed(&f.store.lock().unwrap(), "old", 1, "text");
    seed(&f.store.lock().unwrap(), "young", 5, "text");
    f.sweep(DAY_MS + 1).await;
    assert_eq!(f.count("jobs"), BATCH_ROWS + 2);
    assert_eq!(f.count("jobs WHERE id='old'"), 0);
    // A job that comes of age is not held up until the kept ones' recheck.
    assert_eq!(f.jobs.next_timer_ms().await.unwrap(), Some(DAY_MS + 5));
}

#[tokio::test]
async fn a_refused_delete_is_tried_again_later_and_stops_nothing() {
    let f = Fixture::new(LaneOptions::default(), false);
    seed(&f.store.lock().unwrap(), "job", 0, "text");
    f.execute(
        "CREATE TRIGGER refuse BEFORE DELETE ON jobs BEGIN SELECT RAISE(ABORT,'refused'); END",
    );
    f.assert_kept(DAY_MS).await;
    f.execute("DROP TRIGGER refuse");
    f.assert_deleted(DAY_MS + RECHECK_MS).await;
}

#[test]
fn the_sweep_reads_only_the_index_of_finished_jobs() {
    let f = Fixture::new(LaneOptions::default(), false);
    let store = f.store.lock().unwrap();
    for sql in [
        "SELECT min(ended_at_ms) FROM jobs INDEXED BY jobs_finished WHERE ended_at_ms>?1",
        "SELECT id FROM jobs INDEXED BY jobs_finished
         WHERE ended_at_ms<=?1 AND (ended_at_ms,rowid)>(?1,?1) ORDER BY ended_at_ms,rowid",
    ] {
        let plan: Vec<String> = store
            .connection()
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([0], |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(plan.len(), 1, "no sorting step: {plan:?}");
        assert!(plan[0].contains("SEARCH jobs USING"), "{plan:?}");
    }
}
