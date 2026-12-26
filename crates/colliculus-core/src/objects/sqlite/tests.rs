use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::sync::atomic::{AtomicU64, Ordering};

const BYTES: &[u8] = &[0, 255, 128, 1, 2, 3, 240, 159, 146, 169];
const ID: &str = "seeded-upload";

#[derive(Default)]
struct ManualClock(AtomicU64);
impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
struct Fixture {
    service: Objects,
    store: Arc<Mutex<Store>>,
    clock: Arc<ManualClock>,
}
impl Fixture {
    fn new() -> Self {
        let mut store = Store::in_memory().unwrap();
        store.migrate(MIGRATIONS).unwrap();
        let metadata = UploadBeginRequest::new(
            "application/octet-stream".into(),
            BYTES.len() as u64,
            format!("{:x}", Sha256::digest(BYTES)),
        );
        store
            .connection()
            .execute(
                "INSERT INTO object_ids VALUES (?1, 'alice', 'open', 0)",
                [ID],
            )
            .unwrap();
        store
            .connection()
            .execute(
                "INSERT INTO object_uploads VALUES (?1, ?2, ?3)",
                params![
                    ID,
                    serde_json::to_string(&metadata).unwrap(),
                    i64::try_from(RETENTION_MS).unwrap()
                ],
            )
            .unwrap();
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(ManualClock::default());
        Self {
            service: Objects::new(store.clone(), clock.clone()),
            store,
            clock,
        }
    }
    fn now(&self, now: u64) {
        self.clock.0.store(now, Ordering::SeqCst);
    }
    fn snapshot(&self) -> Vec<Vec<String>> {
        let store = self.store.lock().unwrap();
        [
            "SELECT quote(id)||quote(principal)||quote(state)||quote(received) FROM object_ids ORDER BY id",
            "SELECT quote(id)||quote(facts)||quote(idle_at) FROM object_uploads ORDER BY id",
            "SELECT quote(id)||quote(facts)||quote(committed_at)||quote(last_read)||quote(due_at) FROM object_values ORDER BY id",
            "SELECT quote(object_id)||quote(job_id)||quote(ended_at) FROM object_job_references ORDER BY object_id,job_id",
            "SELECT start||' '||hex(bytes) FROM object_chunks ORDER BY object_id,start",
        ].into_iter().map(|sql| store.connection().prepare(sql).unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_,_>>().unwrap()).collect()
    }
    async fn status(&self) -> UploadStatusAnswer {
        self.service
            .upload_status("alice", UploadStatusRequest::new(ID.into()))
            .await
            .unwrap()
    }
    async fn append(&self, offset: u64, data: &[u8]) -> Result<UploadAppendAnswer, Refusal> {
        self.service
            .upload_append_framed(
                "alice",
                UploadAppendHead {
                    upload_id: ID.into(),
                    offset,
                },
                data,
            )
            .await
    }
    async fn commit(&self) -> Result<UploadCommitAnswer, Refusal> {
        self.service
            .upload_commit("alice", UploadCommitRequest::new(ID.into()))
            .await
    }
    async fn complete(&self) {
        self.append(0, BYTES).await.unwrap();
        self.commit().await.unwrap();
    }
    async fn read(&self, offset: u64, length: u64) -> Result<ReadAnswer, Refusal> {
        self.service
            .read("alice", ReadRequest::new(ID.into(), offset, length))
            .await
    }
}

macro_rules! unchanged {
    ($fixture:ident, $call:expr, $code:literal) => {{
        let before = $fixture.snapshot();
        let error = $call.await.unwrap_err();
        assert_eq!(error.code, $code);
        assert_eq!(error.detail.class, RefusalClass::Permanent);
        assert_eq!($fixture.snapshot(), before);
        error
    }};
}

#[tokio::test]
async fn resolve_input_checks_scope_state_and_authoritative_facts_without_writes() {
    let f = Fixture::new();
    let value = MediaValue::new(
        "application/octet-stream".into(),
        BYTES.len() as u64,
        format!("{:x}", Sha256::digest(BYTES)),
    )
    .with_object_id(ID.into());
    unchanged!(
        f,
        f.service.resolve_input("alice", &value, "input.audio"),
        "upload_not_committed"
    );
    unchanged!(
        f,
        f.service.resolve_input("bob", &value, "input.audio"),
        "unknown_object"
    );
    let mut missing = value.clone();
    missing.object_id = Some("absent".into());
    unchanged!(
        f,
        f.service.resolve_input("alice", &missing, "input.audio"),
        "unknown_object"
    );
    f.complete().await;
    let before = f.snapshot();
    f.now(500);
    let (stored, bytes) = f
        .service
        .resolve_input("alice", &value, "input.audio")
        .await
        .unwrap();
    assert_eq!(stored, value);
    assert_eq!(bytes, BYTES);
    assert_eq!(f.snapshot(), before);
    for fact in ["mime", "bytes", "sha256"] {
        let mut bad = value.clone();
        match fact {
            "mime" => bad.mime = "audio/wav".into(),
            "bytes" => bad.bytes += 1,
            _ => bad.sha256 = "0".repeat(64),
        }
        let error = unchanged!(
            f,
            f.service
                .resolve_input("alice", &bad, "input.references[0]"),
            "object_mismatch"
        );
        assert_eq!(error.detail.members["field"], "input.references[0]");
    }
    f.now(RETENTION_MS);
    f.service.fire_timer(RETENTION_MS).await.unwrap();
    unchanged!(
        f,
        f.service.resolve_input("alice", &value, "input.audio"),
        "unknown_object"
    );
}

#[tokio::test]
async fn refusals_are_scoped_and_leave_every_row_and_byte_unchanged() {
    let f = Fixture::new();
    assert_eq!(
        unchanged!(
            f,
            f.service.upload_begin(
                "alice",
                UploadBeginRequest::new("x".into(), 0, "INVALID".into())
            ),
            "invalid_params"
        )
        .detail
        .members["field"],
        "sha256"
    );
    for (principal, id) in [("bob", ID), ("alice", "unknown")] {
        unchanged!(
            f,
            f.service
                .upload_status(principal, UploadStatusRequest::new(id.into())),
            "unknown_upload"
        );
        unchanged!(
            f,
            f.service.upload_append(
                principal,
                UploadAppendRequest::new(id.into(), 0, STANDARD.encode(BYTES))
            ),
            "unknown_upload"
        );
        unchanged!(
            f,
            f.service.upload_append_framed(
                principal,
                UploadAppendHead {
                    upload_id: id.into(),
                    offset: 0
                },
                BYTES
            ),
            "unknown_upload"
        );
        unchanged!(
            f,
            f.service
                .upload_commit(principal, UploadCommitRequest::new(id.into())),
            "unknown_upload"
        );
        unchanged!(
            f,
            f.service.read(principal, ReadRequest::new(id.into(), 0, 1)),
            "unknown_object"
        );
        unchanged!(
            f,
            f.service.reference_for_job(principal, id, "invented-job"),
            "unknown_object"
        );
    }
    unchanged!(f, f.read(0, 1), "upload_not_committed");
    unchanged!(
        f,
        f.service.reference_for_job("alice", ID, "invented-job"),
        "upload_not_committed"
    );
    unchanged!(f, f.commit(), "upload_size_mismatch");
    assert_eq!(
        unchanged!(f, f.append(1, BYTES), "upload_offset_mismatch")
            .detail
            .members["received"],
        0
    );
    unchanged!(
        f,
        f.service.upload_append(
            "alice",
            UploadAppendRequest::new(ID.into(), 0, "not base64!".into())
        ),
        "invalid_params"
    );
    let large = vec![0; CHUNK_MAX as usize + 1];
    unchanged!(f, f.append(0, &large), "upload_chunk_too_large");
    unchanged!(
        f,
        f.service.upload_append(
            "alice",
            UploadAppendRequest::new(ID.into(), 0, STANDARD.encode(&large))
        ),
        "upload_chunk_too_large"
    );
    f.complete().await;
    assert_eq!(
        unchanged!(f, f.append(BYTES.len() as u64, &[]), "invalid_params")
            .detail
            .members["field"],
        "upload_id"
    );
    unchanged!(
        f,
        f.service.upload_append(
            "alice",
            UploadAppendRequest::new(ID.into(), BYTES.len() as u64, "".into())
        ),
        "invalid_params"
    );
    for length in [0, CHUNK_MAX + 1] {
        assert_eq!(
            unchanged!(f, f.read(0, length), "invalid_params")
                .detail
                .members["field"],
            "length"
        );
    }
    assert_eq!(
        unchanged!(f, f.read(BYTES.len() as u64 + 1, 1), "invalid_params")
            .detail
            .members["field"],
        "offset"
    );
}

#[tokio::test]
async fn hash_mismatch_can_be_retried_without_losing_the_upload() {
    let f = Fixture::new();
    f.append(0, &vec![0; BYTES.len()]).await.unwrap();
    unchanged!(f, f.commit(), "upload_sha256_mismatch");
    assert_eq!(f.status().await.state, UploadState::Open);
    assert_eq!(f.status().await.received, BYTES.len() as u64);
}

#[tokio::test]
async fn commit_is_idempotent_and_reads_obey_binary_boundaries() {
    let f = Fixture::new();
    f.complete().await;
    let committed = f.commit().await.unwrap();
    assert_eq!(committed.state, UploadState::Committed);
    assert_eq!(committed.bytes, BYTES.len() as u64);
    assert_eq!(committed.sha256, format!("{:x}", Sha256::digest(BYTES)));
    assert_eq!(committed.mime, "application/octet-stream");
    assert_eq!(f.status().await.state, UploadState::Committed);
    assert_eq!(
        STANDARD
            .decode(f.read(0, CHUNK_MAX).await.unwrap().data)
            .unwrap(),
        BYTES
    );
    assert_eq!(
        STANDARD
            .decode(f.read(3, CHUNK_MAX).await.unwrap().data)
            .unwrap(),
        BYTES[3..]
    );
    assert_eq!(f.read(BYTES.len() as u64, 1).await.unwrap().data, "");
    let empty = f
        .service
        .upload_begin(
            "alice",
            UploadBeginRequest::new("x".into(), 0, format!("{:x}", Sha256::digest([]))),
        )
        .await
        .unwrap();
    assert_ne!(empty.upload_id, ID);
    assert_eq!(
        f.service
            .upload_commit("alice", UploadCommitRequest::new(empty.upload_id.clone()))
            .await
            .unwrap()
            .bytes,
        0
    );
    assert_eq!(
        f.service
            .read("alice", ReadRequest::new(empty.upload_id, 0, 1))
            .await
            .unwrap()
            .data,
        ""
    );
}

#[tokio::test]
async fn both_transports_accept_the_inclusive_chunk_cap() {
    let f = Fixture::new();
    let bytes = vec![0x80; CHUNK_MAX as usize];
    assert_eq!(f.append(0, &bytes).await.unwrap().received, CHUNK_MAX);
    assert_eq!(
        f.service
            .upload_append(
                "alice",
                UploadAppendRequest::new(ID.into(), CHUNK_MAX, STANDARD.encode(&bytes))
            )
            .await
            .unwrap()
            .received,
        CHUNK_MAX * 2
    );
}

#[tokio::test]
async fn idle_deadline_moves_only_on_successful_append_and_deletes_payload_rows() {
    let f = Fixture::new();
    assert_eq!(f.service.next_timer_ms().await.unwrap(), Some(RETENTION_MS));
    f.now(100);
    f.append(0, &BYTES[..3]).await.unwrap();
    f.now(200);
    f.status().await;
    unchanged!(f, f.append(0, &[1]), "upload_offset_mismatch");
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 100)
    );
    f.service.fire_timer(RETENTION_MS + 99).await.unwrap();
    assert_eq!(f.status().await.state, UploadState::Open);
    f.service.fire_timer(RETENTION_MS + 100).await.unwrap();
    assert_eq!(f.status().await.state, UploadState::Gone);
    assert_eq!(f.status().await.received, 3);
    assert!(f.snapshot()[1].is_empty());
    assert!(f.snapshot()[4].is_empty());
    assert_eq!(f.service.next_timer_ms().await.unwrap(), None);
    unchanged!(f, f.append(3, &[1]), "upload_gone");
    unchanged!(f, f.commit(), "upload_gone");
    unchanged!(f, f.read(0, 1), "unknown_object");
}

#[tokio::test]
async fn restart_loses_open_uploads_but_keeps_committed_objects_and_tombstones() {
    let f = Fixture::new();
    f.append(0, &BYTES[..3]).await.unwrap();
    let other = f
        .service
        .upload_begin(
            "alice",
            UploadBeginRequest::new("x".into(), 0, format!("{:x}", Sha256::digest([]))),
        )
        .await
        .unwrap();
    f.service
        .upload_commit("alice", UploadCommitRequest::new(other.upload_id.clone()))
        .await
        .unwrap();
    let restarted = Objects::new(f.store.clone(), f.clock.clone());
    restarted.startup().await.unwrap();
    assert_eq!(f.status().await.state, UploadState::Gone);
    assert!(f.snapshot()[1].is_empty());
    assert_eq!(f.snapshot()[2].len(), 1);
    assert_eq!(
        restarted
            .read("alice", ReadRequest::new(other.upload_id, 0, 1))
            .await
            .unwrap()
            .data,
        ""
    );
    let snapshot = f.snapshot();
    restarted.startup().await.unwrap();
    assert_eq!(snapshot, f.snapshot());
}

#[tokio::test]
async fn unreferenced_commit_retention_does_not_restart_on_repeat_commit() {
    let f = Fixture::new();
    f.now(500);
    f.complete().await;
    f.now(1000);
    f.commit().await.unwrap();
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 500)
    );
    f.service.fire_timer(RETENTION_MS + 499).await.unwrap();
    f.read(0, 1).await.unwrap();
    f.service.fire_timer(RETENTION_MS + 500).await.unwrap();
    unchanged!(f, f.read(0, 1), "unknown_object");
    assert!(f.snapshot()[2].is_empty());
}

#[tokio::test]
async fn job_references_wait_for_all_jobs_and_extend_from_latest_end_or_read() {
    let f = Fixture::new();
    f.complete().await;
    for job in ["first-job", "second-job"] {
        f.service.reference_for_job("alice", ID, job).await.unwrap();
    }
    f.service.job_ended("first-job", 100).await.unwrap();
    assert_eq!(f.service.next_timer_ms().await.unwrap(), None);
    f.service.fire_timer(RETENTION_MS * 2).await.unwrap();
    f.now(300);
    f.read(0, 1).await.unwrap();
    f.service.job_ended("second-job", 200).await.unwrap();
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 300)
    );
    f.service.job_ended("first-job", 900).await.unwrap();
    f.service
        .reference_for_job("alice", ID, "first-job")
        .await
        .unwrap();
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 300)
    );
    f.now(500);
    f.read(0, 1).await.unwrap();
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 500)
    );
    f.service
        .reference_for_job("alice", ID, "third-job")
        .await
        .unwrap();
    f.service.job_ended("third-job", 800).await.unwrap();
    assert_eq!(
        f.service.next_timer_ms().await.unwrap(),
        Some(RETENTION_MS + 800)
    );
    f.service.fire_timer(RETENTION_MS + 799).await.unwrap();
    assert_eq!(f.snapshot()[2].len(), 1);
    f.service.fire_timer(RETENTION_MS + 800).await.unwrap();
    assert!(f.snapshot()[2].is_empty());
    assert!(f.snapshot()[3].is_empty());
    assert!(f.snapshot()[4].is_empty());
}

#[tokio::test]
async fn output_reference_belongs_to_the_job_even_after_it_ends() {
    let f = Fixture::new();
    f.complete().await;
    let before = f.snapshot();
    assert!(!f.service.referenced_by_job(ID, "first-job").unwrap());
    assert_eq!(f.snapshot(), before);

    f.service
        .reference_for_job("alice", ID, "first-job")
        .await
        .unwrap();
    f.service.job_ended("first-job", 100).await.unwrap();
    assert!(f.service.referenced_by_job(ID, "first-job").unwrap());
    assert!(!f.service.referenced_by_job(ID, "second-job").unwrap());
    assert!(!f
        .service
        .referenced_by_job("other-object", "first-job")
        .unwrap());
}

#[tokio::test]
async fn failed_commit_transaction_rolls_back_the_object_and_upload_together() {
    let f = Fixture::new();
    f.append(0, BYTES).await.unwrap();
    f.store.lock().unwrap().connection().execute_batch("CREATE TRIGGER fail_commit BEFORE UPDATE OF state ON object_ids BEGIN SELECT RAISE(ABORT, 'injected failure'); END;").unwrap();
    let before = f.snapshot();
    assert_eq!(
        f.commit().await.unwrap_err().code,
        "object_store_unavailable"
    );
    assert_eq!(f.snapshot(), before);
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

impl Fixture {
    async fn store_bytes(&self, bytes: &[u8], stored_for: StoredFor<'_>) -> String {
        self.service
            .store_bytes(
                "alice",
                "application/json",
                bytes,
                digest(bytes),
                stored_for,
            )
            .await
            .unwrap()
            .object_id
            .unwrap()
    }
    async fn read_bytes(&self, id: &str, offset: u64, length: u64) -> Result<Vec<u8>, Refusal> {
        self.service
            .read_bytes("alice", ReadRequest::new(id.into(), offset, length))
            .await
    }
    async fn due(&self) -> Option<u64> {
        self.service.next_timer_ms().await.unwrap()
    }
}

#[tokio::test]
async fn a_store_with_whole_payloads_keeps_its_files_and_their_deadlines() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(&MIGRATIONS[..1]).unwrap();
    let facts = serde_json::to_string(&UploadBeginRequest::new(
        "x".into(),
        BYTES.len() as u64,
        digest(BYTES),
    ))
    .unwrap();
    let old = store.connection();
    let objects: [(&str, i64, &[Option<i64>]); 4] = [
        ("unused", 900, &[]),
        ("held", 900, &[None, Some(500)]),
        ("ended", 300, &[Some(400), Some(500)]),
        ("read", 900, &[Some(500)]),
    ];
    for (id, last_read, references) in objects {
        old.execute(
            "INSERT INTO object_ids VALUES (?1,'alice','committed',?2)",
            params![id, BYTES.len() as i64],
        )
        .unwrap();
        old.execute(
            "INSERT INTO object_values VALUES (?1,?2,?3,100,?4)",
            params![id, facts, BYTES, last_read],
        )
        .unwrap();
        for (job, ended_at) in references.iter().enumerate() {
            old.execute(
                "INSERT INTO object_job_references VALUES (?1,?2,?3)",
                params![id, format!("job-{job}"), ended_at],
            )
            .unwrap();
        }
    }
    old.execute("INSERT INTO object_ids VALUES (?1,'alice','open',3)", [ID])
        .unwrap();
    old.execute(
        "INSERT INTO object_uploads VALUES (?1,?2,?3,700)",
        params![ID, facts, &BYTES[..3]],
    )
    .unwrap();

    store.migrate(MIGRATIONS).unwrap();
    let due: Vec<(String, Option<i64>)> = store
        .connection()
        .prepare("SELECT id, due_at FROM object_values ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let hour = RETENTION_MS as i64;
    let expected = [
        ("ended", Some(hour + 500)),
        ("held", None),
        ("read", Some(hour + 900)),
        ("unused", Some(hour + 100)),
    ];
    assert_eq!(due, expected.map(|(id, due)| (id.to_owned(), due)));
    let store = Arc::new(Mutex::new(store));
    let clock = Arc::new(ManualClock::default());
    let f = Fixture {
        service: Objects::new(store.clone(), clock.clone()),
        store,
        clock,
    };
    assert_eq!(f.due().await, Some(700));
    for id in ["unused", "held", "ended", "read"] {
        assert_eq!(f.read_bytes(id, 2, CHUNK_MAX).await.unwrap(), BYTES[2..]);
    }
    f.append(3, &BYTES[3..]).await.unwrap();
    f.commit().await.unwrap();
    assert_eq!(f.read_bytes(ID, 0, CHUNK_MAX).await.unwrap(), BYTES);
}

#[tokio::test]
async fn an_append_adds_only_its_own_chunk_and_a_read_loads_only_what_it_needs() {
    let f = Fixture::new();
    f.append(0, &BYTES[..4]).await.unwrap();
    assert_eq!(f.append(4, &[]).await.unwrap().received, 4);
    f.append(4, &BYTES[4..7]).await.unwrap();
    f.append(7, &BYTES[7..]).await.unwrap();
    let chunks = ["0 00FF8001", "4 0203F0", "7 9F92A9"];
    assert_eq!(f.snapshot()[4], chunks);
    f.commit().await.unwrap();
    assert_eq!(f.snapshot()[4], chunks, "a commit copies nothing");

    for from in 0..=BYTES.len() {
        for length in 1..=BYTES.len() + 1 {
            let expected = &BYTES[from..BYTES.len().min(from + length)];
            let read = f.read_bytes(ID, from as u64, length as u64).await.unwrap();
            assert_eq!(read, expected, "{length} bytes from {from}");
        }
    }
    // A read that loaded the damaged chunk would fail.
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute("UPDATE object_chunks SET bytes='damaged' WHERE start=4", [])
        .unwrap();
    assert_eq!(f.read_bytes(ID, 0, 4).await.unwrap(), BYTES[..4]);
    assert_eq!(f.read_bytes(ID, 8, 2).await.unwrap(), BYTES[8..]);
    assert_eq!(
        f.read_bytes(ID, 3, 2).await.unwrap_err().code,
        "object_store_unavailable"
    );
}

#[tokio::test]
async fn a_file_may_be_larger_than_the_longest_row() {
    const ROW_MAX: usize = 10_000;
    let f = Fixture::new();
    // SQLite's own limit is a billion bytes. A small one shows the same.
    // SAFETY: the connection is open, and the call only sets a number on it.
    unsafe {
        rusqlite::ffi::sqlite3_limit(
            f.store.lock().unwrap().connection().handle(),
            rusqlite::ffi::SQLITE_LIMIT_LENGTH,
            ROW_MAX as i32,
        );
    }
    let bytes: Vec<u8> = (0..ROW_MAX * 3).map(|i| (i % 251) as u8).collect();
    let id = f
        .service
        .upload_begin(
            "alice",
            UploadBeginRequest::new("audio/wav".into(), bytes.len() as u64, digest(&bytes)),
        )
        .await
        .unwrap()
        .upload_id;
    for (index, chunk) in bytes.chunks(4_000).enumerate() {
        let head = UploadAppendHead {
            upload_id: id.clone(),
            offset: index as u64 * 4_000,
        };
        f.service
            .upload_append_framed("alice", head, chunk)
            .await
            .unwrap();
    }
    f.service
        .upload_commit("alice", UploadCommitRequest::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(f.read_bytes(&id, 0, CHUNK_MAX).await.unwrap(), bytes);
}

#[tokio::test]
async fn expired_objects_go_in_batches_and_take_nothing_else_along() {
    let f = Fixture::new();
    for _ in 0..BATCH_ROWS + 5 {
        f.store_bytes(&[1], StoredFor::Input).await;
    }
    f.now(10);
    let young = f.store_bytes(&[2], StoredFor::Input).await;
    // The fixture's idle upload is due as well.
    f.service.fire_timer(RETENTION_MS).await.unwrap();
    let left = f.snapshot();
    assert_eq!(left[1].len() + left[2].len(), 5 + 1 + 1);
    assert_eq!(f.due().await, Some(RETENTION_MS));
    f.service.fire_timer(RETENTION_MS).await.unwrap();
    assert_eq!(f.snapshot()[4], ["0 02"]);
    assert_eq!(f.due().await, Some(RETENTION_MS + 10));
    assert_eq!(f.read_bytes(&young, 0, 1).await.unwrap(), [2]);
}

#[tokio::test]
async fn a_batch_of_large_objects_ends_before_its_row_limit() {
    let f = Fixture::new();
    f.complete().await;
    f.now(1);
    let large = vec![0_u8; BATCH_BYTES as usize / 4 + 1];
    for _ in 0..5 {
        f.store_bytes(&large, StoredFor::Input).await;
    }
    f.service.fire_timer(RETENTION_MS + 1).await.unwrap();
    // The small object is the oldest, then four large ones reach the limit.
    assert_eq!(f.snapshot()[2].len(), 1);
}

#[test]
fn the_timer_reads_only_the_deadline_indexes() {
    let f = Fixture::new();
    let store = f.store.lock().unwrap();
    for sql in [NEXT_DUE, EXPIRED] {
        let mut statement = store
            .connection()
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        let params = vec![1_i64; statement.parameter_count()];
        let plan: Vec<String> = statement
            .query_map(rusqlite::params_from_iter(params), |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let tables: Vec<_> = plan
            .iter()
            .filter(|step| step.contains("object_"))
            .collect();
        assert!(tables.len() >= 2, "{plan:?}");
        assert!(
            tables
                .iter()
                .all(|step| step.starts_with("SEARCH") && step.contains("INDEX")),
            "{plan:?}"
        );
    }
}

#[tokio::test]
async fn stored_bytes_are_kept_for_whoever_needs_them() {
    const MINUTE_MS: u64 = 60_000;
    let f = Fixture::new();
    f.service.startup().await.unwrap();

    let input = f.store_bytes(BYTES, StoredFor::Input).await;
    f.now(59 * MINUTE_MS);
    f.read_bytes(&input, 0, 1).await.unwrap();
    assert_eq!(f.due().await, Some(60 * MINUTE_MS));
    f.service.fire_timer(60 * MINUTE_MS).await.unwrap();
    assert_eq!(
        f.read_bytes(&input, 0, 1).await.unwrap_err().code,
        "unknown_object"
    );

    f.now(0);
    let answer = f.store_bytes(BYTES, StoredFor::Answer).await;
    assert_eq!(f.due().await, Some(60 * MINUTE_MS));
    f.now(59 * MINUTE_MS);
    f.read_bytes(&answer, 0, 1).await.unwrap();
    f.service.fire_timer(61 * MINUTE_MS).await.unwrap();
    f.now(61 * MINUTE_MS);
    assert_eq!(
        f.read_bytes(&answer, 1, CHUNK_MAX).await.unwrap(),
        BYTES[1..]
    );
    f.service.fire_timer(121 * MINUTE_MS).await.unwrap();
    assert!(f.snapshot()[2].is_empty());

    let output = f.store_bytes(BYTES, StoredFor::Job("job")).await;
    assert!(f.service.referenced_by_job(&output, "job").unwrap());
    f.service.startup().await.unwrap();
    assert_eq!(f.due().await, None);
    // A reference that something else closed gets its due time at the next start.
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute("UPDATE object_job_references SET ended_at=5", [])
        .unwrap();
    f.service.startup().await.unwrap();
    assert_eq!(f.due().await, Some(121 * MINUTE_MS));
}

#[tokio::test]
async fn an_ended_job_keeps_only_the_results_that_are_still_to_be_handed_on() {
    let f = Fixture::new();
    f.complete().await;
    f.service
        .reference_for_job("alice", ID, "job")
        .await
        .unwrap();
    let output = f.store_bytes(&[1], StoredFor::Job("job")).await;
    let results = [output.clone()];
    f.service
        .job_ended_except("job", 100, &results)
        .await
        .unwrap();
    assert_eq!(f.due().await, Some(RETENTION_MS + 100));
    f.service.fire_timer(RETENTION_MS * 9).await.unwrap();
    assert_eq!(
        f.read_bytes(ID, 0, 1).await.unwrap_err().code,
        "unknown_object"
    );
    assert_eq!(f.read_bytes(&output, 0, 1).await.unwrap(), [1]);

    f.service.job_ended("job", 200).await.unwrap();
    assert_eq!(f.due().await, Some(RETENTION_MS + 200));
    f.service.reopen_for_job("job", &results).await.unwrap();
    assert_eq!(f.due().await, None);
    f.service.job_ended("job", 300).await.unwrap();
    f.now(400);
    f.service.result_fetched(&results).await.unwrap();
    assert_eq!(f.due().await, Some(RETENTION_MS + 400));
}

#[tokio::test]
async fn an_input_that_is_let_go_stays_only_while_a_job_refers_to_it() {
    let f = Fixture::new();
    let sha256 = format!("{:x}", Sha256::digest(BYTES));
    let stored = f
        .service
        .store_bytes("alice", "audio/wav", BYTES, sha256, StoredFor::Input)
        .await
        .unwrap();
    let id = stored.object_id.clone().unwrap();
    f.service
        .reference_for_job("alice", &id, "job")
        .await
        .unwrap();
    let held = || {
        let store = f.store.lock().unwrap();
        let chunks: i64 = store
            .connection()
            .query_row(
                "SELECT count(*) FROM object_chunks WHERE object_id=?1",
                [&id],
                |row| row.get(0),
            )
            .unwrap();
        chunks
    };
    f.service.discard("alice", &id).await.unwrap();
    assert_eq!(held(), 1);
    f.service.job_ended("job", 0).await.unwrap();
    assert_eq!(
        f.service.discard("bob", &id).await.unwrap_err().code,
        "unknown_upload"
    );
    assert_eq!(held(), 1);
    for _ in 0..2 {
        f.service.discard("alice", &id).await.unwrap();
        assert_eq!(held(), 0);
    }
    assert!(f
        .service
        .resolve_input("alice", &stored, "input.audio")
        .await
        .is_err());
}
