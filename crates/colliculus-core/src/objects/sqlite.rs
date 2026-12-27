use super::{ObjectService, StoredFor, UploadAppendHead};
use crate::{
    clock::Clock,
    store::{read_optional_u64, read_u64, Migration, Store},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{CheckError, Refusal, RefusalClass, RefusalDetail},
    objects::*,
    CHUNK_MAX,
};
use rusqlite::{params, Connection, OptionalExtension, Params, Row};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

const RETENTION_MS: u64 = 3_600_000;
/// Removing expired objects overwrites their bytes with zeros, and every other
/// service waits for the store meanwhile, so one batch ends at either limit.
const BATCH_ROWS: i64 = 64;
const BATCH_BYTES: u64 = 16 * 1024 * 1024;
/// What an answer's reference names in place of a job.
const ANSWER: &str = "answer";
pub(super) const MIGRATIONS: &[Migration] = &[
    Migration {
        module: "objects",
        version: 1,
        sql: include_str!("schema.sql"),
    },
    Migration {
        module: "objects",
        version: 2,
        sql: include_str!("chunks.sql"),
    },
];

const NEXT_DUE: &str = "SELECT min(due_at) FROM (
    SELECT min(idle_at) AS due_at FROM object_uploads
    UNION ALL SELECT min(due_at) FROM object_values)";
const EXPIRED: &str =
    "SELECT id, (SELECT received FROM object_ids WHERE object_ids.id=expired.id) FROM (
        SELECT id, idle_at AS due_at FROM object_uploads WHERE idle_at<=?1
        UNION ALL SELECT id, due_at FROM object_values WHERE due_at<=?1
        ORDER BY due_at LIMIT ?2) AS expired";

/// SQLite owns both metadata and bytes, so a refused operation cannot leave a partial write.
pub struct Objects {
    store: Arc<Mutex<Store>>,
    clock: Arc<dyn Clock>,
}

impl Objects {
    /// The caller applies `objects::migrations()` before startup, like other service owners.
    pub fn new(store: Arc<Mutex<Store>>, clock: Arc<dyn Clock>) -> Self {
        Self { store, clock }
    }

    /// Jobs sharing a principal still need their own reference before reading output.
    pub fn referenced_by_job(&self, object_id: &str, job_id: &str) -> Result<bool, Refusal> {
        let store = self.store.lock().map_err(|_| storage_error())?;
        store
            .connection()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM object_job_references WHERE object_id=?1 AND job_id=?2)",
                params![object_id, job_id],
                |row| row.get(0),
            )
            .map_err(db_error)
    }

    fn transaction<T>(
        &self,
        action: impl FnOnce(&Connection) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let mut store = self.store.lock().map_err(|_| storage_error())?;
        let tx = store.transaction().map_err(db_error)?;
        let result = action(&tx)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }

    fn append(
        &self,
        principal: &str,
        head: UploadAppendHead,
        payload: &[u8],
    ) -> Result<UploadAppendAnswer, Refusal> {
        self.transaction(|tx| {
            let (state, received) = upload(tx, principal, &head.upload_id)?;
            match state.as_str() {
                "gone" => return Err(refusal("upload_gone")),
                "committed" => return Err(invalid("upload_id")),
                _ => {}
            }
            if payload.len() as u64 > CHUNK_MAX {
                return Err(with_member(
                    refusal("upload_chunk_too_large"),
                    "field",
                    json!("data"),
                ));
            }
            if head.offset != received {
                return Err(with_member(
                    refusal("upload_offset_mismatch"),
                    "received",
                    json!(received),
                ));
            }
            if !payload.is_empty() {
                insert_chunk(tx, &head.upload_id, received, payload)?;
            }
            let received = received
                .checked_add(payload.len() as u64)
                .ok_or_else(storage_error)?;
            tx.execute(
                "UPDATE object_uploads SET idle_at=?2 WHERE id=?1",
                params![head.upload_id, deadline(self.clock.now_ms())],
            )
            .map_err(db_error)?;
            tx.execute(
                "UPDATE object_ids SET received=?2 WHERE id=?1",
                params![head.upload_id, integer(received)?],
            )
            .map_err(db_error)?;
            Ok(UploadAppendAnswer::new(received))
        })
    }
}

fn db_error(error: rusqlite::Error) -> Refusal {
    crate::store::sqlite_refusal(storage_error(), &error)
}
fn storage_error() -> Refusal {
    Refusal::new(
        "object_store_unavailable".into(),
        "object storage is unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}
fn refusal(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        code.replace('_', " "),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}
fn with_member(mut error: Refusal, key: &str, value: serde_json::Value) -> Refusal {
    error.detail.members.insert(key.into(), value);
    error
}
fn invalid(field: &str) -> Refusal {
    with_member(refusal("invalid_params"), "field", json!(field))
}
fn check_error(error: CheckError) -> Refusal {
    let result = refusal(&error.code);
    if let Some(field) = error.field {
        with_member(result, "field", json!(field))
    } else {
        result
    }
}
fn timestamp(now: u64) -> i64 {
    i64::try_from(now).unwrap_or(i64::MAX)
}
fn deadline(now: u64) -> i64 {
    timestamp(now.saturating_add(RETENTION_MS))
}

/// A size or offset for SQLite, which has no unsigned integers.
fn integer(value: u64) -> Result<i64, Refusal> {
    i64::try_from(value).map_err(|_| storage_error())
}

fn upload(tx: &Connection, principal: &str, id: &str) -> Result<(String, u64), Refusal> {
    tx.query_row(
        "SELECT state, received FROM object_ids WHERE principal=?1 AND id=?2",
        params![principal, id],
        |row| Ok((row.get(0)?, read_u64(row, 1)?)),
    )
    .optional()
    .map_err(db_error)?
    .ok_or_else(|| refusal("unknown_upload"))
}

/// The size of a committed object that this principal owns.
fn committed(connection: &Connection, principal: &str, id: &str) -> Result<u64, Refusal> {
    let (state, received) = upload(connection, principal, id).map_err(|error| {
        if error.code == "unknown_upload" {
            refusal("unknown_object")
        } else {
            error
        }
    })?;
    match state.as_str() {
        "open" => Err(refusal("upload_not_committed")),
        "gone" => Err(refusal("unknown_object")),
        _ => Ok(received),
    }
}

fn object_facts(connection: &Connection, principal: &str, id: &str) -> Result<MediaValue, Refusal> {
    committed(connection, principal, id)?;
    let facts = facts(connection, "object_values", id)?;
    Ok(MediaValue::new(facts.mime, facts.bytes, facts.sha256).with_object_id(id.into()))
}

fn commit_answer(facts: UploadBeginRequest) -> UploadCommitAnswer {
    UploadCommitAnswer::new(
        UploadState::Committed,
        facts.sha256,
        facts.mime,
        facts.bytes,
    )
}

fn facts(tx: &Connection, table: &str, id: &str) -> Result<UploadBeginRequest, Refusal> {
    let encoded: String = tx
        .query_row(
            &format!("SELECT facts FROM {table} WHERE id=?1"),
            [id],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    serde_json::from_str(&encoded).map_err(|_| storage_error())
}

fn insert_chunk(tx: &Connection, id: &str, start: u64, bytes: &[u8]) -> Result<(), Refusal> {
    let start = integer(start)?;
    tx.prepare_cached("INSERT INTO object_chunks(object_id, start, bytes) VALUES (?1, ?2, ?3)")
        .and_then(|mut statement| statement.execute(params![id, start, bytes]))
        .map(|_| ())
        .map_err(db_error)
}

fn chunk<'a>(row: &'a Row<'_>, column: usize) -> Result<&'a [u8], Refusal> {
    row.get_ref(column)
        .map_err(db_error)?
        .as_blob()
        .map_err(|_| storage_error())
}

/// Check an upload's length and hash without holding more than a chunk of it.
fn verify_chunks(tx: &Connection, id: &str, facts: &UploadBeginRequest) -> Result<(), Refusal> {
    let mut statement = tx
        .prepare_cached("SELECT bytes FROM object_chunks WHERE object_id=?1 ORDER BY start")
        .map_err(db_error)?;
    let mut rows = statement.query([id]).map_err(db_error)?;
    let (mut hash, mut size) = (Sha256::new(), 0);
    while let Some(row) = rows.next().map_err(db_error)? {
        let bytes = chunk(row, 0)?;
        hash.update(bytes);
        size += bytes.len() as u64;
    }
    if size != facts.bytes {
        return Err(refusal("upload_size_mismatch"));
    }
    if format!("{:x}", hash.finalize()) != facts.sha256 {
        return Err(refusal("upload_sha256_mismatch"));
    }
    Ok(())
}

/// The object's bytes from `from` up to `to`, loading only the chunks they are in.
fn read_range(connection: &Connection, id: &str, from: u64, to: u64) -> Result<Vec<u8>, Refusal> {
    if from >= to {
        return Ok(Vec::new());
    }
    let mut statement = connection
        .prepare_cached(
            "SELECT start, bytes FROM object_chunks WHERE object_id=?1 AND start<?3 AND start>=
                 (SELECT max(start) FROM object_chunks WHERE object_id=?1 AND start<=?2)
             ORDER BY start",
        )
        .map_err(db_error)?;
    let mut rows = statement
        .query(params![id, integer(from)?, integer(to)?])
        .map_err(db_error)?;
    let mut bytes = Vec::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        let position = from + bytes.len() as u64;
        let part = position
            .checked_sub(read_u64(row, 0).map_err(db_error)?)
            .and_then(|skip| chunk(row, 1).ok()?.get(usize::try_from(skip).ok()?..))
            .ok_or_else(storage_error)?;
        let wanted = usize::try_from(to - position).unwrap_or(usize::MAX);
        bytes.extend_from_slice(&part[..part.len().min(wanted)]);
    }
    if bytes.len() as u64 != to - from {
        return Err(storage_error());
    }
    Ok(bytes)
}

/// Make a stored object readable. As long as nothing refers to it, it expires
/// an hour from now, however often it is read.
fn publish(tx: &Connection, id: &str, facts: &str, now_ms: u64) -> Result<(), Refusal> {
    tx.execute(
        "INSERT INTO object_values(id, facts, committed_at, last_read, due_at)
             VALUES (?1, ?2, ?3, ?3, ?4)",
        params![id, facts, timestamp(now_ms), deadline(now_ms)],
    )
    .map(|_| ())
    .map_err(db_error)
}

/// Set the due time again after a change to what it follows from: open
/// references keep an object, and once all are closed it expires an hour after
/// the later of the last end and the last read.
fn set_due(tx: &Connection, which: &str, params: impl Params) -> Result<(), Refusal> {
    tx.prepare_cached(&format!(
        "UPDATE object_values SET due_at = CASE
             WHEN EXISTS (SELECT 1 FROM object_job_references r
                          WHERE r.object_id=object_values.id AND r.ended_at IS NULL) THEN NULL
             ELSE coalesce(
                 max(last_read, (SELECT max(r.ended_at) FROM object_job_references r
                                 WHERE r.object_id=object_values.id)),
                 committed_at) + {RETENTION_MS}
             END
         WHERE {which}"
    ))
    .and_then(|mut statement| statement.execute(params))
    .map(|_| ())
    .map_err(db_error)
}

fn mark_read(tx: &Connection, id: &str, now_ms: u64) -> Result<(), Refusal> {
    tx.prepare_cached("UPDATE object_values SET last_read=max(last_read, ?2) WHERE id=?1")
        .and_then(|mut statement| statement.execute(params![id, timestamp(now_ms)]))
        .map_err(db_error)?;
    set_due(tx, "id=?1", [id])
}

/// Run this UPDATE of a job's references, and keep the due times of the objects
/// they name in step.
fn change_references(
    tx: &Connection,
    job_id: &str,
    change: &str,
    params: impl Params,
) -> Result<(), Refusal> {
    tx.prepare_cached(change)
        .and_then(|mut statement| statement.execute(params))
        .map_err(db_error)?;
    set_due(
        tx,
        "id IN (SELECT object_id FROM object_job_references WHERE job_id=?1)",
        [job_id],
    )
}

fn end_references(
    tx: &Connection,
    job_id: &str,
    ended_at_ms: i64,
    kept: &[String],
) -> Result<(), Refusal> {
    let kept = serde_json::to_string(kept).map_err(|_| storage_error())?;
    change_references(
        tx,
        job_id,
        "UPDATE object_job_references SET ended_at=?2 WHERE job_id=?1 AND ended_at IS NULL
             AND object_id NOT IN (SELECT value FROM json_each(?3))",
        params![job_id, ended_at_ms, kept],
    )
}

/// Leaves only the id, so that a lost object stays distinguishable from an
/// unknown one. The bytes go with the change of state.
fn remove(tx: &Connection, id: &str) -> Result<(), Refusal> {
    for change in [
        "UPDATE object_ids SET state='gone' WHERE id=?1",
        "DELETE FROM object_uploads WHERE id=?1",
        "DELETE FROM object_values WHERE id=?1",
    ] {
        tx.prepare_cached(change)
            .and_then(|mut statement| statement.execute([id]))
            .map_err(db_error)?;
    }
    Ok(())
}

/// A job's references go with the objects they keep, an hour after the last
/// read. One that was never closed would keep its object for ever.
pub(crate) fn forget_job(tx: &Connection, job_id: &str, ended_at_ms: i64) -> Result<(), Refusal> {
    end_references(tx, job_id, ended_at_ms, &[])
}

#[async_trait]
impl ObjectService for Objects {
    fn reference_for_job_in_transaction(
        &self,
        transaction: &Connection,
        principal: &str,
        value: &MediaValue,
        field: &str,
        job_id: &str,
    ) -> Result<(), Refusal> {
        let id = value.object_id.as_deref().ok_or_else(|| invalid(field))?;
        let stored = object_facts(transaction, principal, id)?;
        check_object_facts(value, &stored, field).map_err(check_error)?;
        transaction
            .execute(
                "INSERT OR IGNORE INTO object_job_references(object_id, job_id) VALUES (?1, ?2)",
                params![id, job_id],
            )
            .map_err(db_error)?;
        set_due(transaction, "id=?1", [id])
    }

    async fn resolve_input(
        &self,
        principal: &str,
        value: &MediaValue,
        field: &str,
    ) -> Result<(MediaValue, Vec<u8>), Refusal> {
        let id = value.object_id.as_ref().ok_or_else(|| invalid(field))?;
        let store = self.store.lock().map_err(|_| storage_error())?;
        let connection = store.connection();
        let stored = object_facts(connection, principal, id)?;
        check_object_facts(value, &stored, field).map_err(check_error)?;
        let bytes = read_range(connection, id, 0, stored.bytes)?;
        Ok((stored, bytes))
    }
    async fn upload_begin(
        &self,
        principal: &str,
        request: UploadBeginRequest,
    ) -> Result<UploadBeginAnswer, Refusal> {
        if !sha256_is_valid(&request.sha256) {
            return Err(invalid("sha256"));
        }
        let encoded = serde_json::to_string(&request).map_err(|_| storage_error())?;
        let id = uuid::Uuid::new_v4().to_string();
        self.transaction(|tx| {
            tx.execute(
                "INSERT INTO object_ids(id, principal, state, received) VALUES (?1, ?2, 'open', 0)",
                params![id, principal],
            )
            .map_err(db_error)?;
            tx.execute(
                "INSERT INTO object_uploads(id, facts, idle_at) VALUES (?1, ?2, ?3)",
                params![id, encoded, deadline(self.clock.now_ms())],
            )
            .map_err(db_error)?;
            Ok(UploadBeginAnswer::new(id))
        })
    }

    async fn upload_append(
        &self,
        principal: &str,
        request: UploadAppendRequest,
    ) -> Result<UploadAppendAnswer, Refusal> {
        // Use the contract's decoder and cap; both transports then share the same state transition.
        let bytes = check_upload_append(&request, request.offset).map_err(check_error)?;
        self.append(
            principal,
            UploadAppendHead {
                upload_id: request.upload_id,
                offset: request.offset,
            },
            &bytes,
        )
    }

    async fn upload_append_framed(
        &self,
        principal: &str,
        head: UploadAppendHead,
        payload: &[u8],
    ) -> Result<UploadAppendAnswer, Refusal> {
        self.append(principal, head, payload)
    }

    async fn upload_status(
        &self,
        principal: &str,
        request: UploadStatusRequest,
    ) -> Result<UploadStatusAnswer, Refusal> {
        self.transaction(|tx| {
            let (state, received) = upload(tx, principal, &request.upload_id)?;
            let state = match state.as_str() {
                "open" => UploadState::Open,
                "committed" => UploadState::Committed,
                _ => UploadState::Gone,
            };
            Ok(UploadStatusAnswer::new(state, received))
        })
    }

    async fn upload_commit(
        &self,
        principal: &str,
        request: UploadCommitRequest,
    ) -> Result<UploadCommitAnswer, Refusal> {
        self.transaction(|tx| {
            let id = request.upload_id.as_str();
            let (state, _) = upload(tx, principal, id)?;
            if state == "gone" {
                return Err(refusal("upload_gone"));
            }
            if state != "open" {
                return Ok(commit_answer(facts(tx, "object_values", id)?));
            }
            let metadata = facts(tx, "object_uploads", id)?;
            verify_chunks(tx, id, &metadata)?;
            let encoded = serde_json::to_string(&metadata).map_err(|_| storage_error())?;
            publish(tx, id, &encoded, self.clock.now_ms())?;
            for change in [
                "DELETE FROM object_uploads WHERE id=?1",
                "UPDATE object_ids SET state='committed' WHERE id=?1",
            ] {
                tx.execute(change, [id]).map_err(db_error)?;
            }
            Ok(commit_answer(metadata))
        })
    }

    async fn read_bytes(&self, principal: &str, request: ReadRequest) -> Result<Vec<u8>, Refusal> {
        self.transaction(|tx| {
            let size = committed(tx, principal, &request.object_id)?;
            check_read(&request, size).map_err(check_error)?;
            let end = request.offset.saturating_add(request.length).min(size);
            let bytes = read_range(tx, &request.object_id, request.offset, end)?;
            mark_read(tx, &request.object_id, self.clock.now_ms())?;
            Ok(bytes)
        })
    }

    async fn store_bytes(
        &self,
        principal: &str,
        mime: &str,
        bytes: &[u8],
        sha256: String,
        stored_for: StoredFor<'_>,
    ) -> Result<MediaValue, Refusal> {
        let facts = UploadBeginRequest::new(mime.into(), bytes.len() as u64, sha256);
        let encoded = serde_json::to_string(&facts).map_err(|_| storage_error())?;
        let id = uuid::Uuid::new_v4().to_string();
        let now = self.clock.now_ms();
        self.transaction(|tx| {
            tx.execute(
                "INSERT INTO object_ids(id, principal, state, received)
                     VALUES (?1, ?2, 'committed', ?3)",
                params![id, principal, integer(facts.bytes)?],
            )
            .map_err(db_error)?;
            for (index, chunk) in bytes.chunks(CHUNK_MAX as usize).enumerate() {
                insert_chunk(tx, &id, index as u64 * CHUNK_MAX, chunk)?;
            }
            publish(tx, &id, &encoded, now)?;
            let (holder, ended_at) = match stored_for {
                StoredFor::Input => return Ok(()),
                StoredFor::Job(job_id) => (job_id, None),
                StoredFor::Answer => (ANSWER, Some(timestamp(now))),
            };
            tx.execute(
                "INSERT INTO object_job_references(object_id, job_id, ended_at)
                     VALUES (?1, ?2, ?3)",
                params![id, holder, ended_at],
            )
            .map_err(db_error)?;
            set_due(tx, "id=?1", [&id])
        })?;
        Ok(MediaValue::new(facts.mime, facts.bytes, facts.sha256).with_object_id(id))
    }

    async fn discard(&self, principal: &str, object_id: &str) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let (state, _) = upload(tx, principal, object_id)?;
            let needed: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM object_job_references
                                   WHERE object_id=?1 AND ended_at IS NULL)",
                    [object_id],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if state == "gone" || needed {
                return Ok(());
            }
            remove(tx, object_id)
        })
    }

    async fn startup(&self) -> Result<(), Refusal> {
        self.transaction(|tx| {
            // Keep only identity tombstones: lost uploads must stay distinguishable from unknown IDs.
            for change in [
                "UPDATE object_ids SET state='gone' WHERE id IN (SELECT id FROM object_uploads)",
                "DELETE FROM object_uploads",
            ] {
                tx.execute(change, []).map_err(db_error)?;
            }
            // A build that doesn't know this column may have used the store in
            // between and closed references without setting it. Such an object
            // would never expire.
            set_due(tx, "due_at IS NULL", [])
        })?;
        self.fire_timer(self.clock.now_ms()).await
    }

    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        self.transaction(|tx| {
            tx.query_row(NEXT_DUE, [], |row| read_optional_u64(row, 0))
                .map_err(db_error)
        })
    }

    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut statement = tx.prepare_cached(EXPIRED).map_err(db_error)?;
            let mut rows = statement
                .query(params![timestamp(now_ms), BATCH_ROWS])
                .map_err(db_error)?;
            let (mut expired, mut bytes) = (Vec::new(), 0);
            while bytes < BATCH_BYTES {
                let Some(row) = rows.next().map_err(db_error)? else {
                    break;
                };
                expired.push(row.get::<_, String>(0).map_err(db_error)?);
                bytes += read_u64(row, 1).map_err(db_error)?;
            }
            drop(rows);
            expired.iter().try_for_each(|id| remove(tx, id))
        })
    }

    async fn reference_for_job(
        &self,
        principal: &str,
        object_id: &str,
        job_id: &str,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let value = object_facts(tx, principal, object_id)?;
            self.reference_for_job_in_transaction(tx, principal, &value, "object_id", job_id)
        })
    }

    async fn job_ended(&self, job_id: &str, ended_at_ms: u64) -> Result<(), Refusal> {
        self.job_ended_except(job_id, ended_at_ms, &[]).await
    }

    async fn job_ended_except(
        &self,
        job_id: &str,
        ended_at_ms: u64,
        kept: &[String],
    ) -> Result<(), Refusal> {
        self.transaction(|tx| end_references(tx, job_id, timestamp(ended_at_ms), kept))
    }

    async fn reopen_for_job(&self, job_id: &str, object_ids: &[String]) -> Result<(), Refusal> {
        let ids = serde_json::to_string(object_ids).map_err(|_| storage_error())?;
        self.transaction(|tx| {
            change_references(
                tx,
                job_id,
                "UPDATE object_job_references SET ended_at=NULL WHERE job_id=?1
                     AND object_id IN (SELECT value FROM json_each(?2))",
                params![job_id, ids],
            )
        })
    }

    async fn result_fetched(&self, object_ids: &[String]) -> Result<(), Refusal> {
        let now = self.clock.now_ms();
        self.transaction(|tx| object_ids.iter().try_for_each(|id| mark_read(tx, id, now)))
    }
}

#[cfg(test)]
mod tests;
