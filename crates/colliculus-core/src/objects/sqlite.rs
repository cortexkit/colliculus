use super::{ObjectService, UploadAppendHead};
use crate::{
    clock::Clock,
    store::{read_optional_u64, read_u64, Migration, Store},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{CheckError, Refusal, RefusalClass, RefusalDetail},
    objects::*,
    CHUNK_MAX,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use std::sync::{Arc, Mutex};

const RETENTION_MS: u64 = 3_600_000;
pub(super) const MIGRATIONS: &[Migration] = &[Migration {
    module: "objects",
    version: 1,
    sql: include_str!("schema.sql"),
}];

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
            let mut bytes: Vec<u8> = tx
                .query_row(
                    "SELECT payload FROM object_uploads WHERE id=?1",
                    [&head.upload_id],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            bytes.extend_from_slice(payload);
            let received = u64::try_from(bytes.len()).map_err(|_| storage_error())?;
            tx.execute(
                "UPDATE object_uploads SET payload=?2, idle_at=?3 WHERE id=?1",
                params![head.upload_id, bytes, deadline(self.clock.now_ms())],
            )
            .map_err(db_error)?;
            tx.execute(
                "UPDATE object_ids SET received=?2 WHERE id=?1",
                params![
                    head.upload_id,
                    i64::try_from(received).map_err(|_| storage_error())?
                ],
            )
            .map_err(db_error)?;
            Ok(UploadAppendAnswer::new(received))
        })
    }
}

fn db_error(_: rusqlite::Error) -> Refusal {
    storage_error()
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

fn object_facts(connection: &Connection, principal: &str, id: &str) -> Result<MediaValue, Refusal> {
    let (state, _) = upload(connection, principal, id).map_err(|error| {
        if error.code == "unknown_upload" {
            refusal("unknown_object")
        } else {
            error
        }
    })?;
    match state.as_str() {
        "open" => return Err(refusal("upload_not_committed")),
        "gone" => return Err(refusal("unknown_object")),
        _ => {}
    }
    let facts: String = connection
        .query_row("SELECT facts FROM object_values WHERE id=?1", [id], |row| {
            row.get(0)
        })
        .map_err(db_error)?;
    let facts: UploadBeginRequest = serde_json::from_str(&facts).map_err(|_| storage_error())?;
    Ok(MediaValue::new(facts.mime, facts.bytes, facts.sha256).with_object_id(id.into()))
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

// Open job references have no deadline. Once all jobs end, the latest end/read wins.
const VALUE_DEADLINES: &str = "SELECT v.id, CASE
    WHEN EXISTS (SELECT 1 FROM object_job_references r WHERE r.object_id=v.id AND r.ended_at IS NULL) THEN NULL
    WHEN EXISTS (SELECT 1 FROM object_job_references r WHERE r.object_id=v.id)
        THEN max(v.last_read, (SELECT max(r.ended_at) FROM object_job_references r WHERE r.object_id=v.id)) + 3600000
    ELSE v.committed_at + 3600000 END AS due FROM object_values v";

/// A job's references go with the objects they keep, an hour after the last
/// read. One that the job never closed would keep its object for ever.
pub(crate) fn forget_job(tx: &Connection, job_id: &str, ended_at_ms: i64) -> Result<(), Refusal> {
    tx.prepare_cached(
        "UPDATE object_job_references SET ended_at=?2 WHERE job_id=?1 AND ended_at IS NULL",
    )
    .and_then(|mut statement| statement.execute(params![job_id, ended_at_ms]))
    .map(|_| ())
    .map_err(db_error)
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
        Ok(())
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
        let bytes: Vec<u8> = connection
            .query_row(
                "SELECT payload FROM object_values WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .map_err(db_error)?;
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
                "INSERT INTO object_uploads(id, facts, payload, idle_at) VALUES (?1, ?2, ?3, ?4)",
                params![id, encoded, &[] as &[u8], deadline(self.clock.now_ms())],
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
            let (state, _) = upload(tx, principal, &request.upload_id)?;
            if state == "gone" { return Err(refusal("upload_gone")); }
            let metadata = facts(tx, if state == "open" { "object_uploads" } else { "object_values" }, &request.upload_id)?;
            if state == "open" {
                let bytes: Vec<u8> = tx.query_row("SELECT payload FROM object_uploads WHERE id=?1", [&request.upload_id], |row| row.get(0)).map_err(db_error)?;
                verify_object(&bytes, metadata.bytes, &metadata.sha256).map_err(check_error)?;
                let now = timestamp(self.clock.now_ms());
                tx.execute("INSERT INTO object_values(id, facts, payload, committed_at, last_read) SELECT id, facts, payload, ?2, ?2 FROM object_uploads WHERE id=?1", params![request.upload_id, now]).map_err(db_error)?;
                tx.execute("DELETE FROM object_uploads WHERE id=?1", [&request.upload_id]).map_err(db_error)?;
                tx.execute("UPDATE object_ids SET state='committed' WHERE id=?1", [&request.upload_id]).map_err(db_error)?;
            }
            Ok(UploadCommitAnswer::new(UploadState::Committed, metadata.sha256, metadata.mime, metadata.bytes))
        })
    }

    async fn read(&self, principal: &str, request: ReadRequest) -> Result<ReadAnswer, Refusal> {
        self.transaction(|tx| {
            let (state, received) = upload(tx, principal, &request.object_id).map_err(|e| {
                if e.code == "unknown_upload" {
                    refusal("unknown_object")
                } else {
                    e
                }
            })?;
            match state.as_str() {
                "open" => return Err(refusal("upload_not_committed")),
                "gone" => return Err(refusal("unknown_object")),
                _ => {}
            }
            check_read(&request, received).map_err(check_error)?;
            let start = i64::try_from(request.offset + 1).map_err(|_| storage_error())?;
            let length = i64::try_from(request.length).map_err(|_| storage_error())?;
            let bytes: Vec<u8> = tx
                .query_row(
                    "SELECT coalesce(substr(payload, ?2, ?3), X'') FROM object_values WHERE id=?1",
                    params![request.object_id, start, length],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            tx.execute(
                "UPDATE object_values SET last_read=max(last_read, ?2) WHERE id=?1",
                params![request.object_id, timestamp(self.clock.now_ms())],
            )
            .map_err(db_error)?;
            Ok(ReadAnswer::new(STANDARD.encode(bytes)))
        })
    }

    async fn startup(&self) -> Result<(), Refusal> {
        self.transaction(|tx| {
            // Keep only identity tombstones: lost uploads must stay distinguishable from unknown IDs.
            tx.execute("UPDATE object_ids SET state='gone' WHERE state='open'", [])
                .map_err(db_error)?;
            tx.execute("DELETE FROM object_uploads", [])
                .map_err(db_error)?;
            Ok(())
        })?;
        self.fire_timer(self.clock.now_ms()).await
    }

    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        self.transaction(|tx| tx.query_row(&format!("SELECT min(due) FROM (SELECT idle_at AS due FROM object_uploads UNION ALL SELECT due FROM ({VALUE_DEADLINES}))"), [], |row| read_optional_u64(row, 0)).map_err(db_error))
    }

    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        self.transaction(|tx| {
            tx.execute("UPDATE object_ids SET state='gone' WHERE id IN (SELECT id FROM object_uploads WHERE idle_at<=?1)", [timestamp(now_ms)]).map_err(db_error)?;
            tx.execute("DELETE FROM object_uploads WHERE idle_at<=?1", [timestamp(now_ms)]).map_err(db_error)?;
            let expired = format!("SELECT id FROM ({VALUE_DEADLINES}) WHERE due<=?1");
            tx.execute(&format!("UPDATE object_ids SET state='gone' WHERE id IN ({expired})"), [timestamp(now_ms)]).map_err(db_error)?;
            tx.execute("DELETE FROM object_values WHERE id IN (SELECT id FROM object_ids WHERE state='gone')", []).map_err(db_error)?;
            Ok(())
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
        self.transaction(|tx| {
            tx.execute(
                "UPDATE object_job_references SET ended_at=?2 WHERE job_id=?1 AND ended_at IS NULL",
                params![job_id, timestamp(ended_at_ms)],
            )
            .map_err(db_error)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
