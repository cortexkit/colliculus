//! Deletes the records of ended calls and dictation streams after 30 days.
//! They hold no spoken text: a call's transcript is erased once the agent has it,
//! at the latest 90 seconds after the call or when the module next starts.

use super::{
    service::{decode, published, storage},
    RealtimeStore, Record, Work,
};
use crate::store::read_optional_u64;
use cortexkit_role_media::errors::Refusal;
use rusqlite::{params, Transaction};

const BATCH_ROWS: i64 = 200;

/// The last record a batch looked at: when it ended, and its rowid.
type Position = (i64, i64);

#[derive(Default)]
struct Batch {
    last: Option<Position>,
    deleted: u64,
    kept: bool,
}

impl RealtimeStore {
    pub fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        let store = self.store.lock().map_err(|_| storage())?;
        let next_end = store
            .connection()
            .prepare_cached(concat!(
                "SELECT min(ended) FROM (
                    SELECT min(",
                ended_at_ms!(),
                ") AS ended FROM realtime_records INDEXED BY realtime_records_ended WHERE ",
                ended_at_ms!(),
                ">?1 UNION ALL
                    SELECT min(ended_at_ms) FROM realtime_ended_calls
                    INDEXED BY realtime_ended_calls_end WHERE ended_at_ms>?1)"
            ))
            .and_then(|mut statement| {
                statement.query_row([self.prune.swept_through_ms()], |row| {
                    read_optional_u64(row, 0)
                })
            })
            .map_err(|_| storage())?;
        Ok(self.prune.due_ms(next_end))
    }

    /// Like the job sweep, a refused delete is logged and tried again later
    /// instead of stopping the calls that are running.
    pub async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        if self.next_timer_ms()?.is_none_or(|due| due > now_ms) {
            return Ok(());
        }
        let cutoff = self.prune.cutoff_ms(now_ms);
        let (mut deleted, mut kept) = (0, false);
        let mut position = Some((-1, 0));
        let failed = loop {
            // Remembered ends go last: one whose call record stays must stay too.
            let batch = match position {
                Some(after) => self.prune_records(cutoff, after),
                None => self.prune_ended_calls(cutoff),
            };
            match batch {
                Ok(batch) => {
                    deleted += batch.deleted;
                    kept |= batch.kept;
                    if position.is_none() && batch.last.is_none() {
                        break None;
                    }
                    position = position.and(batch.last);
                }
                Err(error) => break Some(error),
            }
            tokio::task::yield_now().await;
        };
        self.prune.swept(now_ms, kept || failed.is_some());
        if deleted > 0 {
            tracing::info!(deleted, "deleted old call and dictation records");
        }
        if let Some(error) = failed {
            tracing::warn!(code = %error.code, "could not delete old call and dictation records");
        }
        Ok(())
    }

    fn prune_records(&self, cutoff_ms: i64, after: Position) -> Result<Batch, Refusal> {
        let mut store = self.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let rows = tx
            .prepare_cached(concat!(
                "SELECT ",
                ended_at_ms!(),
                ",rowid,kind,body FROM realtime_records INDEXED BY realtime_records_ended
                 WHERE ",
                ended_at_ms!(),
                "<=?1 AND (",
                ended_at_ms!(),
                ",rowid)>(?2,?3) ORDER BY ",
                ended_at_ms!(),
                ",rowid LIMIT ?4"
            ))
            .and_then(|mut statement| {
                statement
                    .query_map(params![cutoff_ms, after.0, after.1, BATCH_ROWS], |row| {
                        Ok((
                            (row.get(0)?, row.get(1)?),
                            row.get::<_, String>(2)?,
                            row.get::<_, Vec<u8>>(3)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|_| storage())?;
        let mut batch = Batch::default();
        for (position, kind, body) in rows {
            batch.last = Some(position);
            let needed = match decode::<Record>(&body) {
                Ok(record) => still_needed(&tx, &record, cutoff_ms)?,
                // Recovery skips a stream record it can't read, so nothing
                // will ever be sent for it. An unreadable call stops recovery.
                Err(_) => kind != "stream",
            };
            if needed {
                batch.kept = true;
                continue;
            }
            tx.prepare_cached("DELETE FROM realtime_records WHERE rowid=?1")
                .and_then(|mut statement| statement.execute([position.1]))
                .map_err(|_| storage())?;
            batch.deleted += 1;
        }
        tx.commit().map_err(|_| storage())?;
        Ok(batch)
    }

    fn prune_ended_calls(&self, cutoff_ms: i64) -> Result<Batch, Refusal> {
        let store = self.store.lock().map_err(|_| storage())?;
        let deleted = store
            .connection()
            .execute(
                "DELETE FROM realtime_ended_calls WHERE rowid IN (
                    SELECT ended.rowid FROM realtime_ended_calls AS ended
                    INDEXED BY realtime_ended_calls_end
                    WHERE ended.ended_at_ms<=?1 AND NOT EXISTS (
                        SELECT 1 FROM realtime_records WHERE kind='call'
                        AND principal=ended.principal AND work_id=ended.call_id)
                    LIMIT ?2)",
                params![cutoff_ms, BATCH_ROWS],
            )
            .map_err(|_| storage())?;
        Ok(Batch {
            last: (deleted == BATCH_ROWS as usize).then_some((0, 0)),
            deleted: deleted as u64,
            kept: false,
        })
    }
}

/// Whether the record still owes a finish report, a usage entry or a clean-up
/// at the provider. The clean-up mark covers all teardown steps, among them a
/// vendor cancel that is still being retried.
fn still_needed(tx: &Transaction<'_>, record: &Record, cutoff_ms: i64) -> Result<bool, Refusal> {
    if !record.terminal || record.cleanup_pending {
        return Ok(true);
    }
    match record.work {
        // Recovery sets the mark again on a stream whose release an older
        // build never saw acknowledged.
        Work::Stream { .. } if !record.admission_released => return Ok(true),
        Work::Stream { started: false } | Work::Gemini(_) | Work::OpenaiLive(_) => {
            return Ok(false);
        }
        Work::Stream { .. } | Work::Call { .. } => {}
    }
    // Recovery writes a missing entry only this long after the end.
    if i64::try_from(record.usage.finished_at_ms).is_ok_and(|end| end < cutoff_ms) {
        return Ok(false);
    }
    for usage in std::iter::once(&record.usage).chain(&record.transcription_usage) {
        if !published(tx, usage)? {
            return Ok(true);
        }
    }
    Ok(false)
}
