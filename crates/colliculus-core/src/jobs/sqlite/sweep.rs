//! Deletes a finished job a day after it ended, with the transcript, prompt,
//! names and inline media its row holds.

use super::{db, expire_sends, storage, Jobs};
use crate::{jobs::pending_budget, objects, routing, store::read_optional_u64, usage};
use cortexkit_role_media::errors::Refusal;
use rusqlite::{params, Connection, Transaction};
use std::collections::HashSet;

/// The media contract keeps results readable for at least an hour. A day also
/// lets a phone that was offline overnight still fetch its text.
pub(super) const KEEP_MS: u64 = 24 * 60 * 60 * 1000;
/// Each batch is one transaction, and every other service waits for the store
/// while it runs. Rows can hold megabytes of media, so bytes are limited too.
pub(super) const BATCH_ROWS: i64 = 200;
const BATCH_BYTES: i64 = 16 * 1024 * 1024;

/// Work outside this crate that reads a finished tool job's result later.
pub trait JobReaders: Send + Sync {
    /// The client job ids whose results are still to be read. Their rows are not
    /// deleted, and the files they name don't expire. Implementations must use
    /// this connection, not lock their store again.
    fn unread(&self, connection: &Connection) -> Result<HashSet<String>, Refusal>;
}

struct Finished {
    rowid: i64,
    id: String,
    client_job_id: String,
    ended_at_ms: i64,
    ended: bool,
    tool_job: bool,
}

/// The last row a batch looked at: when it ended, and its rowid.
type Position = (i64, i64);

#[derive(Default)]
pub(super) struct Batch {
    pub(super) last: Option<Position>,
    pub(super) deleted: u64,
    kept: u64,
}

impl Jobs {
    pub(super) fn next_sweep_ms(&self) -> Result<Option<u64>, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        let next_end = store
            .connection()
            .prepare_cached(
                "SELECT min(ended_at_ms) FROM jobs INDEXED BY jobs_finished WHERE ended_at_ms>?1",
            )
            .and_then(|mut statement| {
                statement.query_row([self.0.sweep.swept_through_ms()], |row| {
                    read_optional_u64(row, 0)
                })
            })
            .map_err(db)?;
        Ok(self.0.sweep.due_ms(next_end))
    }

    /// Never fails the caller: a job that is deleted an hour late does less
    /// harm than stopping every other job because a delete was refused.
    pub(super) async fn sweep_if_due(&self, now_ms: u64) -> Result<(), Refusal> {
        if self.next_sweep_ms()?.is_none_or(|due| due > now_ms) {
            return Ok(());
        }
        let (mut deleted, mut kept, mut position) = (0, 0, (-1, 0));
        let failed = loop {
            let batch = {
                // Retention must not remove a row while the lane is updating
                // its status or synchronizing object references.
                let _gate = self.0.gate.lock().await;
                self.sweep_batch(now_ms, position)
            };
            match batch {
                Ok(batch) => {
                    deleted += batch.deleted;
                    kept += batch.kept;
                    match batch.last {
                        Some(last) => position = last,
                        None => break None,
                    }
                }
                Err(error) => break Some(error),
            }
            tokio::task::yield_now().await;
        };
        self.0.sweep.swept(now_ms, kept > 0 || failed.is_some());
        if deleted > 0 {
            tracing::info!(deleted, kept, "deleted old jobs");
        }
        if let Some(error) = failed {
            tracing::warn!(code = %error.code, "could not delete old jobs");
        }
        Ok(())
    }

    pub(super) fn sweep_batch(&self, now_ms: u64, after: Position) -> Result<Batch, Refusal> {
        let mut store = self.0.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(db)?;
        let mut batch = Batch::default();
        let mut unread = None;
        for job in finished(&tx, self.0.sweep.cutoff_ms(now_ms), after)? {
            batch.last = Some((job.ended_at_ms, job.rowid));
            if self.still_needed(&tx, &job, now_ms, &mut unread)? {
                batch.kept += 1;
                continue;
            }
            usage::forget_job(&tx, &job.id)?;
            routing::forget_job(&tx, &job.id)?;
            objects::forget_job(&tx, &job.id, job.ended_at_ms)?;
            pending_budget::forget_job(&tx, &job.id)?;
            // tool_jobs rows go with their job through the foreign key.
            tx.prepare_cached("DELETE FROM jobs WHERE id=?1")
                .and_then(|mut statement| statement.execute([&job.id]))
                .map_err(db)?;
            batch.deleted += 1;
        }
        if batch.last.is_none() {
            routing::forget_jobless(&tx, now_ms, self.0.sweep.cutoff_ms(now_ms))?;
            expire_sends(&tx, now_ms)?;
        }
        tx.commit().map_err(db)?;
        Ok(batch)
    }

    /// Whether some part of the job's work isn't finished, or something still
    /// reads its row.
    fn still_needed(
        &self,
        tx: &Transaction<'_>,
        job: &Finished,
        now_ms: u64,
        unread: &mut Option<HashSet<String>>,
    ) -> Result<bool, Refusal> {
        // A task can still be writing after its job's end is stored, and a tool
        // job stays registered until routing has its finish report.
        if !job.ended
            || self
                .0
                .tasks
                .lock()
                .map_err(|_| storage())?
                .contains_key(&job.id)
            || self.0.tool_jobs.call(&job.id).is_some()
        {
            return Ok(true);
        }
        if job.tool_job {
            if let Some(readers) = self.0.readers.get() {
                let unread = match unread {
                    Some(unread) => unread,
                    None => unread.insert(readers.unread(tx)?),
                };
                if unread.contains(&job.client_job_id) {
                    return Ok(true);
                }
            }
        }
        Ok(usage::job_entry_owed(tx, &job.id, job.ended_at_ms, now_ms)?
            || routing::job_finish_owed(tx, &job.id, now_ms)?)
    }
}

fn finished(
    tx: &Transaction<'_>,
    cutoff_ms: i64,
    after: Position,
) -> Result<Vec<Finished>, Refusal> {
    // octet_length reads a value's size without loading it.
    let mut statement = tx
        .prepare_cached(
            "SELECT rowid,id,client_job_id,ended_at_ms,
                    status NOT IN ('queued','running') AND objects_linked=1 AND objects_ended=1
                        AND budget_hold_id IS NULL,
                    EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id),
                    octet_length(request)+coalesce(octet_length(output),0)
             FROM jobs INDEXED BY jobs_finished
             WHERE ended_at_ms<=?1 AND (ended_at_ms,rowid)>(?2,?3)
             ORDER BY ended_at_ms,rowid LIMIT ?4",
        )
        .map_err(db)?;
    let mut rows = statement
        .query(params![cutoff_ms, after.0, after.1, BATCH_ROWS])
        .map_err(db)?;
    let (mut jobs, mut bytes) = (Vec::new(), 0);
    while bytes < BATCH_BYTES {
        let Some(row) = rows.next().map_err(db)? else {
            break;
        };
        jobs.push(Finished {
            rowid: row.get(0).map_err(db)?,
            id: row.get(1).map_err(db)?,
            client_job_id: row.get(2).map_err(db)?,
            ended_at_ms: row.get(3).map_err(db)?,
            ended: row.get(4).map_err(db)?,
            tool_job: row.get(5).map_err(db)?,
        });
        bytes += row.get::<_, i64>(6).map_err(db)?;
    }
    Ok(jobs)
}
