//! Transaction-scoped job operations for atomic attempt accounting.

use crate::store::read_optional_u64;
use cortexkit_role_media::{
    describe::Engine,
    errors::{truncate_failure_message, Failure, Refusal},
    jobs::{JobOutput, SubmitRequest},
    usage::UsageDevice,
};
use cortexkit_role_routing::account::AccountForAnswer;
use rusqlite::{params, OptionalExtension, Transaction};

use super::sqlite::refusal;

/// A side-effect-free view read under the caller's transaction.
pub struct AccountingSnapshot {
    pub principal: String,
    pub request: SubmitRequest,
    pub caller_device: Option<UsageDevice>,
    pub engine: Engine,
    pub admission: Option<AccountForAnswer>,
    pub tool_job: bool,
    pub status: String,
    pub failure: Option<Failure>,
    pub output: Option<JobOutput>,
    pub ended_at_ms: Option<u64>,
    pub budget_request_id: Option<String>,
}

pub fn accounting_snapshot_in_transaction(
    tx: &Transaction<'_>,
    job_id: &str,
) -> Result<AccountingSnapshot, Refusal> {
    let raw = tx.query_row(
        "SELECT principal,request,engine,admission,status,failure,output,ended_at_ms,caller_device,
                EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id),budget_request_id FROM jobs WHERE id=?1",
        [job_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?, row.get::<_, String>(4)?, row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<String>>(6)?, read_optional_u64(row, 7)?, row.get::<_, Option<String>>(8)?, row.get(9)?, row.get(10)?)),
    ).optional().map_err(|_| storage())?.ok_or_else(|| refusal("unknown_job", false))?;
    Ok(AccountingSnapshot {
        principal: raw.0,
        request: serde_json::from_str(&raw.1).map_err(|_| storage())?,
        caller_device: raw
            .8
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| storage())?,
        engine: serde_json::from_str(&raw.2).map_err(|_| storage())?,
        admission: raw
            .3
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|_| storage())?,
        tool_job: raw.9,
        status: raw.4,
        failure: raw
            .5
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|_| storage())?,
        output: raw
            .6
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|_| storage())?,
        ended_at_ms: raw.7,
        budget_request_id: raw.10,
    })
}

/// Once a vendor request starts, let the owner settle the hold against usage.
/// A terminal job cannot take this transition because it might have released it.
pub fn mark_budget_sent(conn: &rusqlite::Connection, job_id: &str) -> Result<(), Refusal> {
    let changed = conn
        .execute(
            "UPDATE jobs SET budget_hold_id=NULL WHERE id=?1 AND status='running'",
            [job_id],
        )
        .map_err(|_| storage())?;
    if changed == 0 {
        return Err(refusal("job_not_running", false));
    }
    Ok(())
}

/// Publish running in the transaction that persists the attempt start. A lane
/// reservation alone must remain queued: cancellation can still prevent a send.
pub fn start_in_transaction(tx: &Transaction<'_>, job_id: &str) -> Result<(), Refusal> {
    let changed = tx.execute(
        "UPDATE jobs SET status='running' WHERE id=?1 AND (status='running' OR (status='queued' AND lane_slot IS NOT NULL))",
        [job_id],
    ).map_err(|_| storage())?;
    if changed == 0 {
        return Err(refusal("job_not_running", false));
    }
    Ok(())
}

/// The first terminal status wins; the returned view includes that exact failure.
/// The caller commits this job write together with its own accounting writes.
pub fn terminal_in_transaction(
    tx: &Transaction<'_>,
    job_id: &str,
    outcome: Result<JobOutput, Failure>,
    ended_at_ms: u64,
) -> Result<AccountingSnapshot, Refusal> {
    let row = accounting_snapshot_in_transaction(tx, job_id)?;
    if row.status != "running" {
        return Ok(row);
    }
    let (status, failure, output) = match outcome {
        Ok(output) => ("done", None, Some(output)),
        Err(mut failure) => {
            failure.message = truncate_failure_message(&failure.message);
            ("failed", Some(failure), None)
        }
    };
    tx.execute(
        "UPDATE jobs SET status=?2,failure=?3,output=?4,ended_at_ms=?5 WHERE id=?1 AND status='running'",
        params![job_id, status,
            failure.map(|value| serde_json::to_string(&value)).transpose().map_err(|_| storage())?,
            output.map(|value| serde_json::to_string(&value)).transpose().map_err(|_| storage())?,
            i64::try_from(ended_at_ms).map_err(|_| storage())?],
    ).map_err(|_| storage())?;
    accounting_snapshot_in_transaction(tx, job_id)
}

fn storage() -> Refusal {
    refusal("storage_unavailable", true)
}
