//! Transaction-scoped job operations for atomic attempt accounting.

use crate::store::read_optional_u64;
use cortexkit_role_media::{
    describe::Engine,
    errors::{truncate_failure_message, Failure, Refusal, RefusalClass},
    jobs::{JobOutput, SubmitRequest},
    usage::{UsageDevice, UsagePurpose},
};
use cortexkit_role_routing::account::AccountForAnswer;
use rusqlite::{params, OptionalExtension, Transaction};

use super::sqlite::refusal;

/// A side-effect-free view read under the caller's transaction.
pub(crate) struct AccountingSnapshot {
    pub(crate) principal: String,
    pub(crate) request: SubmitRequest,
    pub(crate) caller_device: Option<UsageDevice>,
    pub(crate) caller_purpose: Option<UsagePurpose>,
    pub(crate) engine: Engine,
    pub(crate) admission: Option<AccountForAnswer>,
    pub(crate) tool_job: bool,
    pub(crate) status: String,
    pub(crate) failure: Option<Failure>,
    pub(crate) deadline_at_ms: Option<u64>,
    pub(crate) ended_at_ms: Option<u64>,
    pub(crate) budget_request_id: Option<String>,
}

pub(crate) fn accounting_snapshot_in_transaction(
    tx: &Transaction<'_>,
    job_id: &str,
) -> Result<AccountingSnapshot, Refusal> {
    let raw = tx.query_row(
        "SELECT principal,request,engine,admission,status,failure,deadline_at_ms,ended_at_ms,caller_device,
                EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id),budget_request_id,caller_purpose FROM jobs WHERE id=?1",
        [job_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?, row.get::<_, String>(4)?, row.get::<_, Option<String>>(5)?,
            read_optional_u64(row, 6)?, read_optional_u64(row, 7)?, row.get::<_, Option<String>>(8)?, row.get(9)?, row.get(10)?, row.get::<_, Option<String>>(11)?)),
    ).optional().map_err(db)?.ok_or_else(|| refusal("unknown_job", false))?;
    Ok(AccountingSnapshot {
        principal: raw.0,
        request: serde_json::from_str(&raw.1).map_err(|_| storage())?,
        caller_device: raw
            .8
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| storage())?,
        caller_purpose: raw.11.map(UsagePurpose::new),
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
        deadline_at_ms: raw.6,
        ended_at_ms: raw.7,
        budget_request_id: raw.10,
    })
}

/// Once a vendor request starts, let the owner settle the hold against usage.
/// A terminal job cannot take this transition because it might have released it.
pub(crate) fn mark_budget_sent(conn: &rusqlite::Connection, job_id: &str) -> Result<(), Refusal> {
    let changed = conn
        .execute(
            "UPDATE jobs SET budget_hold_id=NULL WHERE id=?1 AND status='running'",
            [job_id],
        )
        .map_err(db)?;
    if changed == 0 {
        return Err(refusal("job_not_running", false));
    }
    Ok(())
}

/// Publish running in the transaction that persists the attempt start. A lane
/// reservation alone must remain queued: cancellation can still prevent a send.
/// The timer that ends late jobs can itself be late, so the deadline is checked
/// here too.
pub(crate) fn start_in_transaction(
    tx: &Transaction<'_>,
    job_id: &str,
    now_ms: u64,
) -> Result<(), Refusal> {
    let deadline = tx
        .query_row(
            "SELECT deadline_at_ms FROM jobs WHERE id=?1 AND (status='running' OR (status='queued' AND lane_slot IS NOT NULL))",
            [job_id],
            |row| read_optional_u64(row, 0),
        )
        .optional()
        .map_err(db)?
        .ok_or_else(|| refusal("job_not_running", false))?;
    if late(deadline, now_ms) {
        return Err(refusal(DEADLINE_EXCEEDED, true));
    }
    tx.execute("UPDATE jobs SET status='running' WHERE id=?1", [job_id])
        .map_err(db)?;
    Ok(())
}

/// End a running job and update its view, which then holds the exact failure
/// that was stored. The first terminal status wins: false means that the job
/// had already ended. The caller commits this job write together with its own
/// accounting writes.
pub(crate) fn terminal_in_transaction(
    tx: &Transaction<'_>,
    job_id: &str,
    row: &mut AccountingSnapshot,
    outcome: Result<JobOutput, Failure>,
    ended_at_ms: u64,
) -> Result<bool, Refusal> {
    if row.status != "running" {
        return Ok(false);
    }
    let (status, failure, output) = match in_time(row.deadline_at_ms, ended_at_ms, outcome) {
        Ok(output) => ("done", None, Some(output)),
        Err(mut failure) => {
            failure.message = truncate_failure_message(&failure.message);
            ("failed", Some(failure), None)
        }
    };
    tx.execute(
        "UPDATE jobs SET status=?2,failure=?3,output=?4,ended_at_ms=?5 WHERE id=?1 AND status='running'",
        params![job_id, status,
            failure.as_ref().map(serde_json::to_string).transpose().map_err(|_| storage())?,
            output.as_ref().map(serde_json::to_string).transpose().map_err(|_| storage())?,
            i64::try_from(ended_at_ms).map_err(|_| storage())?],
    ).map_err(db)?;
    row.status = status.into();
    row.failure = failure;
    row.ended_at_ms = Some(ended_at_ms);
    Ok(true)
}

const DEADLINE_EXCEEDED: &str = "deadline_exceeded";

pub fn deadline_exceeded() -> Failure {
    Failure::new(
        DEADLINE_EXCEEDED.into(),
        RefusalClass::Transient,
        "deadline exceeded".into(),
    )
}

pub(super) fn late(deadline_at_ms: Option<u64>, now_ms: u64) -> bool {
    deadline_at_ms.is_some_and(|deadline| deadline <= now_ms)
}

/// What a job ends with: an outcome that arrives at its deadline or later no
/// longer counts, whether or not the timer has noticed the deadline yet.
pub(super) fn in_time(
    deadline_at_ms: Option<u64>,
    now_ms: u64,
    outcome: Result<JobOutput, Failure>,
) -> Result<JobOutput, Failure> {
    if late(deadline_at_ms, now_ms) {
        return Err(deadline_exceeded());
    }
    outcome
}

fn db(error: rusqlite::Error) -> Refusal {
    crate::store::sqlite_refusal(storage(), &error)
}

fn storage() -> Refusal {
    refusal("storage_unavailable", true)
}
