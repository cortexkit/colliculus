//! Jobs that a provider has accepted. From then on such a job costs money, whatever
//! happens here, so it isn't given up when this program restarts or when routing's
//! permission runs out. Asking about it costs nothing.

use super::sqlite::{refusal, storage};
use crate::store::read_u64;
use cortexkit_role_media::errors::Refusal;
use cortexkit_role_routing::account::AccountForAnswer;
use rusqlite::{params, Connection, OptionalExtension};

/// What it takes to go on with an accepted job, without the catalog, a new
/// permission or the media that was sent.
#[derive(Clone)]
pub struct VendorWork {
    /// The adapter's own note about the job. Nobody else reads it.
    pub reference: String,
    /// The address the job was sent to. The adapter checks the others against it.
    pub url: String,
    /// The permission the job was sent under. It names the account and the key, and
    /// routing gets all reports about the job under its id, also after it has lapsed.
    pub admission: AccountForAnswer,
    pub started_at_ms: u64,
}

/// Only for a running job: one that has ended meanwhile isn't asked about again.
pub(crate) fn save(conn: &Connection, job_id: &str, work: &VendorWork) -> Result<(), Refusal> {
    let changed = conn
        .execute(
            "INSERT INTO vendor_jobs(job_id,reference,url,admission,started_at_ms)
             SELECT id,?2,?3,?4,?5 FROM jobs WHERE id=?1 AND status='running'",
            params![
                job_id,
                work.reference,
                work.url,
                serde_json::to_string(&work.admission).map_err(|_| storage())?,
                i64::try_from(work.started_at_ms).map_err(|_| storage())?
            ],
        )
        .map_err(|_| storage())?;
    if changed == 0 {
        return Err(refusal("job_not_running", false));
    }
    Ok(())
}

/// A row that can't be read is no better than none: nobody can ask with it.
pub(super) fn load(conn: &Connection, job_id: &str) -> Result<Option<VendorWork>, Refusal> {
    let row = conn
        .prepare_cached(
            "SELECT reference,url,admission,started_at_ms FROM vendor_jobs WHERE job_id=?1",
        )
        .and_then(|mut statement| {
            statement
                .query_row([job_id], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get::<_, String>(2)?,
                        read_u64(row, 3)?,
                    ))
                })
                .optional()
        })
        .map_err(|_| storage())?;
    Ok(row.and_then(|(reference, url, admission, started_at_ms)| {
        Some(VendorWork {
            reference,
            url,
            admission: serde_json::from_str(&admission).ok()?,
            started_at_ms,
        })
    }))
}
