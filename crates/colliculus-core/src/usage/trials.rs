//! Switches off an engine whose replies this version can't read. Some engines
//! were built from their provider's documents alone. If those are wrong, every
//! job costs money and brings nothing. So after the first unreadable reply no new
//! job goes to the engine for a day, or until another build of Voice and Media runs.
//! It ends after a day because the reply may have come from somebody else, such as
//! the sign-in page of a hotel's network. Jobs that are already under way at the
//! engine are still paid for. Calls and dictation don't switch an engine off, and an
//! engine that ever gave a result stays on.

use crate::store::StoreResult;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    usage::{UsageRecord, UsageStatus},
};
use rusqlite::{params, Connection};
use std::{collections::HashMap, sync::OnceLock};

/// How a job fails whose reply couldn't be read.
const UNREADABLE_REPLY: &str = "vendor_malformed_reply";
/// The `reason` of the `engine_unavailable` refusal for a switched-off engine.
pub const SWITCHED_OFF_REASON: &str = "unreadable_reply";
pub const SWITCHED_OFF_MESSAGE: &str = "Voice and Media couldn't read this engine's reply, and nothing on this computer shows that it ever gave a result. The engine is off for a day, or until Voice and Media is updated.";
const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The name of this build, once the program has said which commit it is from.
static BUILD: OnceLock<String> = OnceLock::new();

/// Says which commit this program was built from, before it opens its store. Builds
/// between two releases have the same version number, and one of them may be the repair
/// that can read the engine's replies.
pub fn set_commit(commit: &str) {
    let _ = BUILD.set(build_name(commit));
}

/// Anything but a commit means that a developer built it from changed files. Then only
/// the version number is known.
pub(super) fn build_name(commit: &str) -> String {
    if commit.len() == 40 && commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        format!("{VERSION} {commit}")
    } else {
        VERSION.to_owned()
    }
}

fn build() -> &'static str {
    BUILD.get().map_or(VERSION, String::as_str)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trial {
    /// It ran, but it hasn't given a result yet.
    Tried,
    Proven,
    SwitchedOff,
}

/// Remembers how a use of an engine ended, in the transaction that ends it.
/// True means that the engine is switched off now.
pub(super) fn learn(connection: &Connection, record: &UsageRecord) -> StoreResult<bool> {
    let proven = matches!(record.status, UsageStatus::Done | UsageStatus::Ended);
    // Calls and dictation don't go through the job lane, so they never switch an
    // engine off.
    let unreadable = record.job_id.is_some()
        && record
            .failure
            .as_ref()
            .is_some_and(|failure| failure.code == UNREADABLE_REPLY);
    connection
        .prepare_cached(
            "INSERT INTO engine_trials(provider,model,proven,unreadable_in,off_until)
                 VALUES (?1,?2,?3,?4,iif(?4 IS NULL,0,unixepoch()+86400))
             ON CONFLICT(provider,model) DO UPDATE SET
                 proven=max(proven,excluded.proven),
                 unreadable_in=ifnull(excluded.unreadable_in,unreadable_in),
                 off_until=max(excluded.off_until,off_until)
             RETURNING proven=0 AND unreadable_in IS ?5 AND off_until>unixepoch()",
        )?
        .query_row(
            params![
                record.provider,
                record.model,
                proven,
                unreadable.then(build),
                build()
            ],
            |row| row.get(0),
        )
}

/// Every engine that was used on this computer, by provider and model.
pub fn all(connection: &Connection) -> StoreResult<HashMap<(String, String), Trial>> {
    connection
        .prepare_cached(
            "SELECT provider,model,proven,unreadable_in IS ?1 AND off_until>unixepoch()
             FROM engine_trials",
        )?
        .query_map([build()], |row| {
            let trial = match (row.get::<_, bool>(2)?, row.get::<_, bool>(3)?) {
                (true, _) => Trial::Proven,
                (false, true) => Trial::SwitchedOff,
                (false, false) => Trial::Tried,
            };
            Ok(((row.get(0)?, row.get(1)?), trial))
        })?
        .collect()
}

/// Whether the engine is switched off. A caller that knows only the model, because
/// the engine isn't declared any more, leaves out the provider.
pub fn switched_off(
    connection: &Connection,
    provider: Option<&str>,
    model: &str,
) -> StoreResult<bool> {
    connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM engine_trials WHERE model=?1
                 AND (?2 IS NULL OR provider=?2) AND proven=0 AND unreadable_in=?3
                 AND off_until>unixepoch())",
        )?
        .query_row(params![model, provider, build()], |row| row.get(0))
}

pub fn refusal() -> Refusal {
    let mut detail = RefusalDetail::new(RefusalClass::Permanent);
    detail
        .members
        .insert("reason".into(), SWITCHED_OFF_REASON.into());
    Refusal::new(
        "engine_unavailable".into(),
        SWITCHED_OFF_MESSAGE.into(),
        detail,
    )
}
