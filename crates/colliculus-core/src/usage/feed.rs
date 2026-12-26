use crate::store::read_u64;
use atomicwrites::{AllowOverwrite, AtomicFile};
use cortexkit_role_media::usage::UsageFeed;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

pub(crate) fn head(conn: &Connection) -> rusqlite::Result<UsageFeed> {
    conn.query_row(
        "SELECT feed_id, COALESCE((SELECT seq FROM sqlite_sequence WHERE name='usage_entries'),0) \
         FROM usage_feed_identity WHERE singleton=1",
        [],
        |row| Ok(UsageFeed::new(row.get(0)?, read_u64(row, 1)?)),
    )
}

/// Whether the store has the number of paid attempts, by which an older copy of it is
/// recognised. A store of the first public version doesn't have it, and neither does
/// one that tests set up only in part.
pub(crate) fn has_mark(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('usage_feed_identity')
                       WHERE name='paid_attempts')",
        [],
        |row| row.get(0),
    )
}

/// Why unfinished work of a store has to end instead of going on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Void {
    /// It may have been done and paid for since, by a program that worked on another
    /// copy of the store.
    Elsewhere,
    /// An update raised this store. Nobody has worked on it meanwhile, but undoing the
    /// update would bring back a copy in which the same work is unfinished, and the
    /// program from before the update wouldn't recognise it as a copy.
    Updated,
}

pub(crate) fn unfinished_is_void(conn: &Connection) -> rusqlite::Result<Option<Void>> {
    conn.query_row(
        "SELECT unfinished_void FROM usage_feed_identity WHERE singleton=1",
        [],
        |row| {
            Ok(match row.get::<_, i64>(0)? {
                0 => None,
                2 => Some(Void::Updated),
                _ => Some(Void::Elsewhere),
            })
        },
    )
}

/// Saves that recovery has to end the unfinished work. True means that the store didn't
/// say so before. Earlier versions of this program read every number but 0 as
/// `Elsewhere`.
pub(crate) fn void_unfinished(conn: &Connection, void: Void) -> rusqlite::Result<bool> {
    // An update says less than the news of another copy, so it never replaces it.
    let sql = match void {
        Void::Elsewhere => {
            "UPDATE usage_feed_identity SET unfinished_void=1 WHERE unfinished_void<>1"
        }
        Void::Updated => "UPDATE usage_feed_identity SET unfinished_void=2 WHERE unfinished_void=0",
    };
    conn.execute(sql, []).map(|changed| changed > 0)
}

pub(crate) fn unfinished_is_settled(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE usage_feed_identity SET unfinished_void=0 WHERE unfinished_void<>0",
        [],
    )
    .map(|_| ())
}

/// A paid attempt starts, or an update raises the store. The number is in the mark
/// beside the store before anything is sent, so every copy from before is behind it.
pub(crate) fn count_paid_attempt(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE usage_feed_identity SET paid_attempts=paid_attempts+1 WHERE singleton=1",
        [],
    )
    .map(|_| ())
}

/// How far a store has come. A copy of it is written beside the store, to tell an
/// older copy of the store from the one that ran here last.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Mark {
    id: String,
    head_seq: u64,
    /// Marks of older versions don't have it. Then it says nothing about the store.
    paid_attempts: Option<u64>,
}

impl Mark {
    fn of(conn: &Connection) -> rusqlite::Result<Self> {
        let feed = head(conn)?;
        let paid_attempts = conn.query_row(
            "SELECT paid_attempts FROM usage_feed_identity WHERE singleton=1",
            [],
            |row| read_u64(row, 0),
        )?;
        Ok(Self {
            id: feed.id,
            head_seq: feed.head_seq,
            paid_attempts: Some(paid_attempts),
        })
    }

    fn is_ahead_of(&self, store: &Self) -> bool {
        self.head_seq > store.head_seq
            || self
                .paid_attempts
                .is_some_and(|started| Some(started) > store.paid_attempts)
    }
}

#[derive(Default)]
pub(crate) struct Witness {
    path: Option<PathBuf>,
    prepared: bool,
    written: Option<Mark>,
    /// Shared, because a health check reads it and must not wait for the store.
    stale: Arc<AtomicBool>,
    #[cfg(test)]
    pub(crate) fail_writes: bool,
}

impl Witness {
    pub(crate) fn beside(database: &Path) -> Self {
        let mut path = database.as_os_str().to_owned();
        path.push(".usage-high-water");
        Self {
            path: Some(path.into()),
            ..Self::default()
        }
    }

    pub(crate) fn prepare(&mut self, conn: &Connection) -> rusqlite::Result<()> {
        if self.path.is_none() || self.prepared {
            return Ok(());
        }
        self.compare(conn)?;
        let mark = Mark::of(conn)?;
        self.prepared = true;
        self.refresh(mark, true);
        Ok(())
    }

    /// Finds out whether another copy of the store ran here last, and saves that in
    /// the store.
    pub(crate) fn compare(&mut self, conn: &Connection) -> rusqlite::Result<()> {
        let Some(path) = self.path.as_deref().filter(|_| !self.prepared) else {
            return Ok(());
        };
        self.written = read(path);
        let mark = Mark::of(conn)?;
        match &self.written {
            // Another store ran here last, or this one before it got its present
            // id: if a person puts the same backup of the store in its place a
            // second time, it still has the id that was replaced the first time.
            Some(written) if written.id != mark.id => {
                void_unfinished(conn, Void::Elsewhere)?;
                tracing::warn!("another usage store ran here last; ending unfinished work");
            }
            Some(written) if written.is_ahead_of(&mark) => {
                // Commit the new identity before publishing it to the witness.
                // The next start compares equal ids again, so the finding itself
                // has to be saved too, for a stop before recovery acts on it.
                let id = uuid::Uuid::new_v4().simple().to_string();
                conn.execute(
                    "UPDATE usage_feed_identity SET feed_id=?1, unfinished_void=1
                         WHERE singleton=1",
                    [&id],
                )?;
                tracing::warn!(
                    store_head_seq = mark.head_seq,
                    witness_head_seq = written.head_seq,
                    "usage store rolled back; rotated feed identity"
                );
            }
            Some(_) => {}
            // The mark gets the number of a paid attempt before anything is sent. If a
            // store has such a number and no mark, only the store may have been moved
            // here, and it can be older than the one that ran last.
            None if mark.paid_attempts > Some(0) => {
                void_unfinished(conn, Void::Elsewhere)?;
                tracing::warn!(
                    "the usage mark beside the store is missing or unreadable; ending unfinished work"
                );
            }
            None => {}
        }
        Ok(())
    }

    /// The update that compared the store with its mark and raised it is saved. True
    /// means that the mark says so too.
    pub(crate) fn raised(&mut self, conn: &Connection) -> bool {
        self.prepared = true;
        self.committed(conn, true);
        !self.stale.load(Ordering::Acquire)
    }

    pub(crate) fn staleness(&self) -> Arc<AtomicBool> {
        self.stale.clone()
    }

    pub(crate) fn committed(&mut self, conn: &Connection, log_failure: bool) {
        if self.path.is_some() {
            match Mark::of(conn) {
                Ok(mark) => self.refresh(mark, log_failure),
                Err(_) => {
                    self.stale.store(true, Ordering::Release);
                    tracing::warn!("could not read the committed usage feed head");
                }
            }
        }
    }

    pub(crate) fn witnessed_through(&self, feed: &UsageFeed) -> u64 {
        if self.path.is_none() {
            return feed.head_seq;
        }
        self.written
            .as_ref()
            .filter(|written| written.id == feed.id)
            .map_or(0, |written| written.head_seq)
    }

    fn refresh(&mut self, mark: Mark, log_failure: bool) {
        let Some(path) = &self.path else { return };
        if self.written.as_ref() == Some(&mark) {
            self.stale.store(false, Ordering::Release);
            return;
        }
        let stale = self.write(path, &mark).is_err();
        self.stale.store(stale, Ordering::Release);
        if !stale {
            self.written = Some(mark);
        } else if log_failure {
            tracing::warn!(
                store_head_seq = mark.head_seq,
                store_paid_attempts = mark.paid_attempts,
                "could not persist the usage feed high-water mark"
            );
        }
    }

    fn write(&self, path: &Path, mark: &Mark) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_writes {
            return Err(io::Error::other("injected witness write failure"));
        }
        // The replacement flushes the file and the rename before a read can use it.
        AtomicFile::new(path, AllowOverwrite)
            .write(|file| serde_json::to_writer(file, mark).map_err(io::Error::from))
            .map_err(io::Error::from)
    }
}

fn read(path: &Path) -> Option<Mark> {
    const MAX_BYTES: u64 = 256;
    let mut bytes = Vec::new();
    File::open(path)
        .ok()?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_BYTES {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}
