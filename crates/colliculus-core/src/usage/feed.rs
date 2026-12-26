use crate::store::read_u64;
use atomicwrites::{AllowOverwrite, AtomicFile};
use cortexkit_role_media::usage::UsageFeed;
use rusqlite::Connection;
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
};

pub(crate) fn head(conn: &Connection) -> rusqlite::Result<UsageFeed> {
    conn.query_row(
        "SELECT feed_id, COALESCE((SELECT seq FROM sqlite_sequence WHERE name='usage_entries'),0) \
         FROM usage_feed_identity WHERE singleton=1",
        [],
        |row| Ok(UsageFeed::new(row.get(0)?, read_u64(row, 1)?)),
    )
}

/// Stores that tests set up only in part don't have the feed's row.
fn has_mark(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('usage_feed_identity')
                       WHERE name='unfinished_void')",
        [],
        |row| row.get(0),
    )
}

/// Whether work that is unfinished in this store must end instead of going on.
/// It may have been done and paid for since, by a program that worked on another
/// copy of the store.
pub(crate) fn unfinished_is_void(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(has_mark(conn)?
        && conn.query_row(
            "SELECT unfinished_void FROM usage_feed_identity WHERE singleton=1",
            [],
            |row| row.get(0),
        )?)
}

pub(crate) fn void_unfinished(conn: &Connection) -> rusqlite::Result<()> {
    if has_mark(conn)? {
        conn.execute("UPDATE usage_feed_identity SET unfinished_void=1", [])?;
    }
    Ok(())
}

pub(crate) fn unfinished_is_settled(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE usage_feed_identity SET unfinished_void=0 WHERE unfinished_void<>0",
        [],
    )
    .map(|_| ())
}

#[derive(Default)]
pub(crate) struct Witness {
    path: Option<PathBuf>,
    prepared: bool,
    written: Option<UsageFeed>,
    pub(crate) stale: bool,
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
        let Some(path) = self.path.as_deref().filter(|_| !self.prepared) else {
            return Ok(());
        };
        self.written = read(path);
        let mut feed = head(conn)?;
        if let Some(written) = &self.written {
            if written.id == feed.id && written.head_seq > feed.head_seq {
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
                    store_head_seq = feed.head_seq,
                    witness_head_seq = written.head_seq,
                    "usage store rolled back; rotated feed identity"
                );
                feed.id = id;
            }
        }
        self.prepared = true;
        self.refresh(&feed, true);
        Ok(())
    }

    pub(crate) fn committed(&mut self, conn: &Connection) {
        if self.path.is_some() {
            match head(conn) {
                Ok(feed) => self.refresh(&feed, true),
                Err(_) => {
                    self.stale = true;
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

    pub(crate) fn refresh(&mut self, feed: &UsageFeed, log_failure: bool) {
        let Some(path) = &self.path else { return };
        if self.written.as_ref() == Some(feed) {
            self.stale = false;
            return;
        }
        self.stale = self.write(path, feed).is_err();
        if !self.stale {
            self.written = Some(feed.clone());
        } else if log_failure {
            tracing::warn!(
                store_head_seq = feed.head_seq,
                witness_head_seq = self.witnessed_through(feed),
                "could not persist the usage feed high-water mark"
            );
        }
    }

    fn write(&self, path: &Path, feed: &UsageFeed) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_writes {
            return Err(io::Error::other("injected witness write failure"));
        }
        // The replacement flushes the file and the rename before a read can use it.
        AtomicFile::new(path, AllowOverwrite)
            .write(|file| serde_json::to_writer(file, feed).map_err(io::Error::from))
            .map_err(io::Error::from)
    }
}

fn read(path: &Path) -> Option<UsageFeed> {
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
