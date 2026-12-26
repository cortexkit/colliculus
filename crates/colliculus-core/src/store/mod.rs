//! SQLite storage with ordered, transactional migrations supplied by each module.

pub use crate::usage::feed::Void;
use crate::usage::feed::{self, Witness};
use rusqlite::{params, Connection, Row, Transaction};
use std::path::Path;

pub type StoreResult<T> = rusqlite::Result<T>;

pub(crate) fn read_u64(row: &Row<'_>, column: usize) -> StoreResult<u64> {
    unsigned_integer(row.get(column)?, column)
}

pub(crate) fn read_optional_u64(row: &Row<'_>, column: usize) -> StoreResult<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(|value| unsigned_integer(value, column))
        .transpose()
}

fn unsigned_integer(value: i64, column: usize) -> StoreResult<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

#[derive(Debug, Clone, Copy)]
pub struct Migration {
    pub module: &'static str,
    pub version: u32,
    pub sql: &'static str,
}

/// Read each module's latest recorded migration version without initializing or migrating the store.
pub fn migration_versions(connection: &Connection) -> StoreResult<Vec<(String, i64)>> {
    let has_migrations = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='colliculus_migrations' AND type='table')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !has_migrations {
        return Ok(Vec::new());
    }
    let mut statement = connection
        .prepare("SELECT module, MAX(version) FROM colliculus_migrations GROUP BY module")?;
    let versions = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    versions.collect()
}

pub struct Store {
    connection: Connection,
    /// The store held something before this process opened it.
    existed: bool,
    usage_changed: std::sync::Arc<tokio::sync::Notify>,
    engine_switched_off: std::sync::Arc<tokio::sync::Notify>,
    pub(crate) usage_witness: Witness,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        let path = path.as_ref();
        let mut store = Self::from_connection(Connection::open(path)?)?;
        store.usage_witness = Witness::beside(path);
        Ok(store)
    }

    pub fn in_memory() -> rusqlite::Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(connection: Connection) -> rusqlite::Result<Self> {
        connection.pragma_update(None, "foreign_keys", "ON")?;
        // Overwrite deleted transcripts, prompts and media with zeros. SQLite
        // otherwise leaves them readable in the file until it reuses the space.
        connection.pragma_update(None, "secure_delete", "ON")?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS colliculus_migrations (
                module TEXT NOT NULL,
                version INTEGER NOT NULL,
                PRIMARY KEY (module, version)
            );",
        )?;
        let existed = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM colliculus_migrations)",
            [],
            |row| row.get(0),
        )?;
        Ok(Self {
            connection,
            existed,
            usage_changed: Default::default(),
            engine_switched_off: Default::default(),
            usage_witness: Witness::default(),
        })
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn usage_changed(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.usage_changed.clone()
    }

    pub fn notify_usage_committed(&self) {
        self.usage_changed.notify_one();
    }

    /// Signalled when a job's end switched its engine off. There is one listener,
    /// which takes the engine out of the declaration.
    pub fn engine_switched_off(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.engine_switched_off.clone()
    }

    pub(crate) fn notify_engine_switched_off(&self) {
        self.engine_switched_off.notify_one();
    }

    pub(crate) fn prepare_usage_feed(&mut self) -> StoreResult<()> {
        self.usage_witness.prepare(&self.connection)
    }

    /// Call after a usage transaction commits, or the start of a paid attempt, while still holding the store lock.
    pub(crate) fn checkpoint_usage_feed(&mut self) {
        self.usage_witness.committed(&self.connection, true);
    }

    /// Try again to write the mark that `checkpoint_usage_feed` already logged as
    /// failed.
    pub(crate) fn retry_usage_checkpoint(&mut self) {
        self.usage_witness.committed(&self.connection, false);
    }

    /// Whether recovery must end the work that is unfinished in this store, and why.
    /// The store can be an older copy of the one in which that work was done and paid.
    pub fn unfinished_is_void(&mut self) -> StoreResult<Option<Void>> {
        if !feed::has_mark(&self.connection)? {
            return Ok(None);
        }
        // This is what notices an older copy.
        self.prepare_usage_feed()?;
        feed::unfinished_is_void(&self.connection)
    }

    pub fn transaction(&mut self) -> rusqlite::Result<Transaction<'_>> {
        self.connection.transaction()
    }

    pub fn migrate(&mut self, migrations: &[Migration]) -> rusqlite::Result<()> {
        let tx = self.connection.transaction()?;
        let mut ordered = migrations.to_vec();
        ordered.sort_by_key(|migration| (migration.module, migration.version));
        let mut raised = false;
        for migration in ordered {
            let applied: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM colliculus_migrations WHERE module=?1 AND version=?2)",
                params![migration.module, migration.version],
                |row| row.get(0),
            )?;
            if !applied {
                raised = self.existed;
                tx.execute_batch(migration.sql)?;
                tx.execute(
                    "INSERT INTO colliculus_migrations (module, version) VALUES (?1, ?2)",
                    params![migration.module, migration.version],
                )?;
            }
        }
        // Before an update, a copy of the store is kept, and undoing the update puts
        // it back under the older program, which can't tell that it is a copy. Work
        // that was unfinished at the copy must therefore not go on here, or both
        // programs would pay for it.
        if raised {
            feed::void_unfinished(&tx, Void::Updated)?;
        }
        tx.commit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIGRATIONS: &[Migration] = &[
        Migration {
            module: "jobs",
            version: 2,
            sql: "INSERT INTO jobs VALUES (7);",
        },
        Migration {
            module: "jobs",
            version: 1,
            sql: "CREATE TABLE jobs (id INTEGER);",
        },
        Migration {
            module: "objects",
            version: 1,
            sql: "CREATE TABLE objects (id TEXT);",
        },
    ];

    #[test]
    fn bundled_sqlite_has_wal_reset_fix() {
        let store = Store::in_memory().unwrap();
        let version: String = store
            .connection()
            .query_row("SELECT sqlite_version()", [], |row| row.get(0))
            .unwrap();
        let parts: [u32; 3] = version
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        assert!(parts >= [3, 51, 3], "linked SQLite {version} is too old");
    }

    #[test]
    fn module_migrations_are_ordered_persistent_and_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        let mut store = Store::open(&path).unwrap();
        store.migrate(MIGRATIONS).unwrap();
        drop(store);
        let mut store = Store::open(&path).unwrap();
        store.migrate(MIGRATIONS).unwrap();
        let rows: i64 = store
            .connection()
            .query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 1);
        let migrations: i64 = store
            .connection()
            .query_row("SELECT count(*) FROM colliculus_migrations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(migrations, 3);
    }

    #[test]
    fn only_a_store_that_is_raised_by_a_start_ends_its_unfinished_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        let open = |migrations: &[Migration]| {
            let mut store = Store::open(&path).unwrap();
            store.migrate(crate::usage::migrations()).unwrap();
            store.migrate(migrations).unwrap();
            store
        };
        // A brand-new store, although its parts are set up one after the other.
        assert_eq!(open(&[]).unfinished_is_void().unwrap(), None);
        // An ordinary restart.
        assert_eq!(open(&[]).unfinished_is_void().unwrap(), None);
        let raised = open(MIGRATIONS).unfinished_is_void().unwrap();
        assert_eq!(raised, Some(Void::Updated));
        // It holds until recovery has dealt with it.
        let mut store = open(MIGRATIONS);
        assert_eq!(store.unfinished_is_void().unwrap(), Some(Void::Updated));
        feed::unfinished_is_settled(store.connection()).unwrap();
        drop(store);
        assert_eq!(open(MIGRATIONS).unfinished_is_void().unwrap(), None);
    }

    #[test]
    fn failed_migration_rolls_back_schema_and_bookkeeping() {
        let mut store = Store::in_memory().unwrap();
        let result = store.migrate(&[
            Migration {
                module: "objects",
                version: 1,
                sql: "CREATE TABLE objects (id TEXT);",
            },
            Migration {
                module: "objects",
                version: 2,
                sql: "not SQL",
            },
        ]);
        assert!(result.is_err());
        assert!(store.connection().prepare("SELECT * FROM objects").is_err());
        let count: i64 = store
            .connection()
            .query_row("SELECT count(*) FROM colliculus_migrations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
}
