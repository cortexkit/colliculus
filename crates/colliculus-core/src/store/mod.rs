//! SQLite storage with ordered, transactional migrations supplied by each module.

pub use crate::usage::feed::Void;
use crate::usage::feed::{self, Witness};
use cortexkit_role_media::errors::Refusal;
use rusqlite::{params, Connection, Row, Transaction};
use std::{fmt, path::Path};

pub type StoreResult<T> = rusqlite::Result<T>;

/// Adds SQLite's diagnosis without changing the operation's refusal contract.
pub fn sqlite_refusal(mut refusal: Refusal, error: &rusqlite::Error) -> Refusal {
    use rusqlite::ErrorCode::*;
    // Only trouble with the file or the disk. A violated constraint, a wrong statement
    // or a row that can't be decoded is a fault of ours, and the library would say of
    // those, too, that the database can't be opened.
    if matches!(
        error.sqlite_error_code(),
        Some(
            DiskFull
                | DatabaseCorrupt
                | NotADatabase
                | DatabaseBusy
                | DatabaseLocked
                | CannotOpen
                | ReadOnly
                | PermissionDenied
                | SystemIoFailure
                | FileLockingProtocolFailed
        )
    ) {
        let cause = cortexkit_store::sqlite_error_cause(error, "colliculus");
        refusal
            .detail
            .members
            .insert("reason".into(), cause.code.into());
    }
    refusal
}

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

/// A step after which a program that doesn't know it can go on with the store.
#[derive(Debug, Clone, Copy)]
pub struct HarmlessStep {
    pub module: &'static str,
    pub version: u32,
    /// Why: what the older program does with the change, and what the newer one does
    /// with rows that the older one wrote after it. The step doesn't run again.
    pub because: &'static str,
}

/// The harmless ones among all migrations. A step that isn't named here counts as one
/// that a program has to know, so forgetting it only costs comfort: an update then keeps
/// a copy of the store, and undoing it loses what happened since.
///
/// Versions up to 0.2.0 don't read the mark that this leaves in the store. They refuse
/// every step that they don't know.
pub const HARMLESS_STEPS: &[HarmlessStep] = &[];

/// The number of the store in the release manifest: how many of these steps a program
/// has to know.
pub fn needed_steps(migrations: impl IntoIterator<Item = Migration>) -> usize {
    let migrations = migrations.into_iter();
    migrations
        .filter(|step| !is_harmless(step, HARMLESS_STEPS))
        .count()
}

fn is_harmless(step: &Migration, harmless: &[HarmlessStep]) -> bool {
    harmless
        .iter()
        .any(|mark| mark.module == step.module && mark.version == step.version)
}

/// A store that has been through a step which this program has to know and doesn't. This program
/// could start on it and seem healthy, but then fail at whatever that step changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Newer {
    /// The first part of the store with such a step.
    pub part: String,
    /// How many steps the store has been through.
    pub stored: u64,
    /// How many steps this program knows.
    pub known: u64,
}

impl fmt::Display for Newer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "This store was written by a newer version of Voice and Media. \
             The store has number {}, and this version knows stores up to number {}.",
            self.stored, self.known
        )
    }
}

/// Why a program can't start on its store.
#[derive(Debug)]
pub enum UpgradeError {
    Newer(Newer),
    Store(rusqlite::Error),
}

impl fmt::Display for UpgradeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Newer(newer) => newer.fmt(formatter),
            Self::Store(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for UpgradeError {}

impl From<rusqlite::Error> for UpgradeError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error)
    }
}

/// Compares the store with all migrations that the program has, without changing it.
pub fn newer_than(connection: &Connection, known: &[Migration]) -> StoreResult<Option<Newer>> {
    let has_table = |name: &str| {
        connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1 AND type='table')",
            [name],
            |row| row.get::<_, bool>(0),
        )
    };
    if !has_table("colliculus_migrations")? {
        return Ok(None);
    }
    let marked = has_table("colliculus_harmless_steps")?;
    let mut statement = connection
        .prepare("SELECT module, version FROM colliculus_migrations ORDER BY module, version")?;
    let steps = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<StoreResult<Vec<_>>>()?;
    let unknown = steps.iter().filter(|(module, version)| {
        !known.iter().any(|migration| {
            migration.module == module.as_str() && i64::from(migration.version) == *version
        })
    });
    for (part, version) in unknown {
        let harmless = marked
            && connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM colliculus_harmless_steps WHERE module=?1 AND version=?2)",
                params![part, version],
                |row| row.get(0),
            )?;
        if !harmless {
            return Ok(Some(Newer {
                part: part.clone(),
                stored: steps.len() as u64,
                known: known.len() as u64,
            }));
        }
    }
    Ok(None)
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

    /// `migrate` for a program's start, with all migrations that it has. It refuses a
    /// store that a newer version wrote and leaves it as it is.
    pub fn upgrade(&mut self, all: &[Migration]) -> Result<(), UpgradeError> {
        if let Some(newer) = newer_than(&self.connection, all)? {
            tracing::error!(
                stored = newer.stored,
                known = newer.known,
                "the store was written by a newer version of Voice and Media"
            );
            return Err(UpgradeError::Newer(newer));
        }
        self.migrate(all)?;
        Ok(())
    }

    /// Applies what the store doesn't have yet of one or more parts.
    pub fn migrate(&mut self, migrations: &[Migration]) -> rusqlite::Result<()> {
        self.migrate_marked(migrations, HARMLESS_STEPS)
    }

    fn migrate_marked(
        &mut self,
        migrations: &[Migration],
        harmless: &[HarmlessStep],
    ) -> rusqlite::Result<()> {
        let tx = self.connection.transaction()?;
        let recognises_copies = feed::has_mark(&tx)?;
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
                let is_harmless = is_harmless(&migration, harmless);
                // No copy is kept for a harmless step, so there is no second program
                // that could go on with the unfinished work.
                raised |= self.existed && !is_harmless;
                tx.execute_batch(migration.sql)?;
                if is_harmless {
                    tx.execute_batch(
                        "CREATE TABLE IF NOT EXISTS colliculus_harmless_steps (
                            module TEXT NOT NULL,
                            version INTEGER NOT NULL,
                            PRIMARY KEY (module, version)
                        );",
                    )?;
                    tx.execute(
                        "INSERT INTO colliculus_harmless_steps (module, version) VALUES (?1, ?2)",
                        params![migration.module, migration.version],
                    )?;
                }
                tx.execute(
                    "INSERT INTO colliculus_migrations (module, version) VALUES (?1, ?2)",
                    params![migration.module, migration.version],
                )?;
            }
        }
        // Before an update, a copy of the store is kept, and undoing the update puts it
        // back under the older program. Both programs would then go on with the work that
        // was unfinished at the copy, and pay for it twice. So one of them has to end it.
        let raised = raised && feed::has_mark(&tx)?;
        let mut ends_here = false;
        if raised {
            // Raising the number would hide that this store is itself an older copy.
            self.usage_witness.compare(&tx)?;
            feed::count_paid_attempt(&tx)?;
            ends_here = feed::void_unfinished(&tx, Void::Updated)?;
        }
        tx.commit()?;
        // With the mark beside the store ahead of the copy, the older program recognises
        // the copy and ends the work itself, so it goes on here. The first public version
        // can't do that: its store, with 19 steps, has no number to compare with the
        // mark. After that version the work ends here. It also does if the mark couldn't
        // be written, or if this program stops before it is.
        if raised && self.usage_witness.raised(&self.connection) && ends_here && recognises_copies {
            feed::unfinished_is_settled(&self.connection)?;
        }
        Ok(())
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

    /// A start on the store at `path`: first the usage part, then another one.
    fn start(path: &Path, usage: &[Migration], other: &[Migration]) -> Store {
        let mut store = Store::open(path).unwrap();
        store.migrate(usage).unwrap();
        store.migrate(other).unwrap();
        store
    }

    #[test]
    fn unfinished_work_goes_on_after_an_update_but_not_in_a_copy_from_before_it() {
        let usage = crate::usage::migrations();
        // The copy is opened by the program from before the update, or by the one that
        // raises it once more.
        let programs: [&[Migration]; 2] = [&[], MIGRATIONS];
        for program in programs {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("store.sqlite");
            let copy = dir.path().join("copy.sqlite");
            let void =
                |other: &[Migration]| start(&path, usage, other).unfinished_is_void().unwrap();
            // A brand-new store, although its parts are set up one after the other.
            assert_eq!(void(&[]), None);
            // An ordinary restart.
            assert_eq!(void(&[]), None);
            std::fs::copy(&path, &copy).unwrap();
            assert_eq!(void(MIGRATIONS), None);
            assert_eq!(void(MIGRATIONS), None);

            // Nothing was paid or recorded since.
            std::fs::copy(&copy, &path).unwrap();
            assert_eq!(void(program), Some(Void::Elsewhere));
        }
    }

    #[test]
    fn unfinished_work_ends_after_the_first_public_version() {
        let usage = crate::usage::migrations();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        drop(start(&path, &usage[..4], &[]));
        let void = |other: &[Migration]| start(&path, usage, other).unfinished_is_void().unwrap();
        assert_eq!(void(&[]), Some(Void::Updated));
        // It holds until recovery has dealt with it, also through another update.
        assert_eq!(void(MIGRATIONS), Some(Void::Updated));
        feed::unfinished_is_settled(Store::open(&path).unwrap().connection()).unwrap();
        assert_eq!(void(MIGRATIONS), None);
    }

    #[test]
    fn unfinished_work_ends_if_a_copy_from_before_the_update_could_not_be_recognised() {
        let usage = crate::usage::migrations();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        let new = start(&path, usage, &[]).unfinished_is_void().unwrap();
        assert_eq!(new, None);
        // Also what a stop between saving the update and writing the mark leaves.
        let mut store = Store::open(&path).unwrap();
        store.usage_witness.fail_writes = true;
        store.migrate(MIGRATIONS).unwrap();
        assert_eq!(store.unfinished_is_void().unwrap(), Some(Void::Updated));
        drop(store);
        let mut store = start(&path, usage, MIGRATIONS);
        assert_eq!(store.unfinished_is_void().unwrap(), Some(Void::Updated));
    }

    #[test]
    fn a_store_of_a_newer_version_is_refused_and_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        // Without a part, and without only its last step.
        for known in [&MIGRATIONS[..2], &MIGRATIONS[1..]] {
            let _ = std::fs::remove_file(&path);
            let mut store = Store::open(&path).unwrap();
            store.upgrade(MIGRATIONS).unwrap();
            drop(store);
            let before = std::fs::read(&path).unwrap();
            let mut store = Store::open(&path).unwrap();
            let UpgradeError::Newer(newer) = store.upgrade(known).unwrap_err() else {
                panic!("expected a refusal because of the version");
            };
            drop(store);
            assert_eq!((newer.stored, newer.known), (3, 2));
            let said = newer.to_string();
            assert!(said.contains("written by a newer version of Voice and Media"));
            assert!(said.contains("number 3,") && said.contains("number 2."));
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }

    #[test]
    fn a_program_goes_on_with_a_store_whose_newer_steps_are_all_harmless() {
        let usage = crate::usage::migrations();
        let mark = |module, version| HarmlessStep {
            module,
            version,
            because: "it only adds a table",
        };
        let known = [usage, &MIGRATIONS[..2]].concat();
        let all = [usage, MIGRATIONS].concat();
        for (harmless, opens) in [
            (&[mark("objects", 1)][..], true),
            (&[], false),
            // Another step of the same number says nothing about this one.
            (&[mark("jobs", 1)], false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("store.sqlite");
            drop(start(&path, &known, &[]));
            let mut store = Store::open(&path).unwrap();
            store.migrate_marked(&all, harmless).unwrap();
            // No copy is kept for a harmless step, so its unfinished work goes on.
            assert_eq!(store.unfinished_is_void().unwrap(), None);
            drop(store);

            let mut older = Store::open(&path).unwrap();
            assert_eq!(older.upgrade(&known).is_ok(), opens);
            assert_eq!(
                newer_than(older.connection(), &known).unwrap().is_none(),
                opens
            );
            if opens {
                assert_eq!(older.unfinished_is_void().unwrap(), None);
                drop(older);
                Store::open(&path).unwrap().upgrade(&all).unwrap();
            }
        }
    }

    #[test]
    fn a_harmless_step_names_its_reason() {
        for step in HARMLESS_STEPS {
            assert!(!step.because.trim().is_empty(), "{step:?}");
        }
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
