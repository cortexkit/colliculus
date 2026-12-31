use super::*;
use colliculus_core::store::{Migration, Store};
use cortexkit_doctor::FixClass;

const STOP_AND_START: [&str; 2] = ["ck module stop colliculus", "ck module start colliculus"];

const FUTURE: &[Migration] = &[Migration {
    module: "jobs",
    version: 1234,
    sql: "CREATE TABLE future_jobs (id INTEGER)",
}];

fn scratch() -> (tempfile::TempDir, Location) {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_owned();
    let folder = home.join("cortexkit/colliculus");
    (dir, Location { home, folder })
}

fn seed(location: &Location) -> Store {
    fs::create_dir_all(&location.folder).unwrap();
    let mut store = Store::open(location.store()).unwrap();
    crate::service::migrate(&mut store).unwrap();
    #[cfg(unix)]
    {
        chmod(&location.folder, 0o700);
        chmod(&location.store(), 0o600);
    }
    store
}

fn only(location: &Location, mode: Mode, id: &str, severity: Severity) -> Finding {
    let findings = check_at(location, mode).unwrap();
    let ids: Vec<_> = findings
        .iter()
        .map(|finding| finding.id().as_str())
        .collect();
    assert_eq!(ids, [id]);
    let finding = findings.into_iter().next().unwrap();
    assert_eq!(finding.severity(), severity);
    if id != PERMISSIONS {
        assert_eq!(finding.fix().class(), FixClass::None);
    }
    finding
}

#[test]
fn missing_store_is_normal_and_creates_nothing() {
    let (_dir, location) = scratch();
    let finding = only(&location, Mode::Quick, "store.missing", Severity::Info);
    assert!(finding
        .summary()
        .contains("hasn't started on this computer yet"));
    assert!(fs::read_dir(location.home).unwrap().next().is_none());
}

#[test]
fn interrupted_rollback_journal_is_reported_without_recovery() {
    let (_dir, location) = scratch();
    drop(seed(&location));
    let database = fs::read(location.store()).unwrap();
    let journal = location.folder.join("media.sqlite-journal");
    let interrupted = [0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
    fs::write(&journal, interrupted).unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let finding = only(&location, mode, "store.not_checked", Severity::Info);
        assert!(finding
            .summary()
            .contains("last write to the store was interrupted"));
    }
    assert_eq!(fs::read(journal).unwrap(), interrupted);
    assert_eq!(fs::read(location.store()).unwrap(), database);
}

#[test]
fn stopped_store_is_checked_with_empty_sidecars() {
    let (_dir, location) = scratch();
    let mut store = seed(&location);
    store.migrate(FUTURE).unwrap();
    drop(store);
    let database = fs::read(location.store()).unwrap();
    let sidecars = SIDECARS.map(|name| location.folder.join(name));
    for path in &sidecars {
        fs::write(path, []).unwrap();
    }
    for mode in [Mode::Quick, Mode::Full] {
        only(&location, mode, "store.newer_than_program", Severity::Error);
    }
    assert_eq!(fs::read(location.store()).unwrap(), database);
    for path in &sidecars {
        assert!(fs::read(path).unwrap().is_empty());
    }
}

#[test]
fn unreadable_store_explains_the_cost_of_starting_with_an_empty_store() {
    let (_dir, location) = scratch();
    fs::create_dir_all(&location.folder).unwrap();
    let not_sqlite = [b'x'; 512];
    for contents in [not_sqlite.as_slice(), &[]] {
        fs::write(location.store(), contents).unwrap();
        let finding = only(&location, Mode::Quick, "store.unreadable", Severity::Error);
        let detail = finding.detail().unwrap();
        assert!(detail.contains("begins with an empty store"));
        assert!(detail.contains("jobs that were waiting"));
        assert_eq!(finding.commands(), STOP_AND_START);
    }
}

#[test]
fn a_damaged_store_in_the_usual_folder_comes_with_the_command_that_renames_it() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(if cfg!(windows) {
        r"AppData\Local"
    } else {
        ".local/share"
    });
    let folder = home.join("cortexkit").join("colliculus");
    let location = Location { home, folder };
    fs::create_dir_all(&location.folder).unwrap();
    fs::write(location.store(), [b'x'; 512]).unwrap();
    let finding = only(&location, Mode::Quick, "store.unreadable", Severity::Error);
    let [stop, rename, start] = finding.commands() else {
        panic!("expected three commands: {:?}", finding.commands());
    };
    assert_eq!([stop, start], STOP_AND_START);
    assert!(rename.contains("media.sqlite.damaged"), "{rename}");
    // Both texts can end up in a public report, where a path names the account.
    let private = dir.path().to_str().unwrap();
    for text in [rename.as_str(), finding.detail().unwrap()] {
        assert!(!text.contains(private), "{text}");
        assert!(text.contains("cortexkit"), "{text}");
    }
}

#[test]
fn store_newer_uses_each_owners_recorded_migrations() {
    let (_dir, location) = scratch();
    let store = seed(&location);
    // The global SQLite header version does not record Colliculus migrations.
    store
        .connection()
        .pragma_update(None, "user_version", 42)
        .unwrap();
    drop(store);
    assert!(check_at(&location, Mode::Quick).unwrap().is_empty());

    let mut store = Store::open(location.store()).unwrap();
    store
        .connection()
        .pragma_update(None, "user_version", 0)
        .unwrap();
    store.migrate(FUTURE).unwrap();
    drop(store);
    let finding = only(
        &location,
        Mode::Quick,
        "store.newer_than_program",
        Severity::Error,
    );
    let evidence: Vec<_> = finding
        .evidence()
        .iter()
        .map(|entry| (entry.name(), entry.value().clone()))
        .collect();
    assert!(evidence.contains(&("store_part", EvidenceValue::Code("jobs".into()))));
    let known = crate::service::store_migrations().count() as u64;
    assert!(evidence.contains(&("stored_version", EvidenceValue::Count(known + 1))));
    assert!(evidence.contains(&("known_version", EvidenceValue::Count(known))));
    let detail = finding.detail().unwrap();
    assert!(detail.contains("put back the copy of media.sqlite that was made before the update"));
    assert!(detail.contains("leave media.sqlite.usage-high-water as it is"));
    assert_eq!(finding.commands(), ["ck upgrade"]);
}

#[test]
fn a_start_refuses_a_newer_store_with_the_words_of_the_finding() {
    let (_dir, location) = scratch();
    let mut store = seed(&location);
    store.migrate(FUTURE).unwrap();
    drop(store);
    let before = fs::read(location.store()).unwrap();
    let mut store = Store::open(location.store()).unwrap();
    let refusal = crate::service::migrate(&mut store).unwrap_err().to_string();
    drop(store);
    assert_eq!(fs::read(location.store()).unwrap(), before);
    let id = "store.newer_than_program";
    let finding = only(&location, Mode::Quick, id, Severity::Error);
    assert_eq!(finding.summary(), refusal);
}

#[test]
fn integrity_check_is_full_only_and_reports_count_not_details() {
    let (_dir, location) = scratch();
    let store = seed(&location);
    store
        .connection()
        .execute_batch(
            "CREATE TABLE example (value TEXT);
             CREATE INDEX damaged_example ON example(value);
             INSERT INTO example VALUES ('healthy');",
        )
        .unwrap();
    let page_size: u32 = store
        .connection()
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    let page: u32 = store
        .connection()
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='damaged_example'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(store);
    // Damage only the index key, leaving the schema and migration table readable.
    // SQLite's read-only integrity check does not evaluate CHECK constraints.
    let path = location.store();
    let mut bytes = fs::read(&path).unwrap();
    let index = &mut bytes[((page - 1) * page_size) as usize..(page * page_size) as usize];
    let start = index
        .windows(7)
        .position(|bytes| bytes == b"healthy")
        .unwrap();
    index[start..start + 7].copy_from_slice(b"damaged");
    fs::write(&path, bytes).unwrap();
    assert!(check_at(&location, Mode::Quick).unwrap().is_empty());
    let finding = only(&location, Mode::Full, "store.corrupt", Severity::Error);
    let evidence = finding
        .evidence()
        .iter()
        .find(|value| value.name() == "problem_count")
        .unwrap();
    assert_eq!(evidence.value(), &EvidenceValue::Count(1));
    assert_eq!(finding.commands(), STOP_AND_START);
    assert!(!serde_json::to_string(&finding)
        .unwrap()
        .contains("damaged_example"));
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

#[cfg(unix)]
fn mode_bits(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[cfg(unix)]
#[test]
fn permissions_fix_only_removes_access_and_leaves_no_journal() {
    let (_dir, location) = scratch();
    drop(seed(&location));
    let before = fs::read(location.store()).unwrap();
    chmod(&location.folder, 0o555);
    chmod(&location.store(), 0o664);
    let finding = only(&location, Mode::Quick, PERMISSIONS, Severity::Warning);
    assert_eq!(finding.fix().class(), FixClass::Safe);
    assert!(!finding.fix().needs_stop());
    assert_eq!(finding.evidence().len(), 2);
    assert_eq!(finding.commands(), ["ck doctor --fix"]);

    let idle =
        Connection::open_with_flags(location.store(), OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    assert_eq!(permissions::tighten(&location), Ok(()));
    drop(idle);
    assert_eq!(mode_bits(&location.folder), 0o500);
    assert_eq!(mode_bits(&location.store()), 0o600);
    assert!(check_at(&location, Mode::Quick).unwrap().is_empty());
    // Applying an already satisfied plan leaves the private modes alone.
    assert_eq!(permissions::tighten(&location), Ok(()));
    assert_eq!(mode_bits(&location.folder), 0o500);
    assert_eq!(mode_bits(&location.store()), 0o600);
    assert_eq!(fs::read(location.store()).unwrap(), before);
    assert!(!location.has_sidecar().unwrap());
    chmod(&location.folder, 0o700);
}

#[cfg(unix)]
#[test]
fn permissions_fix_refuses_a_busy_writer_before_any_chmod() {
    let (_dir, location) = scratch();
    let store = seed(&location);
    chmod(&location.store(), 0o644);
    let transaction = store.connection().unchecked_transaction().unwrap();
    transaction
        .execute_batch("CREATE TABLE write_in_progress (id INTEGER)")
        .unwrap();
    assert_eq!(
        permissions::preflight(&location),
        Err(PreflightError::FilesInUse)
    );
    assert_eq!(
        permissions::tighten(&location),
        Err(permissions::ApplyError::InUse)
    );
    transaction.rollback().unwrap();
    // A reserved writer lock can exist before SQLite creates the journal.
    store.connection().execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(!location.has_sidecar().unwrap());
    assert_eq!(
        permissions::tighten(&location),
        Err(permissions::ApplyError::InUse)
    );
    store.connection().execute_batch("ROLLBACK").unwrap();
    assert_eq!(mode_bits(&location.store()), 0o644);
}

#[cfg(unix)]
#[test]
fn doctor_will_not_follow_a_store_link_outside_the_data_home() {
    let (_dir, location) = scratch();
    let (_outside_dir, outside) = scratch();
    drop(seed(&outside));
    fs::create_dir_all(&location.folder).unwrap();
    std::os::unix::fs::symlink(outside.store(), location.store()).unwrap();
    only(&location, Mode::Quick, "store.unreadable", Severity::Error);
    assert_eq!(
        permissions::tighten(&location),
        Err(permissions::ApplyError::Changed)
    );
    assert_eq!(mode_bits(&outside.store()), 0o600);
}

#[cfg(unix)]
#[test]
fn doctor_will_not_follow_a_journal_link_outside_the_data_home() {
    let (_dir, location) = scratch();
    let (_outside_dir, outside) = scratch();
    drop(seed(&location));
    drop(seed(&outside));
    std::os::unix::fs::symlink(
        outside.store(),
        location.folder.join("media.sqlite-journal"),
    )
    .unwrap();
    let finding = only(&location, Mode::Full, "store.not_checked", Severity::Info);
    assert!(finding
        .summary()
        .contains("couldn't tell whether the store is in use"));
}
