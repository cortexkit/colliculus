use super::*;
use rustix::fs::{open, openat, Mode as FileMode, OFlags};
use std::{
    fs::File,
    io::Read,
    os::unix::fs::{MetadataExt, PermissionsExt},
    time::Duration,
};

const GROUP_OR_OTHER: u32 = 0o077;

pub(super) fn finding(
    location: &Location,
    folder: &Metadata,
    store: &Metadata,
) -> Result<Option<Finding>, CheckError> {
    let mut evidence = Vec::new();
    if exposed(folder) {
        evidence.push(path_evidence("data_dir", &location.folder)?);
    }
    if exposed(store) {
        evidence.push(path_evidence("store_path", &location.store())?);
    }
    if evidence.is_empty() {
        return Ok(None);
    }
    let id = FindingId::new(PERMISSIONS).map_err(|_| CheckError)?;
    let fix = Fix::safe(
        &id,
        false,
        vec!["Make Voice and Media's data folder and store readable only by you.".into()],
        5_000,
    )
    .map_err(|_| CheckError)?;
    Finding::new(
        id,
        Severity::Warning,
        "Voice and Media's data folder or store can be read by other accounts on this computer.",
        evidence,
        fix,
    )
    .and_then(|finding| {
        finding.with_detail(
            "Choose Fix it for this finding on the doctor page, or ask for fixes in the terminal.",
        )
    })
    .and_then(|finding| finding.with_commands(vec!["ck doctor --fix".into()]))
    .map(Some)
    .map_err(|_| CheckError)
}

fn exposed(metadata: &Metadata) -> bool {
    metadata.mode() & GROUP_OR_OTHER != 0
}

pub(super) fn preflight(location: &Location) -> Result<(), PreflightError> {
    location
        .folder_metadata()
        .map_err(|_| PreflightError::Failed)?;
    if location.has_sidecar().map_err(|_| PreflightError::Failed)? {
        return Err(PreflightError::FilesInUse);
    }
    location
        .store_metadata()
        .map_err(|_| PreflightError::Failed)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ApplyError {
    InUse,
    Changed,
    Failed,
}

pub(super) fn apply(location: &Location) -> FixOutcome {
    match tighten(location) {
        Ok(()) => FixOutcome::fixed(vec![]).unwrap(),
        Err(ApplyError::InUse) => FixOutcome::refused(FixRefusal::FilesInUse),
        Err(ApplyError::Changed) => FixOutcome::refused(FixRefusal::PlanChanged),
        Err(ApplyError::Failed) => FixOutcome::failed("permissions_not_fixed", vec![]).unwrap(),
    }
}

pub(super) fn tighten(location: &Location) -> Result<(), ApplyError> {
    let mut targets = Targets::open(location).map_err(|_| ApplyError::Changed)?;
    no_sidecars(location)?;
    // Applying a mode change must not recover a journal or create WAL sidecars.
    // Only the rollback-journal format used by Colliculus is eligible.
    let mut header = [0; 64];
    targets
        .store
        .read_exact(&mut header)
        .map_err(|_| ApplyError::Changed)?;
    if !header.starts_with(b"SQLite format 3\0") || header[18..20] != [1, 1] {
        return Err(ApplyError::Changed);
    }
    no_sidecars(location)?;

    // Hold the same writer exclusion as the module without waiting or
    // changing any SQLite pages. A running idle module can keep its connection.
    let mut connection =
        Connection::open_with_flags(location.store(), OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(sqlite_error)?;
    connection
        .busy_timeout(Duration::ZERO)
        .map_err(sqlite_error)?;
    no_sidecars(location)?;
    let lock = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(sqlite_error)?;
    no_sidecars(location)?;
    targets.tighten(location)?;
    lock.rollback().map_err(sqlite_error)?;
    drop(connection);
    Ok(())
}

fn no_sidecars(location: &Location) -> Result<(), ApplyError> {
    if location.has_sidecar().map_err(|_| ApplyError::Failed)? {
        Err(ApplyError::InUse)
    } else {
        Ok(())
    }
}

fn sqlite_error(error: rusqlite::Error) -> ApplyError {
    if busy(&error) {
        ApplyError::InUse
    } else {
        ApplyError::Failed
    }
}

struct Targets {
    folder: File,
    store: File,
}

impl Targets {
    fn open(location: &Location) -> io::Result<Self> {
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY;
        let mut folder = open(&location.home, flags, FileMode::empty())?;
        let relative = location
            .folder
            .strip_prefix(&location.home)
            .map_err(io::Error::other)?;
        for component in relative {
            folder = openat(
                &folder,
                component,
                flags | OFlags::NOFOLLOW,
                FileMode::empty(),
            )?;
        }
        let store = openat(
            &folder,
            STORE,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            FileMode::empty(),
        )?;
        let store = File::from(store);
        if !store.metadata()?.is_file() {
            return Err(io::Error::other("not a regular store file"));
        }
        Ok(Self {
            folder: folder.into(),
            store,
        })
    }

    fn tighten(&self, location: &Location) -> Result<(), ApplyError> {
        let folder = self.folder.metadata().map_err(|_| ApplyError::Failed)?;
        let store = self.store.metadata().map_err(|_| ApplyError::Failed)?;
        let folder_at_path = location
            .folder_metadata()
            .map_err(|_| ApplyError::Changed)?;
        let store_at_path = location.store_metadata().map_err(|_| ApplyError::Changed)?;
        if !same_inode(&folder, &folder_at_path)
            || !same_inode(&store, &store_at_path)
            || store.nlink() != 1
        {
            return Err(ApplyError::Changed);
        }

        // Use the opened handles so a replacement at either path cannot be
        // chmodded accidentally. An already-private target needs no write.
        for (file, metadata) in [(&self.folder, folder), (&self.store, store)] {
            if exposed(&metadata) {
                file.set_permissions(fs::Permissions::from_mode(
                    metadata.mode() & !GROUP_OR_OTHER,
                ))
                .map_err(|_| ApplyError::Failed)?;
            }
        }
        Ok(())
    }
}

fn same_inode(left: &Metadata, right: &Metadata) -> bool {
    (left.dev(), left.ino()) == (right.dev(), right.ino())
}
