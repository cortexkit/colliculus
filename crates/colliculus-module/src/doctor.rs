//! On-disk diagnostics that do not start the module or its clients.

use colliculus_core::store::{newer_than, Newer};
use cortexkit_doctor::{
    module::{CheckError, FixOutcome, FixRefusal, PreflightError},
    store::{NotRead, Store as ReadOnlyStore, READ_PRAGMAS},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use rusqlite::{config::DbConfig, Connection, ErrorCode, OpenFlags};
use std::{
    fs::{self, Metadata},
    io,
    path::{Component, Path, PathBuf},
};

#[cfg(unix)]
mod permissions;
#[cfg(test)]
mod tests;

pub const MANIFEST: &str = include_str!("../doctor-manifest.json");
#[cfg(any(unix, test))]
const PERMISSIONS: &str = "permissions.not_owner_only";
const STORE: &str = "media.sqlite";
const SIDECARS: [&str; 3] = [
    "media.sqlite-journal",
    "media.sqlite-wal",
    "media.sqlite-shm",
];

struct Location {
    home: PathBuf,
    folder: PathBuf,
}

impl Location {
    fn resolve() -> Option<Self> {
        // The module data-directory resolver has platform defaults, but doctor
        // must never probe them.
        let home = PathBuf::from(std::env::var_os("XDG_DATA_HOME")?);
        if !home.is_absolute() {
            return None;
        }
        let folder = cortexkit_store_types::module_data_dir("colliculus");
        // The resolver appends slash-separated components, but Windows verbatim
        // paths (including canonical scratch homes) accept only backslashes.
        #[cfg(windows)]
        let folder = folder.replace('/', "\\");
        let folder = PathBuf::from(folder);
        let relative = folder.strip_prefix(&home).ok()?;
        if relative.as_os_str().is_empty()
            || !relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
        {
            return None;
        }
        Some(Self { home, folder })
    }

    fn store(&self) -> PathBuf {
        self.folder.join(STORE)
    }

    fn folder_metadata(&self) -> io::Result<Metadata> {
        // Inspect one component at a time rather than following a link out of
        // the runner's data home to a different directory or database.
        let relative = self
            .folder
            .strip_prefix(&self.home)
            .map_err(io::Error::other)?;
        let mut path = self.home.clone();
        let mut metadata = fs::metadata(&path)?;
        for component in relative {
            path.push(component);
            metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_dir() || is_link(&metadata) {
                return Err(io::Error::other("invalid store directory"));
            }
        }
        Ok(metadata)
    }

    fn store_metadata(&self) -> io::Result<Metadata> {
        let store = fs::symlink_metadata(self.store())?;
        if !store.is_file() || is_link(&store) {
            return Err(io::Error::other("invalid store file"));
        }
        Ok(store)
    }

    fn sidecar_entries(&self) -> impl Iterator<Item = io::Result<Metadata>> + '_ {
        SIDECARS.into_iter().filter_map(move |name| {
            match fs::symlink_metadata(self.folder.join(name)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                entry => Some(entry),
            }
        })
    }

    fn validate_sidecars(&self) -> io::Result<()> {
        // SQLite and the read helper inspect existing journals and logs. A link
        // or a special file might lead outside the data home or block the read.
        for entry in self.sidecar_entries() {
            let entry = entry?;
            if !entry.is_file() || is_link(&entry) {
                return Err(io::Error::other("invalid store sidecar"));
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    fn has_sidecar(&self) -> io::Result<bool> {
        self.sidecar_entries()
            .next()
            .transpose()
            .map(|entry| entry.is_some())
    }
}

fn is_link(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Junctions and other reparse points can redirect file access too.
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    metadata.is_symlink()
}

pub fn check(mode: Mode) -> Result<Vec<Finding>, CheckError> {
    check_at(&Location::resolve().ok_or(CheckError)?, mode)
}

fn check_at(location: &Location, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let path = location.store();
    let folder_metadata = match location.folder_metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return missing(&path),
        Err(_) => return unreadable(&path),
    };
    let store_metadata = match location.store_metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return missing(&path),
        Err(_) => return unreadable(&path),
    };
    if let Err(error) = location.validate_sidecars() {
        return Ok(vec![not_read(&NotRead::from(error))?]);
    }
    let state = match ReadOnlyStore::new(&path).read(|uri| {
        // SQLite accepts an empty file as a new database. An existing store
        // must contain at least one page, even at SQLite's smallest page size.
        if store_metadata.len() < 512 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        inspect(uri, mode)
    }) {
        Ok(Some(Ok(state))) => state,
        Ok(None) => return missing(&path),
        Ok(Some(Err(error))) if busy(&error) => return Ok(vec![not_read(&NotRead::InUse)?]),
        Ok(Some(Err(_))) => return unreadable(&path),
        Err(reason) => return Ok(vec![not_read(&reason)?]),
    };

    let mut findings = Vec::new();
    if let Some(newer) = &state.newer {
        findings.push(finding(
            "store.newer_than_program",
            Severity::Error,
            &newer.to_string(),
            vec![
                path_evidence("store_path", &path)?,
                code("store_part", &newer.part)?,
                count("stored_version", newer.stored)?,
                count("known_version", newer.known)?,
            ],
        )?
        .with_detail(
            "Voice and Media doesn't start with this store, and it changes nothing in it. Update Voice and Media again. Or, if you put the older version back on purpose, stop Voice and Media and put back the copy of media.sqlite that was made before the update. If there is a media.sqlite-journal, move it away first, because it belongs to the other file. Put back only media.sqlite, and leave media.sqlite.usage-high-water as it is.",
        )
        .and_then(|finding| finding.with_commands(vec!["ck upgrade".into()]))
        .map_err(|_| CheckError)?);
    }
    #[cfg(unix)]
    if let Some(finding) = permissions::finding(location, &folder_metadata, &store_metadata)? {
        findings.push(finding);
    }
    #[cfg(not(unix))]
    let _ = (folder_metadata, store_metadata);
    if state.problems > 0 {
        findings.push(with_recovery(&path, finding(
            "store.corrupt",
            Severity::Error,
            "Voice and Media's store failed its integrity check. To begin with an empty one, stop Voice and Media, rename media.sqlite in its data folder and start it again.",
            vec![
                path_evidence("store_path", &path)?,
                count("problem_count", state.problems)?,
            ],
        )?)?);
    }
    Ok(findings)
}

struct StoreState {
    newer: Option<Newer>,
    problems: u64,
}

fn inspect(uri: &str, mode: Mode) -> rusqlite::Result<StoreState> {
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.execute_batch(READ_PRAGMAS)?;

    // Colliculus records schema migrations per module in its own table; the
    // SQLite header's user_version is unused.
    let known: Vec<_> = crate::service::store_migrations().collect();
    let newer = newer_than(&connection, &known)?;
    let problems = if mode == Mode::Full {
        let mut statement = connection.prepare("PRAGMA integrity_check")?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(first) if first.get::<_, String>(0)? != "ok" => {
                let mut count = 1;
                while rows.next()?.is_some() {
                    count += 1;
                }
                count
            }
            _ => 0,
        }
    } else {
        0
    };
    Ok(StoreState { newer, problems })
}

fn busy(error: &rusqlite::Error) -> bool {
    matches!(
        error.sqlite_error_code(),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}

pub fn preflight(finding: &Finding) -> Result<(), PreflightError> {
    #[cfg(unix)]
    if finding.id().as_str() == PERMISSIONS {
        return permissions::preflight(&Location::resolve().ok_or(PreflightError::Failed)?);
    }
    let _ = finding;
    Err(PreflightError::Failed)
}

pub fn apply(finding: Finding) -> FixOutcome {
    #[cfg(unix)]
    if finding.id().as_str() == PERMISSIONS {
        if let Some(location) = Location::resolve() {
            return permissions::apply(&location);
        }
    }
    let _ = finding;
    FixOutcome::refused(FixRefusal::PlanChanged)
}

fn missing(path: &Path) -> Result<Vec<Finding>, CheckError> {
    Ok(vec![finding(
        "store.missing",
        Severity::Info,
        "Voice and Media hasn't started on this computer yet, so there's nothing to check.",
        vec![path_evidence("store_path", path)?],
    )?])
}

fn unreadable(path: &Path) -> Result<Vec<Finding>, CheckError> {
    Ok(vec![with_recovery(path, finding(
        "store.unreadable",
        Severity::Error,
        "Voice and Media can't read its store, so voice messages, calls and media won't work. To begin with an empty one, stop Voice and Media, rename media.sqlite in its data folder and start it again.",
        vec![path_evidence("store_path", path)?],
    )?)?])
}

fn not_read(reason: &NotRead) -> Result<Finding, CheckError> {
    let finding = reason.finding();
    if !matches!(reason, NotRead::InUse) {
        return Ok(finding);
    }
    // On Windows a running module always counts as using its store, so asking
    // again later would give the same answer.
    finding
        .with_detail(
            "That's normal while Voice and Media runs. If you think that its store is damaged, stop Voice and Media, run the check again and then start it.",
        )
        .and_then(|finding| {
            finding.with_commands(vec![
                "ck module stop colliculus".into(),
                "ck doctor --full".into(),
                "ck module start colliculus".into(),
            ])
        })
        .map_err(|_| CheckError)
}

/// Where the store lies if the person moved nothing, in the form that they would type.
/// Never the absolute path: `ck doctor --issue` publishes this text, and the path holds
/// the name of the account.
#[cfg(not(windows))]
const USUAL: (&str, &str, &str) = (
    ".local/share/cortexkit/colliculus/media.sqlite",
    "~/.local/share/cortexkit/colliculus",
    "mv -i ~/.local/share/cortexkit/colliculus/media.sqlite ~/.local/share/cortexkit/colliculus/media.sqlite.damaged",
);
#[cfg(windows)]
const USUAL: (&str, &str, &str) = (
    r"AppData\Local\cortexkit\colliculus\media.sqlite",
    r"$env:LOCALAPPDATA\cortexkit\colliculus",
    r#"Rename-Item "$env:LOCALAPPDATA\cortexkit\colliculus\media.sqlite" media.sqlite.damaged"#,
);

/// The short sentence names the way out, too: `ck` before 0.25.68 shows neither the
/// detail nor the commands.
fn with_recovery(store: &Path, finding: Finding) -> Result<Finding, CheckError> {
    let (path, folder, rename) = USUAL;
    let usual = store.ends_with(path);
    let folder = if usual { folder } else { "its data folder" };
    let mut commands = vec!["ck module stop colliculus".to_owned()];
    // Whoever copies the commands without this one would start with the same file again.
    commands.extend(usual.then(|| rename.to_owned()));
    commands.push("ck module start colliculus".into());
    finding
        .with_detail(format!(
            "Stop Voice and Media, rename media.sqlite in {folder} and keep the old file. Then start Voice and Media again: it begins with an empty store. You lose access to jobs that were waiting, recent results no app has fetched, and costs Spending Tracker hasn't read yet."
        ))
        .and_then(|finding| finding.with_commands(commands))
        .map_err(|_| CheckError)
}

fn finding(
    id: &str,
    severity: Severity,
    summary: &str,
    evidence: Vec<Evidence>,
) -> Result<Finding, CheckError> {
    let id = FindingId::new(id).map_err(|_| CheckError)?;
    Finding::new(id, severity, summary, evidence, Fix::none(false)).map_err(|_| CheckError)
}

fn count(name: &str, count: u64) -> Result<Evidence, CheckError> {
    Evidence::new(name, EvidenceValue::Count(count)).map_err(|_| CheckError)
}

fn code(name: &str, value: &str) -> Result<Evidence, CheckError> {
    Evidence::new(name, EvidenceValue::Code(value.into())).map_err(|_| CheckError)
}

fn path_evidence(name: &str, path: &Path) -> Result<Evidence, CheckError> {
    Evidence::new(
        name,
        EvidenceValue::Path {
            category: PathCategory::Data,
            path: path.to_string_lossy().into_owned(),
        },
    )
    .map_err(|_| CheckError)
}
