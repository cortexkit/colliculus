//! On-disk diagnostics that do not start the module or its clients.

use cortexkit_doctor::{
    module::{CheckError, FixOutcome, FixRefusal, PreflightError},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::{
    fs::{self, File, Metadata},
    io::{self, Read},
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
const SIDECARS: &[&str] = &[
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

    fn has_sidecar(&self) -> io::Result<bool> {
        for name in SIDECARS {
            match fs::symlink_metadata(self.folder.join(name)) {
                Ok(_) => return Ok(true),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        Ok(false)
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
    match location.has_sidecar() {
        Ok(true) => return in_use(&path),
        Ok(false) => (),
        Err(_) => return unreadable(&path),
    }
    let store_metadata = match location.store_metadata() {
        Ok(metadata) => metadata,
        Err(_) if matches!(location.has_sidecar(), Ok(true)) => return in_use(&path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return missing(&path),
        Err(_) => return unreadable(&path),
    };

    let state = inspect(&path, mode);
    // An immutable reader does not see SQLite's locks; discard its result if
    // we see a writer's sidecar after reading.
    match location.has_sidecar() {
        Ok(true) => return in_use(&path),
        Ok(false) => (),
        Err(_) => return unreadable(&path),
    }
    let state = match state {
        Ok(state) => state,
        Err(error) if busy(&error) => return in_use(&path),
        Err(_) => return unreadable(&path),
    };

    let mut findings = Vec::new();
    if let Some(ahead) = &state.newer {
        findings.push(finding(
            "store.newer_than_program",
            Severity::Error,
            "Voice and Media's store was saved by a newer version, so this version may fail to start or read it. Run `ck upgrade` to install the newest release.",
            vec![
                path_evidence("store_path", &path)?,
                code("store_part", &ahead.module)?,
                count("stored_version", ahead.stored)?,
                count("known_version", ahead.known)?,
            ],
        )?);
    }
    #[cfg(unix)]
    if let Some(finding) = permissions::finding(location, &folder_metadata, &store_metadata)? {
        findings.push(finding);
    }
    #[cfg(not(unix))]
    let _ = (folder_metadata, store_metadata);
    if state.problems > 0 {
        findings.push(finding(
            "store.corrupt",
            Severity::Error,
            "Voice and Media's store failed its integrity check. Rename media.sqlite in its data folder and restart Voice and Media: it starts with an empty store.",
            vec![
                path_evidence("store_path", &path)?,
                count("problem_count", state.problems)?,
            ],
        )?);
    }
    Ok(findings)
}

struct StoreState {
    newer: Option<Ahead>,
    problems: u64,
}

/// The first part of the store whose recorded schema is ahead of this build.
struct Ahead {
    module: String,
    stored: u64,
    known: u64,
}

fn inspect(path: &Path, mode: Mode) -> rusqlite::Result<StoreState> {
    // Refuse anything that isn't a SQLite file before SQLite opens it.
    header(&mut open_header(path).map_err(|_| rusqlite::Error::InvalidQuery)?)
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    let connection = Connection::open_with_flags(
        immutable_uri(path),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;

    // Colliculus records schema migrations per module in its own table; the
    // SQLite header's user_version is unused. Start-up doesn't refuse a newer
    // store, but this build can fail to read rows a newer one wrote.
    let recorded = colliculus_core::store::migration_versions(&connection)?;
    let newer = recorded.into_iter().find_map(|(module, version)| {
        let known = crate::service::store_migrations()
            .filter(|migration| migration.module == module)
            .map(|migration| migration.version)
            .max()
            .unwrap_or(0);
        (version > i64::from(known)).then(|| Ahead {
            module,
            stored: u64::try_from(version).unwrap_or(0),
            known: u64::from(known),
        })
    });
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

fn open_header(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    let file = {
        use rustix::fs::{open, Mode, OFlags};
        File::from(open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?)
    };
    #[cfg(not(unix))]
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("not a regular store file"));
    }
    Ok(file)
}

fn header(file: &mut File) -> io::Result<[u8; 64]> {
    let mut bytes = [0; 64];
    file.read_exact(&mut bytes)?;
    if !bytes.starts_with(b"SQLite format 3\0") {
        return Err(io::Error::other("not a SQLite header"));
    }
    Ok(bytes)
}

fn immutable_uri(path: &Path) -> String {
    use std::fmt::Write;

    // Escape the filename before adding SQLite's own URI parameters: literal
    // percent signs, fragment markers and question marks belong to the path.
    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").unwrap();
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    uri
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
    single(
        "store.missing",
        Severity::Info,
        "Voice and Media hasn't started on this computer yet, so there's nothing to check.",
        path,
    )
}

fn in_use(path: &Path) -> Result<Vec<Finding>, CheckError> {
    single(
        "store.in_use",
        Severity::Info,
        "Voice and Media's store is in use, so this check skipped it. Run `ck doctor` again in a moment.",
        path,
    )
}

fn unreadable(path: &Path) -> Result<Vec<Finding>, CheckError> {
    single(
        "store.unreadable",
        Severity::Error,
        "Voice and Media can't read its store, so it won't start. Rename media.sqlite in its data folder and restart Voice and Media: it starts with an empty store.",
        path,
    )
}

fn single(
    id: &str,
    severity: Severity,
    summary: &str,
    path: &Path,
) -> Result<Vec<Finding>, CheckError> {
    Ok(vec![finding(
        id,
        severity,
        summary,
        vec![path_evidence("store_path", path)?],
    )?])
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
