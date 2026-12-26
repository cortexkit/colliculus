#[path = "../src/main.rs"]
mod program;

use colliculus_core::store::Store;
use cortexkit_doctor::{runner, FindingId, Mode};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use std::{
    io,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

fn main() -> ExitCode {
    let argument = std::env::args_os().nth(1);
    match argument.as_deref().and_then(std::ffi::OsStr::to_str) {
        // The conformance harness re-execs the module entry point in a test-only
        // target, so enabling every Cargo feature never enables test presence in a release.
        Some("doctor") => return program::main(),
        Some("--check") => return cortexkit_log_manifest::run_cli(),
        _ => (),
    }

    production_binary_resolves_runner_homes();
    println!("production_binary_resolves_runner_homes ... ok");
    production_check_skips_active_writer_without_a_journal();
    println!("production_check_skips_active_writer_without_a_journal ... ok");
    doctor_conformance_rules();
    println!("doctor_conformance_rules ... ok");
    doctor_manifest_matches_log_calls();
    println!("doctor_manifest_matches_log_calls ... ok");
    println!("test result: ok. 4 passed; 0 failed");
    ExitCode::SUCCESS
}

struct Colliculus {
    program: PathBuf,
    permissions: FindingId,
}

impl Adapter for Colliculus {
    fn program(&self) -> &Path {
        &self.program
    }

    fn seed(&mut self, data: &Path, _: &Path) -> io::Result<()> {
        let folder = seed_store(data)?;
        #[cfg(unix)]
        {
            use std::{fs, os::unix::fs::PermissionsExt};
            fs::set_permissions(
                folder.join("media.sqlite"),
                fs::Permissions::from_mode(0o644),
            )?;
        }
        #[cfg(not(unix))]
        let _ = folder;
        Ok(())
    }

    fn fixable_id(&self) -> Option<&FindingId> {
        cfg!(unix).then_some(&self.permissions)
    }

    fn non_prompting(&self) -> bool {
        true
    }
}

fn seed_store(data: &Path) -> io::Result<PathBuf> {
    let folder = data.join("cortexkit").join("colliculus");
    std::fs::create_dir_all(&folder)?;
    let path = folder.join("media.sqlite");
    let mut store = Store::open(&path).map_err(io::Error::other)?;
    colliculus_module::service::migrate(&mut store).map_err(io::Error::other)?;
    #[cfg(unix)]
    {
        use std::{fs, os::unix::fs::PermissionsExt};
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o700))?;
    }
    Ok(folder)
}

fn production_binary_resolves_runner_homes() {
    let scratch = tempfile::tempdir().unwrap();
    let data = scratch.path().join("data # %");
    let folder = seed_store(&data).unwrap();
    let program = env!("CARGO_BIN_EXE_ck-colliculus");
    let options = scratch_options(scratch.path(), &data);
    // The production runner sets XDG_DATA_HOME, XDG_CONFIG_HOME and
    // XDG_STATE_HOME, but not HOME. Ignoring XDG_DATA_HOME would report a
    // missing store instead of a healthy one.
    assert!(runner::check(program, Mode::Full, &options)
        .unwrap()
        .findings()
        .is_empty());
    std::fs::remove_file(folder.join("media.sqlite")).unwrap();
    let output = runner::check(program, Mode::Quick, &options).unwrap();
    assert_eq!(output.findings().len(), 1);
    assert_eq!(output.findings()[0].id().as_str(), "store.missing");
}

fn production_check_skips_active_writer_without_a_journal() {
    let scratch = tempfile::tempdir().unwrap();
    let data = scratch.path().join("data");
    let folder = seed_store(&data).unwrap();
    let database = folder.join("media.sqlite");
    let journal = folder.join("media.sqlite-journal");
    let before = std::fs::read(&database).unwrap();
    let store = Store::open(&database).unwrap();
    // A reserved writer lock exists before SQLite creates the journal. Keep it
    // in this process because a doctor process cannot check its own locks.
    store.connection().execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(!journal.exists());

    let options = scratch_options(scratch.path(), &data);
    let output = runner::check(env!("CARGO_BIN_EXE_ck-colliculus"), Mode::Full, &options).unwrap();
    assert_eq!(output.findings().len(), 1);
    assert_eq!(output.findings()[0].id().as_str(), "store.in_use");
    assert_eq!(output.findings()[0].commands().len(), 3);

    store.connection().execute_batch("ROLLBACK").unwrap();
    assert_eq!(std::fs::read(database).unwrap(), before);
    assert!(!journal.exists());
}

fn scratch_options(scratch: &Path, data: &Path) -> runner::Options {
    let config = scratch.join("config");
    let state = scratch.join("state");
    std::fs::create_dir(&config).unwrap();
    std::fs::create_dir(&state).unwrap();
    runner::Options::new()
        .with_data_home(data.canonicalize().unwrap())
        .with_config_home(config.canonicalize().unwrap())
        .with_state_home(state.canonicalize().unwrap())
}

fn doctor_manifest_matches_log_calls() {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--check",
            "--crate",
            env!("CARGO_MANIFEST_DIR"),
            // Their log lines land in the same file, so a report needs them too.
            "--crate",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../colliculus-core"),
            "--crate",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../colliculus-engines"),
            "--out",
            concat!(env!("CARGO_MANIFEST_DIR"), "/doctor-manifest.json"),
            "--module-id",
            "colliculus",
            "--repository",
            "https://github.com/cortexkit/colliculus",
            "--log-glob",
            "logs/colliculus.*.log",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "regenerate from the workspace root with `cortexkit-log-manifest \
         --crate crates/colliculus-module --crate crates/colliculus-core \
         --crate crates/colliculus-engines --out crates/colliculus-module/doctor-manifest.json`:\n{}",
        String::from_utf8_lossy(&output.stderr),
    );
}

fn doctor_conformance_rules() {
    let results = cortexkit_doctor_conformance::run(&mut Colliculus {
        program: std::env::current_exe().unwrap(),
        permissions: FindingId::new("permissions.not_owner_only").unwrap(),
    });
    for result in &results {
        println!("{}: {:?}", result.name, result.outcome);
    }
    assert_eq!(results.len(), 12);
    for result in results {
        let not_declared = matches!(result.name, "fix.full_recheck" | "fix.module_running")
            || (!cfg!(unix)
                && matches!(
                    result.name,
                    "fix.stale_digest" | "fix.no_presence_prompt" | "fix.no_change_on_refusal"
                ));
        if not_declared {
            assert!(
                matches!(result.outcome, Outcome::Skipped { .. }),
                "{result:?}"
            );
        } else {
            assert_eq!(result.outcome, Outcome::Passed, "{}", result.name);
        }
    }
}
