//! Exercise Cargo's file watching, not just the build script's SHA calculation.

use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output},
};

fn run(command: &mut Command) -> Output {
    let output = command.output().expect("spawn child command");
    assert!(
        output.status.success(),
        "{command:?}\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn git(root: &Path, args: &[&str]) -> String {
    String::from_utf8(run(Command::new("git").current_dir(root).args(args)).stdout)
        .unwrap()
        .trim()
        .to_owned()
}

fn build_version(root: &Path) -> String {
    run(Command::new(env!("CARGO"))
        .current_dir(root)
        .args(["build", "--locked", "--offline"])
        .env("CARGO_TARGET_DIR", root.join("target")));
    let executable = root
        .join("target/debug")
        .join(format!("ck-colliculus{}", std::env::consts::EXE_SUFFIX));
    String::from_utf8(
        run(Command::new(executable)
            .arg("--version")
            .env("XDG_DATA_HOME", root.join("xdg-data"))
            .env("XDG_RUNTIME_DIR", root.join("xdg-runtime"))
            .env("XDG_CONFIG_HOME", root.join("xdg-config")))
        .stdout,
    )
    .unwrap()
}

#[test]
fn provenance_rebuilds_after_commit_unstaged_edit_and_revert() {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"));
    let scratch = source.join("../../target/scratch");
    fs::create_dir_all(&scratch).unwrap();
    let fixture = tempfile::tempdir_in(scratch).unwrap();
    let root = fixture.path();
    let module = root.join("crates/module");
    fs::create_dir_all(module.join("src/version")).unwrap();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/module\"]\nresolver = \"2\"\n",
    )
    .unwrap();
    fs::write(
        module.join("Cargo.toml"),
        concat!(
            "[package]\nname = \"provenance-fixture\"\nversion = \"",
            env!("CARGO_PKG_VERSION"),
            "\"\nedition = \"2021\"\n[[bin]]\nname = \"ck-colliculus\"\npath = \"src/main.rs\"\n"
        ),
    )
    .unwrap();
    fs::copy(source.join("build/provenance.rs"), module.join("build.rs")).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(module.join("build.rs"))
        .unwrap()
        .write_all(b"\nfn main() { stamp(); }\n")
        .unwrap();
    fs::copy(
        source.join("src/version/mod.rs"),
        module.join("src/version/mod.rs"),
    )
    .unwrap();
    fs::write(
        module.join("src/main.rs"),
        "mod version;\nfn main() { println!(\"{}\", version::version()); }\n",
    )
    .unwrap();
    fs::write(root.join(".gitignore"), "/target/\n").unwrap();
    fs::write(root.join("tracked.txt"), "first\n").unwrap();
    run(Command::new(env!("CARGO"))
        .current_dir(root)
        .args(["generate-lockfile", "--offline"]));
    git(root, &["init", "-q"]);
    git(root, &["config", "user.name", "Provenance Test"]);
    git(
        root,
        &["config", "user.email", "provenance@example.invalid"],
    );
    git(root, &["config", "core.autocrlf", "false"]);
    git(root, &["add", "."]);
    git(root, &["commit", "-qm", "initial fixture"]);
    let initial_sha = git(root, &["rev-parse", "HEAD"]);
    assert!(build_version(root).contains(&initial_sha));

    // The changed file is outside the package, so Cargo needs the explicit tracked-file watches.
    fs::write(root.join("tracked.txt"), "committed\n").unwrap();
    git(root, &["add", "tracked.txt"]);
    git(root, &["commit", "-qm", "change a tracked workspace file"]);
    let committed_sha = git(root, &["rev-parse", "HEAD"]);
    assert_ne!(initial_sha, committed_sha);
    let committed = build_version(root);
    assert!(committed.contains(&committed_sha), "{committed}");
    assert!(committed.contains(env!("CARGO_PKG_VERSION")));
    assert!(committed.contains(colliculus_module::version::MARKER));
    assert!(committed.contains(colliculus_module::version::CONTROL));

    fs::write(root.join("tracked.txt"), "unstaged\n").unwrap();
    let dirty = build_version(root);
    assert!(dirty.contains("declined_dirty"), "{dirty}");
    assert!(!dirty.contains(&committed_sha));

    // Restore bytes without touching HEAD or the index; only the file watch can invalidate Cargo.
    fs::write(root.join("tracked.txt"), "committed\n").unwrap();
    fs::write(
        root.join("untracked.txt"),
        "untracked files do not affect provenance\n",
    )
    .unwrap();
    let reverted = build_version(root);
    assert!(reverted.contains(&committed_sha), "{reverted}");
    assert!(!reverted.contains("declined_dirty"));
}
