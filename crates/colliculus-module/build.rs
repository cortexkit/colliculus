use cortexkit_windows_program_info::{embed, module_name, Program};
use std::{path::PathBuf, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn watch_git_path(name: &str) {
    if let Some(path) = git(&["rev-parse", "--git-path", name]) {
        println!("cargo:rerun-if-changed={path}");
    }
}

fn main() {
    // On Windows, people see this name instead of the file's, for example when the
    // firewall asks.
    embed(&Program {
        file: "ck-colliculus",
        description: module_name("colliculus"),
        version: env!("CARGO_PKG_VERSION"),
    });
    for name in ["HEAD", "packed-refs", "index"] {
        watch_git_path(name);
    }
    if let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watch_git_path(&reference);
    }
    if let (Some(root), Some(files)) = (
        git(&["rev-parse", "--show-toplevel"]),
        git(&["ls-files", "--full-name", "-z", "--", ":/"]),
    ) {
        for file in files.split('\0').filter(|file| !file.is_empty()) {
            println!(
                "cargo:rerun-if-changed={}",
                PathBuf::from(&root).join(file).display()
            );
        }
    }
    let sha = match (
        git(&["status", "--porcelain", "--untracked-files=no"]),
        git(&["rev-parse", "HEAD"]),
    ) {
        (Some(status), Some(sha)) if status.is_empty() && is_commit(&sha) => sha,
        // A build-server job runs on a copy of the sender's checkout with no
        // Git metadata. The server names the commit and says, in
        // CK_REMOTE_SOURCE_CLEAN, whether the copy's tracked files equal that
        // commit exactly (1) or not (0); absent means it cannot tell. Only an
        // exact copy may claim the commit.
        (None, None) => match (
            std::env::var("CK_REMOTE_SOURCE_CLEAN").as_deref(),
            std::env::var("CK_REMOTE_SOURCE_COMMIT"),
        ) {
            (Ok("1"), Ok(sha)) if is_commit(&sha) => sha,
            _ => "declined_dirty".to_owned(),
        },
        // A dirty tree, or an archive with nothing to vouch for it, cannot
        // claim a verified clean revision.
        _ => "declined_dirty".to_owned(),
    };
    println!("cargo:rerun-if-env-changed=CK_REMOTE_SOURCE_CLEAN");
    println!("cargo:rerun-if-env-changed=CK_REMOTE_SOURCE_COMMIT");
    println!("cargo:rustc-env=build_git_sha={sha}");
}

fn is_commit(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
}
