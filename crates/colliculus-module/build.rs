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
        // The build server's Windows jobs run on a plain export of one commit,
        // with no Git metadata, and name that commit in this variable. An export
        // is clean by construction, so the named commit is the verified one.
        (None, None) => std::env::var("CK_REMOTE_SOURCE_COMMIT")
            .ok()
            .filter(|sha| is_commit(sha))
            .unwrap_or_else(|| "declined_dirty".to_owned()),
        // A dirty tree, or an archive with no commit to name, cannot claim a
        // verified clean revision.
        _ => "declined_dirty".to_owned(),
    };
    println!("cargo:rerun-if-env-changed=CK_REMOTE_SOURCE_COMMIT");
    println!("cargo:rustc-env=build_git_sha={sha}");
}

fn is_commit(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
}
