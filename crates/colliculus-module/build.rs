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
        (Some(status), Some(sha))
            if status.is_empty()
                && sha.len() == 40
                && sha.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            sha
        }
        // An archive without Git metadata cannot claim a verified clean revision.
        _ => "declined_dirty".to_owned(),
    };
    println!("cargo:rustc-env=build_git_sha={sha}");
}
