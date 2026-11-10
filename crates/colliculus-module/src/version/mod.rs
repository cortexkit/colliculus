//! Build identity printed verbatim by the command-line version entry point.

pub const MARKER: &str = "colliculus-media-jobs-20261111";
pub const CONTROL: &str = "colliculus-provenance-control";
pub const BUILD_GIT_SHA: &str = env!("build_git_sha");

pub fn version() -> String {
    format!(
        "ck-colliculus {} {} {} {}",
        env!("CARGO_PKG_VERSION"),
        BUILD_GIT_SHA,
        MARKER,
        CONTROL
    )
}
