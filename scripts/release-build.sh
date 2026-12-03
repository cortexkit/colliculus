#!/usr/bin/env bash
# Build a release binary and verify that it names the clean source commit.
set -euo pipefail

cd "$(dirname "$0")/.."

die() { printf 'release-build.sh: %s\n' "$*" >&2; exit 1; }

revision=$(git rev-parse HEAD)
[[ "$revision" == "${RELEASE_REVISION:-$revision}" ]] || die "expected $RELEASE_REVISION, checked out $revision"
[[ "$revision" =~ ^[0-9a-f]{40}$ ]] || die 'expected a full Git commit SHA'
dirty=$(git status --porcelain --untracked-files=all)
[[ -z "$dirty" ]] || die "refusing to build a dirty tree as $revision: commit first, or use a plain cargo build"

# build.rs gets the revision from Git itself when the checkout is clean.
printf 'building ck-colliculus at %s\n' "$revision"
CARGO_TARGET_DIR=target cargo build --locked --release -p colliculus-module --bin ck-colliculus

after_revision=$(git rev-parse HEAD)
dirty=$(git status --porcelain --untracked-files=all)
[[ "$after_revision" == "$revision" && -z "$dirty" ]] || die "checkout changed during the build (expected clean $revision)"

binary=ck-colliculus
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) binary+=.exe ;;
esac
artifact_dir=target/release
version=$("$artifact_dir/$binary" --version) || die 'the --version probe failed'
[[ "$version" != *$'\n'* ]] || die 'expected a single line from --version'
read -r name package_version build_git_sha marker control extra <<< "$version"
[[ "$name" == ck-colliculus && -n "$package_version" && "$package_version" == "${RELEASE_VERSION:-$package_version}" &&
    "$build_git_sha" == "$revision" && -n "$marker" && -n "$control" && -z "$extra" ]] ||
    die "expected --version to report ck-colliculus at clean $revision; got ${version:-<no output>}"
printf '%s\n\nsha256:\n' "$version"

# macOS ships shasum; Linux and Git Bash can use sha256sum.
cd "$artifact_dir"
if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$binary"
else
    sha256sum "$binary"
fi
