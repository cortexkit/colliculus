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
platform=$(uname -s)
artifact_dir=target/release
build=(build --locked --release)
if [[ "$platform" == Linux ]]; then
    rust_target=${RUST_TARGET:-$(rustc -vV | awk '/^host: / { print $2 }')}
    case "$rust_target" in
        x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu) ;;
        *) die "unsupported Linux Rust target: $rust_target" ;;
    esac
    # Pin the linker sysroot so AWS-LC and SQLite cannot pick up the runner's glibc.
    build=(zigbuild --locked --release --target "$rust_target.2.28")
    artifact_dir="target/$rust_target/release"
elif [[ "$platform" == Darwin && -n "${RUST_TARGET:-}" ]]; then
    # The program for Intel is built on Apple silicon, too, and probed through Rosetta.
    build+=(--target "$RUST_TARGET")
    artifact_dir="target/$RUST_TARGET/release"
fi
CARGO_TARGET_DIR=target cargo "${build[@]}" -p colliculus-module --bin ck-colliculus

after_revision=$(git rev-parse HEAD)
dirty=$(git status --porcelain --untracked-files=all)
[[ "$after_revision" == "$revision" && -z "$dirty" ]] || die "checkout changed during the build (expected clean $revision)"

binary=ck-colliculus
case "$platform" in
    MINGW*|MSYS*|CYGWIN*)
        binary+=.exe
        # dumpbin comes with the C++ build tools but isn't on Git Bash's PATH.
        dumpbin=$("/c/Program Files (x86)/Microsoft Visual Studio/Installer/vswhere.exe" \
            -latest -products '*' -find 'VC\Tools\MSVC\*\bin\Host*\*\dumpbin.exe' | head -n 1 | tr -d '\r')
        [[ -n "$dumpbin" ]] || die 'dumpbin.exe was not found'
        PATH="$(dirname "$(cygpath -u "$dumpbin")"):$PATH" \
            python scripts/release/check_windows_imports.py "$artifact_dir/$binary"
        ;;
    Linux) bash scripts/check-release-binaries.sh "$artifact_dir/$binary" ;;
esac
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
