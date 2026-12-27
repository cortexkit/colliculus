#!/usr/bin/env bash
# Build a placement candidate without changing the installed module.
set -euo pipefail

refuse() { printf 'REFUSED: %s\n' "$*" >&2; exit 1; }
usage() {
  printf '%s\n' \
    'Usage: scripts/stage-colliculus.sh [--dry-run] [--staging-dir DIR] [--program FILE]' \
    '--program takes a macOS arm64 program already built from HEAD, for example by the release workflow, and compiles nothing.' \
    'Signs ad hoc with hardened runtime; never installs the candidate or pushes Git commits.' \
    '--dry-run skips deployment signing and uses a separate dry-run subdirectory.'
}

dry_run=0
program_file=
staging_dir=${COLLICULUS_STAGING_DIR:-}
while (($#)); do
  case "$1" in
    --dry-run) dry_run=1; shift ;;
    --staging-dir)
      (($# >= 2)) && [[ -n "$2" ]] || refuse '--staging-dir needs a directory'
      staging_dir=$2; shift 2 ;;
    --program)
      (($# >= 2)) && [[ -f "$2" ]] || refuse '--program needs a file'
      program_file=$(cd "$(dirname "$2")" && pwd -P)/$(basename "$2"); shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) refuse "unknown argument: $1" ;;
  esac
done

root=$(git -C "$(dirname "$0")/.." rev-parse --show-toplevel)
cd "$root"
[[ $(uname -s) == Darwin ]] || refuse 'macOS is required for Mach-O staging'
[[ -z $(git status --porcelain --untracked-files=normal) ]] || refuse 'commit or remove source changes before staging'
revision=$(git rev-parse HEAD)
[[ $revision =~ ^[0-9a-f]{40}$ ]] || refuse 'HEAD must name a full Git revision'

staging_dir=${staging_dir:-$root/target/staging/colliculus}
mkdir -p "$staging_dir"
staging_dir=$(cd "$staging_dir" && pwd -P)
case "$staging_dir/" in
  "$root/target/"*) ;;
  "$root/"*) refuse 'staging inside the checkout must be under target/' ;;
esac
if (( dry_run )); then
  staging_dir=$staging_dir/dry-run
  mkdir -p "$staging_dir"
fi

# Use an empty directory so that a build never reuses a cached executable.
mkdir -p "$root/target"
build_dir=$(mktemp -d "$root/target/stage-colliculus.XXXXXX")
cleanup() { rm -rf "$build_dir"; }
trap cleanup EXIT
candidate=$build_dir/release/ck-colliculus
if [[ -n $program_file ]]; then
  mkdir "$build_dir/release"
  cp "$program_file" "$candidate"
  chmod 755 "$candidate"
  # A release program's signature names its app, and macOS ends a copy outside it.
  codesign --force -s - "$candidate"
else
  printf 'Rebuilding %s in fresh target directory %s\n' "$revision" "$build_dir"
  CARGO_TARGET_DIR="$build_dir" CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=symbols \
    cargo build --release --locked --package colliculus-module --bin ck-colliculus
fi

[[ -z $(git status --porcelain --untracked-files=normal) && $(git rev-parse HEAD) == "$revision" ]] || refuse 'source changed during the build'
version=$("$candidate" --version)
read -r program package_version build_git_sha marker control extra <<< "$version"
[[ $program == ck-colliculus && -n $package_version && $build_git_sha == "$revision" && -n $marker && -n $control && -z $extra ]] || refuse 'version output must contain the clean HEAD, marker and control'

# Keep each candidate separate so a failed build cannot replace a previously verified stage.
artifact_dir=$staging_dir/$(date -u +%Y%m%dT%H%M%SZ)-$revision-$$
mkdir "$artifact_dir"
staged=$artifact_dir/ck-colliculus
cp "$candidate" "$staged"
chmod 755 "$staged"
if (( ! dry_run )); then
  # Ad-hoc identity changes every build. Before adding macOS privacy grants (such as
  # a local microphone) or keychain storage, switch to an Apple Development identity.
  # Sign the final filename because codesign embeds the signed executable's name.
  # Remove the linker's automatic signature before adding the deployment signature.
  if codesign -d "$staged" >/dev/null 2>&1; then
    codesign --remove-signature "$staged"
  fi
  codesign -s - -o runtime --identifier ck-colliculus "$staged"
  codesign --verify --strict "$staged"
  signature=$(codesign -dvv "$staged" 2>&1)
  printf '%s\n' "$signature" | grep -Fx 'Identifier=ck-colliculus' >/dev/null || refuse 'incorrect signing identifier'
  printf '%s\n' "$signature" | grep -Eq '^CodeDirectory .*flags=[^(]*\(([^,)]*,)*runtime([,)])' || refuse 'signature is missing hardened runtime'
fi

nm -a "$staged" > "$build_dir/symbols"
if awk '$2 == "-" && $3 != "OPT" { found = 1 } END { exit !found }' "$build_dir/symbols"; then
  refuse 'staged binary still contains a debug map'
fi
strings -a "$staged" > "$build_dir/strings"
grep -F -- "$marker" "$build_dir/strings" >/dev/null || refuse 'marker literal is absent from staged binary'
grep -F -- "$control" "$build_dir/strings" >/dev/null || refuse 'control literal is absent from staged binary'
# The placement marker must separate this build from the running one. The fixed
# MARKER literal is shared by every build, so the card names the stamped commit,
# which only this build carries.
grep -F -- "$build_git_sha" "$build_dir/strings" >/dev/null || refuse 'commit literal is absent from staged binary'
staged_version=$("$staged" --version)
[[ $staged_version == "$version" ]] || refuse 'staged version changed'
[[ -z $(git status --porcelain --untracked-files=normal) && $(git rev-parse HEAD) == "$revision" ]] || refuse 'source changed during staging'

(
  cd "$artifact_dir"
  shasum -a 256 ck-colliculus > ck-colliculus.sha256
  shasum -c ck-colliculus.sha256
)
read -r sha256 _ < "$staged.sha256"
printf 'stage=%s\nrevision=%s\n' "$staged" "$revision" > "$artifact_dir/colliculus.current"
# Publish the declaration only after all checks and the post-sign checksum succeed.
cp "$artifact_dir/colliculus.current" "$staging_dir/.colliculus.current.$$"
mv "$staging_dir/.colliculus.current.$$" "$staging_dir/colliculus.current"
printf 'staged_path=%s\nsha256=%s\nbuild_git_sha=%s\nmarker=%s\ncontrol=%s\n' \
  "$staged" "$sha256" "$build_git_sha" "$build_git_sha" "$control"
if (( dry_run )); then
  printf 'signing=skipped (dry-run; not a placement candidate)\n'
else
  printf 'signing=adhoc,hardened-runtime\n'
fi

# Once a program has raised the store, an older one refuses it. So going back needs a
# copy from before the swap, and the swap ends what is under way.
store=${XDG_DATA_HOME:-$HOME/.local/share}/cortexkit/colliculus/media.sqlite
staged_number=$(sed -n 's/.*"media\.sqlite": *\([0-9]*\).*/\1/p' scripts/release/stores.json)
if [[ -f $store ]]; then
  # The second table is there once a step has run that an older program can go on with.
  # Such a step doesn't count.
  running_number=$(sqlite3 -readonly -cmd '.timeout 2000' "$store" \
    'SELECT (SELECT count(*) FROM colliculus_migrations) - (SELECT count(*) FROM colliculus_harmless_steps)' 2>/dev/null) ||
    running_number=$(sqlite3 -readonly -cmd '.timeout 2000' "$store" \
      'SELECT count(*) FROM colliculus_migrations' 2>/dev/null) || running_number=unknown
  if [[ $running_number != "$staged_number" ]]; then
    open_work="SELECT (SELECT count(*) FROM jobs WHERE status IN ('queued','running')), (SELECT count(*) FROM media_tasks WHERE json_extract(record,'$.status') IN ('checking','unresolved','accepted','waiting_approval','running')), (SELECT count(*) FROM realtime_records WHERE json_extract(CAST(body AS TEXT),'$.terminal')=0), (SELECT count(*) FROM colliculus_migrations)"
    printf 'store_number=%s running, %s staged: before the swap, wait until sqlite3 -readonly "%s" "%s" says 0|0|0|%s, stop the module and copy media.sqlite.\n' \
      "$running_number" "$staged_number" "$store" "$open_work" "$running_number"
  fi
fi
printf 'Publish revision %s to origin before asking SUBC to place this candidate.\n' "$revision"
