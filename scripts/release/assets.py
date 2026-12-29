"""Package and verify Colliculus's installer assets on the release runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile


BINARY = "ck-colliculus"
TARGETS = ("darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
# The documentation site needs the page that matches the installed version.
PAGE = "module-colliculus.md"
CAUSES = "causes-colliculus.json"
CAUSES_SOURCE = Path(__file__).resolve().parents[2] / "crates" / "colliculus-module" / CAUSES
# License texts of everything in the ZIP, written by the shared release step.
NOTICES = "THIRD-PARTY-NOTICES.md"
# On macOS the program and its notices are inside an app, so that macOS can show
# people this name. The shared release step makes, signs and checks the app.
MACOS_APP = "Voice and Media.app"
# The databases `ck upgrade` copies before an update, so that its undo can put
# back a program that couldn't read a newer one. The number is how many
# migrations the program has; a Rust test keeps the two together.
STORES = Path(__file__).with_name("stores.json")
MANIFEST = "release-manifest.json"
PUBLISHED_BESIDE = {PAGE, f"{PAGE}.sha256", CAUSES, f"{CAUSES}.sha256", MANIFEST}
WORKFLOW = ".github/workflows/release.yml"


def archive_path(directory, target):
    return directory / f"{BINARY}-{target}.zip"


def member_name(target):
    return f"{BINARY}.exe" if target.startswith("windows-") else BINARY


def program_path(target):
    name = member_name(target)
    return f"{MACOS_APP}/Contents/MacOS/{name}" if target.startswith("darwin-") else name


def notices_path(target):
    return f"{MACOS_APP}/Contents/Resources/{NOTICES}" if target.startswith("darwin-") else NOTICES


def pack(args):
    name = member_name(args.target)
    args.directory.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive_path(args.directory, args.target), "x", ZIP_DEFLATED) as archive:
        archive.write(args.source / name, arcname=name)
        archive.write(args.notices, arcname=NOTICES)


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {path.name}\n".encode("ascii")


def archive_member(archive, target):
    expected, notices = program_path(target), notices_path(target)
    names = archive.namelist()
    if any(Path(name).name in {CAUSES, f"{CAUSES}.sha256"} for name in names):
        raise ValueError(f"{archive.filename}: {CAUSES} and its checksum belong beside the ZIP")
    if target.startswith("darwin-"):
        fits = all(name.startswith(f"{MACOS_APP}/") for name in names) and {expected, notices} <= set(names)
    else:
        fits = names == [expected, notices]
    if not fits or not all(archive.getinfo(name).file_size for name in (expected, notices)):
        raise ValueError(f"{archive.filename}: expected only a nonempty {expected} and {notices}")
    member = archive.getinfo(expected)
    if not target.startswith("windows-"):
        mode = member.external_attr >> 16
        if not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
            raise ValueError(f"{archive.filename}: {expected} must be a regular executable")
    return member


def check_program(path, scratch, args):
    with ZipFile(path) as archive:
        member = archive_member(archive, args.target)
        if args.target.startswith("darwin-"):
            # macOS ends a program that was copied out of its app.
            archive.extractall(scratch)
            executable = scratch / member.filename
        else:
            executable = scratch / f"ckdev-{member.filename.removeprefix('ck-')}"
            with archive.open(member) as source, executable.open("xb") as destination:
                shutil.copyfileobj(source, destination)
        executable.chmod(0o755)
        version = subprocess.check_output([str(executable), "--version"], text=True, timeout=15).strip()
        fields = version.split()
        if len(version.splitlines()) != 1 or len(fields) != 5 or fields[:3] != [BINARY, args.version, args.revision]:
            raise ValueError(
                f"{path}: --version reports {version!r}; "
                f"expected {BINARY} {args.version} {args.revision} followed by its marker and control"
            )
        causes = subprocess.check_output([str(executable), "--causes"], timeout=15)
        if causes != CAUSES_SOURCE.read_bytes():
            raise ValueError(f"{path}: --causes differs from {CAUSES_SOURCE}")
        print(f"{path.name}: {BINARY} {args.version} ({args.revision})")


def verify_target(args):
    validate_revision(args.revision)
    path = archive_path(args.directory, args.target)
    # Run the extracted release bytes, including the effect of hardened runtime
    # on macOS, not just the pre-signing build in target/release.
    scratch = Path(tempfile.mkdtemp())
    try:
        check_program(path, scratch, args)
    finally:
        # Windows can still hold a program for a moment after it ended, for example
        # while it's scanned, and refuses to delete it. A leftover copy does no harm.
        shutil.rmtree(scratch, ignore_errors=True)
    path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def core_floor():
    floor = os.environ.get("COLLICULUS_REQUIRES_CORE", "")
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("COLLICULUS_REQUIRES_CORE must be the oldest core that this release works with, as MAJOR.MINOR.PATCH")
    return floor


def release_manifest(revision):
    """What CortexKit's installer, `ck`, reads before it installs this release."""
    manifest = {
        "binaries": {BINARY: {"reports": revision}},
        "stores": json.loads(STORES.read_text(encoding="utf-8")),
        # After a restore the module starts with an empty store, by design: what
        # it holds is only short-lived media, and nothing of it is in a backup.
        "restore": {"how": "nothing"},
        "requires_core": core_floor(),
    }
    return json.dumps(manifest, indent=2) + "\n"


def archive_files():
    names = {archive_path(Path(), target).name for target in TARGETS}
    return names | {f"{name}.sha256" for name in names}


def check_inventory(directory, expected):
    actual = {path.name for path in directory.iterdir()}
    if actual != expected:
        raise ValueError(
            f"wrong inventory in {directory}: missing {sorted(expected - actual)}; unexpected {sorted(actual - expected)}"
        )


def check_archives(directory):
    """The ZIP and checksum file of each system, after checking both."""
    checked = []
    for target in TARGETS:
        path = archive_path(directory, target)
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            archive_member(archive, target)
            if archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")
        checked += [path, sidecar]
    return checked


def assemble(args):
    validate_revision(args.revision)
    check_inventory(args.directory, archive_files())
    checked = check_archives(args.directory)
    args.output.mkdir(parents=True)
    for path in checked:
        shutil.copyfile(path, args.output / path.name)
    attach_page(args.page, args.output)
    attach_file(args.output / CAUSES, CAUSES_SOURCE.read_bytes())
    (args.output / MANIFEST).write_text(release_manifest(args.revision), encoding="utf-8")
    check_inventory(args.output, archive_files() | PUBLISHED_BESIDE)
    print(f"Verified {len(TARGETS)} ZIPs and checksum files; prepared the release in {args.output}")


def check_release(args):
    """Check that a finished folder holds this commit's release and nothing else."""
    validate_revision(args.revision)
    check_inventory(args.directory, archive_files() | PUBLISHED_BESIDE)
    checked = check_archives(args.directory)
    for name, source in ((PAGE, args.page), (CAUSES, CAUSES_SOURCE)):
        path = args.directory / name
        if path.read_bytes() != source.read_bytes():
            raise ValueError(f"{path}: differs from {source} at {args.revision}")
        if path.with_name(f"{name}.sha256").read_bytes() != checksum(path):
            raise ValueError(f"{path}.sha256: checksum does not match {name}")
    manifest = args.directory / MANIFEST
    if manifest.read_text(encoding="utf-8") != release_manifest(args.revision):
        raise ValueError(f"{manifest}: isn't the manifest of {args.revision}")
    for path in [manifest, *checked[::2]]:
        print(checksum(path).decode("ascii"), end="")


def github(path, *flags):
    return json.loads(subprocess.run(["gh", "api", path, *flags], check=True, stdout=subprocess.PIPE).stdout)


def tested_run(args):
    """Print the id of the one run that made this commit's packages.

    People install and test the packages of a run that was started by hand, and a
    tag publishes exactly those. With two such runs nobody could tell which files
    were tested, so that stops the release.
    """
    validate_revision(args.revision)
    repository = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    pages = github(f"{repository}/artifacts?name=release-assets&per_page=100", "--paginate", "--slurp")
    ids = {
        artifact["workflow_run"]["id"]
        for page in pages
        for artifact in page["artifacts"]
        if not artifact["expired"] and artifact["workflow_run"]["head_sha"] == args.revision
    }
    runs = []
    for run_id in sorted(ids):
        run = github(f"{repository}/runs/{run_id}")
        if (run["event"], run["conclusion"], run["path"].partition("@")[0]) == ("workflow_dispatch", "success", WORKFLOW):
            runs.append(run_id)
    if not runs:
        raise ValueError(
            f"no finished run made packages from {args.revision}; start this workflow by hand and test its files first"
        )
    if len(runs) > 1:
        raise ValueError(f"runs {runs} all made packages from {args.revision}; delete those whose files weren't tested")
    print(runs[0])


def attach_page(source, output):
    text = source.read_bytes()
    if not text.strip():
        raise ValueError(f"{source}: the module page is empty")
    text.decode("utf-8")
    attach_file(output / PAGE, text)


def attach_file(path, data):
    path.write_bytes(data)
    path.with_name(f"{path.name}.sha256").write_bytes(checksum(path))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=[target for target in TARGETS if not target.startswith("darwin-")])
    packaging.add_argument("--notices", type=Path, required=True, help="license texts to add as " + NOTICES)
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=TARGETS)
    verification.add_argument("version")
    verification.add_argument("revision")
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("revision")
    assembly.add_argument("--page", type=Path, required=True, help="Markdown module page to attach as " + PAGE)
    finished = commands.add_parser("check-release")
    finished.add_argument("directory", type=Path)
    finished.add_argument("revision")
    finished.add_argument("--page", type=Path, required=True, help="the module page at this commit")
    commands.add_parser("tested-run").add_argument("revision")
    commands.add_parser("check-floor")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "assemble":
            assemble(args)
        elif args.command == "check-floor":
            print(f"requires_core: {core_floor()}")
        elif args.command == "check-release":
            check_release(args)
        elif args.command == "tested-run":
            tested_run(args)
    except (BadZipFile, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
