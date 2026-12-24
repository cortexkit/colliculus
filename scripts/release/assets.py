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
TARGETS = ("darwin-arm64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
# The documentation site needs the page that matches the installed version.
PAGE = "module-colliculus.md"
# License texts of everything in the ZIP, written by the shared release step.
NOTICES = "THIRD-PARTY-NOTICES.md"
# On macOS the program and its notices are inside an app, so that macOS can show
# people this name. The shared release step makes, signs and checks the app.
MACOS_APP = "Voice and Media.app"
# The databases `ck upgrade` copies before an update, so that its undo can put
# back a program that couldn't read a newer one. The number is how many
# migrations the program has; a Rust test keeps the two together.
STORES = Path(__file__).with_name("stores.json")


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


def core_floor(dry_run):
    floor = os.environ.get("COLLICULUS_REQUIRES_CORE", "")
    if not floor and dry_run:
        return None
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("COLLICULUS_REQUIRES_CORE must be set to the confirmed MAJOR.MINOR.PATCH floor before publishing")
    return floor


def assemble(args):
    validate_revision(args.revision)
    floor = core_floor(args.dry_run)
    archives = [archive_path(args.directory, target) for target in TARGETS]
    files = {path.name for path in archives} | {f"{path.name}.sha256" for path in archives}
    actual = {path.name for path in args.directory.iterdir()}
    if actual != files:
        raise ValueError(f"wrong asset inventory: missing {sorted(files - actual)}; unexpected {sorted(actual - files)}")
    args.output.mkdir(parents=True)
    for target, path in zip(TARGETS, archives):
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            archive_member(archive, target)
            if archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")
        shutil.copyfile(path, args.output / path.name)
        shutil.copyfile(sidecar, args.output / sidecar.name)
    attach_page(args.page, args.output)

    manifest: dict[str, object] = {
        "binaries": {BINARY: {"reports": args.revision}},
        "stores": json.loads(STORES.read_text(encoding="utf-8")),
    }
    if floor is not None:
        manifest["requires_core"] = floor
    (args.output / "release-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    expected = files | {PAGE, f"{PAGE}.sha256", "release-manifest.json"}
    prepared = {path.name for path in args.output.iterdir()}
    if prepared != expected:
        raise ValueError(f"wrong release inventory: missing {sorted(expected - prepared)}; unexpected {sorted(prepared - expected)}")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(prepared)} files in {args.output}")


def attach_page(source, output):
    text = source.read_bytes()
    if not text.strip():
        raise ValueError(f"{source}: the module page is empty")
    text.decode("utf-8")
    page = output / PAGE
    page.write_bytes(text)
    (output / f"{PAGE}.sha256").write_bytes(checksum(page))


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
    assembly.add_argument("--dry-run", action="store_true")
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
            print(f"requires_core: {core_floor(dry_run=False)}")
    except (BadZipFile, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
