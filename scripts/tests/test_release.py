"""Exercise the Linux release build, its glibc gate and packaging without compiling Rust."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[2]
REVISION = "0123456789abcdef0123456789abcdef01234567"
VERSION = "1.2.3"
CORE = "0.25.37"
PAGE = ROOT / "docs/module/colliculus.md"
CAUSES = ROOT / "crates/colliculus-module/causes-colliculus.json"
TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")


def executable(path, script):
    path.write_text("#!/bin/sh\n" + script, encoding="utf-8")
    path.chmod(0o755)


class LinuxReleaseBuildTest(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "target/scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        fixture = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        for name in ("release-build.sh", "check-release-binaries.sh"):
            shutil.copyfile(ROOT / "scripts" / name, scripts / name)

        tools = self.root / "bin"
        tools.mkdir()
        executable(tools / "git", f"""case "$1" in
  rev-parse) echo {REVISION} ;;
  status) ;;
  *) exit 90 ;;
esac
""")
        executable(tools / "uname", "echo Linux\n")
        executable(tools / "cargo", """[ "$CARGO_TARGET_DIR" = target ] &&
  [ "$*" = "zigbuild --locked --release --target $RUST_TARGET.2.28 -p colliculus-module --bin ck-colliculus" ]
""")
        executable(tools / "readelf", """[ "$1 $2 $3" = '--wide --version-info --' ] &&
  [ "$4" = "target/$RUST_TARGET/release/ck-colliculus" ] && [ -x "$4" ] || exit 91
printf '%s\\n' '  000000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_2.40'
printf '  0x0010: Name: GLIBC_%s  Flags: WEAK  Version: 2\\n' "$MOCK_GLIBC"
printf '%s\\n' '  0x0020: Name: GLIBC_2.9  Flags: none  Version: 3'
exit "$MOCK_READELF_STATUS"
""")
        self.env = dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}",
                        RELEASE_REVISION=REVISION, RELEASE_VERSION=VERSION)

    def build(self, target=TARGETS[0], glibc="2.28", readelf_status="0"):
        binary = self.root / "target" / target / "release/ck-colliculus"
        binary.parent.mkdir(parents=True)
        executable(binary, f"echo 'ck-colliculus {VERSION} {REVISION} marker control'\n")
        env = dict(self.env, RUST_TARGET=target, MOCK_GLIBC=glibc, MOCK_READELF_STATUS=readelf_status)
        return subprocess.run(
            ["bash", "scripts/release-build.sh"], cwd=self.root, env=env,
            capture_output=True, text=True, check=False,
        )

    def test_builds_both_linux_targets_and_accepts_glibc_2_28(self):
        for target in TARGETS:
            with self.subTest(target=target):
                result = self.build(target)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"target/{target}/release/ck-colliculus: requires GLIBC_2.28", result.stdout)
                self.assertIn(f"ck-colliculus {VERSION} {REVISION}", result.stdout)
                self.assertIn("sha256:", result.stdout)

    def test_rejects_weak_glibc_2_29_requirement(self):
        result = self.build(glibc="2.29")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires GLIBC_2.29, exceeds GLIBC_2.28", result.stderr)
        self.assertNotIn("sha256:", result.stdout)

    def test_rejects_failed_readelf_even_with_version_output(self):
        result = self.build(readelf_status="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("readelf version inspection failed", result.stderr)
        self.assertNotIn("sha256:", result.stdout)


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        fixture = tempfile.TemporaryDirectory()
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        self.fake_program()
        self.notices = self.root / "notices.md"
        self.notices.write_text("license texts\n", encoding="utf-8")
        self.archive = self.root / "assets/ck-colliculus-linux-x64.zip"

    def fake_program(self, prefix="", causes=f'cat "{CAUSES}"'):
        executable(self.root / "ck-colliculus", f"""{prefix}
case "$1" in
    --version) echo 'ck-colliculus {VERSION} {REVISION} marker control';;
    --causes) {causes};;
    *) exit 2;;
esac
""")

    def assets(self, *arguments, **env):
        return subprocess.run(
            [sys.executable, str(ROOT / "scripts/release/assets.py"), *map(str, arguments)],
            env=dict(os.environ, **{"COLLICULUS_REQUIRES_CORE": CORE, **env}),
            capture_output=True, text=True, check=False,
        )

    def pack(self):
        return self.assets("pack", self.root, self.archive.parent, "linux-x64", "--notices", self.notices)

    def verify(self):
        return self.assets("verify-target", self.archive.parent, "linux-x64", VERSION, REVISION)

    def test_archive_holds_the_program_and_its_license_texts(self):
        self.assertEqual(self.pack().returncode, 0)
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        with ZipFile(self.archive) as archive:
            self.assertEqual(archive.namelist(), ["ck-colliculus", "THIRD-PARTY-NOTICES.md"])
            self.assertEqual(archive.read("THIRD-PARTY-NOTICES.md"), b"license texts\n")

    def test_archive_without_license_texts_is_refused(self):
        self.archive.parent.mkdir()
        with ZipFile(self.archive, "x") as archive:
            archive.write(self.root / "ck-colliculus", arcname="ck-colliculus")
        self.assertIn("THIRD-PARTY-NOTICES.md", self.verify().stderr)
        self.archive.unlink()
        self.notices.write_text("", encoding="utf-8")
        self.assertEqual(self.pack().returncode, 0)
        self.assertNotEqual(self.verify().returncode, 0)

    def test_packaged_causes_must_match_byte_for_byte(self):
        self.fake_program(causes=f'cat "{CAUSES}" && echo')
        self.assertEqual(self.pack().returncode, 0)
        self.assertIn("--causes differs from", self.verify().stderr)
        self.assertFalse(self.archive.with_suffix(".zip.sha256").exists())

    def mac_app(self, *left_out, target="darwin-arm64"):
        """A ZIP laid out like the one from the shared step that makes the macOS app."""
        self.archive.parent.mkdir(exist_ok=True)
        path = self.archive.parent / f"ck-colliculus-{target}.zip"
        contents = "Voice and Media.app/Contents"
        with ZipFile(path, "w") as archive:
            for name, source in {
                "MacOS/ck-colliculus": self.root / "ck-colliculus",
                "Resources/THIRD-PARTY-NOTICES.md": self.notices,
                "Info.plist": self.notices,
            }.items():
                if name not in left_out:
                    archive.write(source, arcname=f"{contents}/{name}")
        return path

    def test_mac_program_is_started_inside_its_app(self):
        # A stand-in for macOS, which ends a program that was copied out of its app.
        self.fake_program('[ -f "$(dirname "$0")/../Info.plist" ] || exit 9')
        path = self.mac_app()
        result = self.assets("verify-target", path.parent, "darwin-arm64", VERSION, REVISION)
        self.assertEqual(result.returncode, 0, result.stderr)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        self.assertEqual(path.with_suffix(".zip.sha256").read_text(), f"{digest}  {path.name}\n")

    def test_mac_zip_without_app_or_license_texts_is_refused(self):
        def verify():
            return self.assets("verify-target", self.archive.parent, "darwin-arm64", VERSION, REVISION)

        path = self.mac_app("Resources/THIRD-PARTY-NOTICES.md")
        self.assertIn("THIRD-PARTY-NOTICES.md", verify().stderr)
        with ZipFile(path, "w") as archive:
            archive.write(self.root / "ck-colliculus", arcname="ck-colliculus")
            archive.write(self.notices, arcname="THIRD-PARTY-NOTICES.md")
        self.assertIn("Voice and Media.app", verify().stderr)

    def test_mac_zip_does_not_carry_the_causes_file(self):
        path = self.mac_app()
        with ZipFile(path, "a") as archive:
            archive.write(CAUSES, arcname=f"Voice and Media.app/Contents/Resources/{CAUSES.name}")
        result = self.assets("verify-target", path.parent, "darwin-arm64", VERSION, REVISION)
        self.assertIn("belong beside the ZIP", result.stderr)

    def release(self):
        """A finished release folder, as a run started by hand leaves it."""
        for target in ("darwin-arm64", "darwin-x64"):
            self.write_checksum(self.mac_app(target=target))
        for target in ("linux-x64", "linux-arm64", "windows-x64", "windows-arm64"):
            name = "ck-colliculus.exe" if target.startswith("windows-") else "ck-colliculus"
            executable(self.root / name, "true\n")
            packed = self.assets("pack", self.root, self.archive.parent, target, "--notices", self.notices)
            self.assertEqual(packed.returncode, 0, packed.stderr)
            self.write_checksum(self.archive.parent / f"ck-colliculus-{target}.zip")
        output = self.root / "release"
        result = self.assets("assemble", self.archive.parent, output, REVISION, "--page", PAGE)
        self.assertEqual(result.returncode, 0, result.stderr)
        return output

    def write_checksum(self, path):
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        path.with_name(f"{path.name}.sha256").write_text(f"{digest}  {path.name}\n")

    def test_release_manifest_names_the_database_and_the_oldest_core(self):
        manifest = json.loads((self.release() / "release-manifest.json").read_text())
        self.assertEqual(list(manifest["stores"]), ["media.sqlite"])
        self.assertGreaterEqual(manifest["stores"]["media.sqlite"], 17)
        self.assertEqual(manifest["requires_core"], CORE)
        self.assertEqual(manifest["restore"], {"how": "nothing"})

    def test_a_tag_accepts_only_the_finished_folder_of_its_commit(self):
        release = self.release()

        def check(revision=REVISION, page=PAGE):
            return self.assets("check-release", release, revision, "--page", page)

        self.assertEqual(check().returncode, 0, check().stderr)
        self.assertIn("isn't the manifest", check(revision="f" * 40).stderr)
        self.assertIn("differs from", check(page=ROOT / "README.md").stderr)

        archive = release / "ck-colliculus-linux-x64.zip"
        tested = archive.read_bytes()
        with ZipFile(archive, "a") as changed:
            changed.comment = b"another build"
        self.assertIn("checksum does not match", check().stderr)
        archive.write_bytes(tested)
        (release / "notes.txt").write_text("left over\n")
        self.assertIn("notes.txt", check().stderr)

    def test_causes_and_checksum_are_published_beside_the_archives(self):
        release = self.release()
        published = release / CAUSES.name
        sidecar = published.with_suffix(".json.sha256")

        def check():
            return self.assets("check-release", release, REVISION, "--page", PAGE)

        self.assertEqual(published.read_bytes(), CAUSES.read_bytes())
        digest = hashlib.sha256(CAUSES.read_bytes()).hexdigest()
        self.assertEqual(sidecar.read_bytes(), f"{digest}  {CAUSES.name}\n".encode("ascii"))
        sidecar.write_text("wrong\n")
        self.assertIn("checksum does not match causes-colliculus.json", check().stderr)
        published.write_bytes(b"{}\n")
        self.write_checksum(published)
        self.assertIn("differs from", check().stderr)

    def ask_for_tested_run(self, *run_pages):
        """Asks for the tested run while GitHub knows these runs with packages."""
        answers = self.root / "answers"
        shutil.rmtree(answers, ignore_errors=True)
        answers.mkdir()
        pages = [
            {"artifacts": [
                {"expired": run.get("expired", False),
                 "workflow_run": {"id": number, "head_sha": run.get("commit", REVISION)}}
                for number, run in runs.items()
            ]}
            for runs in run_pages
        ]
        (answers / "artifacts").write_text(json.dumps(pages[0]))
        (answers / "all-pages").write_text(json.dumps(pages))
        for runs in run_pages:
            for number, run in runs.items():
                (answers / str(number)).write_text(json.dumps({
                    "event": run.get("event", "workflow_dispatch"),
                    "conclusion": run.get("conclusion", "success"),
                    "path": ".github/workflows/release.yml@refs/heads/main",
                }))
        tools = self.root / "bin"
        tools.mkdir(exist_ok=True)
        executable(tools / "gh", f'''name="${{2##*/}}"
name="${{name%%\\?*}}"
if [ "$name" = artifacts ] && [ "$3 $4" = '--paginate --slurp' ]; then
    name=all-pages
fi
cat "{answers}/$name"
''')
        path = f"{tools}:{os.environ['PATH']}"
        return self.assets("tested-run", REVISION, PATH=path, GITHUB_REPOSITORY="cortexkit/colliculus")

    def test_a_tag_takes_the_one_run_that_was_tested(self):
        result = self.ask_for_tested_run({
            1: {"commit": "f" * 40}, 2: {"expired": True}, 3: {"event": "push"}, 4: {"conclusion": "failure"}, 5: {},
        })
        self.assertEqual((result.returncode, result.stdout), (0, "5\n"), result.stderr)
        self.assertIn("no finished run", self.ask_for_tested_run({1: {"commit": "f" * 40}}).stderr)
        self.assertIn("runs [5, 6]", self.ask_for_tested_run({5: {}, 6: {}}).stderr)

    def test_a_tag_rejects_fitting_runs_on_different_artifact_pages(self):
        result = self.ask_for_tested_run({5: {}}, {6: {}})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("runs [5, 6]", result.stderr)

    def test_a_tag_finds_the_only_fitting_run_on_a_later_artifact_page(self):
        result = self.ask_for_tested_run({5: {"commit": "f" * 40}}, {6: {}})
        self.assertEqual((result.returncode, result.stdout), (0, "6\n"), result.stderr)


if __name__ == "__main__":
    unittest.main()
