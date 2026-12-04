"""Exercise the Linux release build and glibc gate without compiling Rust."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
REVISION = "0123456789abcdef0123456789abcdef01234567"
VERSION = "1.2.3"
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


if __name__ == "__main__":
    unittest.main()
