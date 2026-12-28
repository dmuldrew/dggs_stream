import hashlib
import tempfile
import unittest
from pathlib import Path

import check_release_wheels

TAGS = [
    "macosx_10_13_x86_64",
    "macosx_11_0_arm64",
    "manylinux_2_28_aarch64",
    "manylinux_2_28_x86_64",
    "win_amd64",
]


class CheckReleaseWheels(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        lines = []
        for tag in TAGS:
            wheel = self.wheel(tag)
            wheel.write_bytes(tag.encode())
            lines.append(f"{hashlib.sha256(tag.encode()).hexdigest()}  {wheel.name}\n")
        (self.root / "SHA256SUMS").write_text("".join(lines))

    def wheel(self, tag, version="1.2.3"):
        return self.root / f"dggs_stream-{version}-py3-none-{tag}.whl"

    def check(self):
        return check_release_wheels.check(self.root, "dggs-stream", "1.2.3")

    def test_complete_release_passes(self):
        self.assertEqual(self.check(), [])

    def test_missing_platform(self):
        self.wheel("win_amd64").unlink()
        self.assertEqual(self.check(), ["no wheel for Windows x86_64"])

    def test_changed_file(self):
        wheel = self.wheel("macosx_11_0_arm64")
        wheel.write_bytes(b"changed")
        self.assertEqual(self.check(), [f"{wheel.name}: does not match SHA256SUMS"])

    def test_file_without_checksum(self):
        (self.root / "SHA256SUMS").write_text("")
        self.assertEqual(len(self.check()), len(TAGS))

    def test_other_version_and_unknown_platform(self):
        self.wheel("win_amd64").rename(self.wheel("win_amd64", "1.2.4"))
        self.wheel("linux_x86_64").write_bytes(b"")
        errors = "\n".join(self.check())
        self.assertIn("dggs_stream-1.2.4-py3-none-win_amd64.whl: expected", errors)
        self.assertIn("linux_x86_64.whl: unknown or repeated platform", errors)
        self.assertIn("no wheel for Windows x86_64", errors)

    def test_sedona_package_has_no_windows_wheel(self):
        def errors():
            return check_release_wheels.check(self.root, "dggs-stream-sedona", "1.2.3")

        for path in self.root.iterdir():
            path.unlink()
        lines = []
        for tag in TAGS[:-1]:
            wheel = self.root / f"dggs_stream_sedona-1.2.3-cp310-abi3-{tag}.whl"
            wheel.write_bytes(b"")
            lines.append(f"{hashlib.sha256(b'').hexdigest()}  {wheel.name}\n")
        (self.root / "SHA256SUMS").write_text("".join(lines))
        self.assertEqual(errors(), [])
        wheel.unlink()
        self.assertEqual(errors(), ["no wheel for Linux x86_64"])


if __name__ == "__main__":
    unittest.main()
