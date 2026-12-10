#!/usr/bin/env python3
"""Tests for scripts/fetch_cec2017_data.py (OPT-01, #1620).

    python3 scripts/test_fetch_cec2017_data.py

No network: every test builds its own small archive. What is under test is
that nothing is written unless the archive and every file in it match what
was recorded, and that the file list is the one the Rust port reads.
"""

import hashlib
import io
import sys
import tempfile
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fetch_cec2017_data as fetch  # noqa: E402


def quiet(fn, *args):
    with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
        return fn(*args)


def archive(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, data in files.items():
            z.writestr(fetch.DATA_PREFIX + name, data)
        z.writestr(fetch.CODE_MEMBER, b"/* reference */")
    return buf.getvalue()


class FileList(unittest.TestCase):
    def test_the_list_is_what_the_port_reads(self):
        names = fetch.needed([10, 30, 50])
        # 29 shift files, 29 rotations per dimension, 12 shuffles per dimension.
        self.assertEqual(len(names), 29 + 3 * 29 + 3 * 12)
        self.assertNotIn("shift_data_2.txt", names, "F2 was withdrawn")
        self.assertIn("shuffle_data_29_D50.txt", names)
        self.assertNotIn("shuffle_data_21_D10.txt", names, "F21 has no shuffle")

    def test_the_manifest_covers_every_file_once(self):
        manifest = fetch.read_manifest()
        self.assertEqual(sorted(manifest), fetch.needed([10, 30, 50]))
        for digest in manifest.values():
            self.assertRegex(digest, r"^[0-9a-f]{64}$")


class Verification(unittest.TestCase):
    """Each test points the script at a fake archive and a fake pin."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.saved = (fetch.ARCHIVE_SHA256, fetch.read_manifest, fetch.needed)
        fetch.needed = lambda dims: ["shift_data_1.txt", "M_1_D10.txt"]
        self.files = {"shift_data_1.txt": b"1 2 3", "M_1_D10.txt": b"1 0 0 1"}
        fetch.read_manifest = lambda: {n: hashlib.sha256(d).hexdigest() for n, d in self.files.items()}

    def tearDown(self):
        fetch.ARCHIVE_SHA256, fetch.read_manifest, fetch.needed = self.saved
        self.tmp.cleanup()

    def pin(self, blob: bytes) -> Path:
        fetch.ARCHIVE_SHA256 = hashlib.sha256(blob).hexdigest()
        path = self.root / "a.zip"
        path.write_bytes(blob)
        return path

    def test_a_matching_archive_is_written_and_then_checks(self):
        z = self.pin(archive(self.files))
        out = self.root / "out"
        self.assertEqual(quiet(fetch.main, ["--from-zip", str(z), "--out", str(out)]), 0)
        self.assertEqual((out / "M_1_D10.txt").read_bytes(), b"1 0 0 1")
        self.assertEqual(quiet(fetch.main, ["--check", "--out", str(out)]), 0)

    def test_an_archive_that_is_not_the_pinned_one_writes_nothing(self):
        z = self.pin(archive(self.files))
        fetch.ARCHIVE_SHA256 = "0" * 64
        out = self.root / "out"
        self.assertEqual(quiet(fetch.main, ["--from-zip", str(z), "--out", str(out)]), 1)
        self.assertFalse(out.exists())

    def test_one_altered_file_writes_nothing(self):
        altered = dict(self.files, **{"M_1_D10.txt": b"1 0 0 2"})
        z = self.pin(archive(altered))  # the archive is "pinned"; the file is not
        out = self.root / "out"
        self.assertEqual(quiet(fetch.main, ["--from-zip", str(z), "--out", str(out)]), 1)
        self.assertFalse(out.exists(), "a file was written before every file was checked")

    def test_check_reports_a_missing_or_changed_file(self):
        z = self.pin(archive(self.files))
        out = self.root / "out"
        quiet(fetch.main, ["--from-zip", str(z), "--out", str(out)])
        (out / "shift_data_1.txt").write_bytes(b"tampered")
        self.assertEqual(quiet(fetch.main, ["--check", "--out", str(out)]), 1)
        (out / "shift_data_1.txt").unlink()
        self.assertEqual(quiet(fetch.main, ["--check", "--out", str(out)]), 1)

    def test_the_reference_code_only_when_asked(self):
        z = self.pin(archive(self.files))
        out = self.root / "cec" / "cec2017"
        quiet(fetch.main, ["--from-zip", str(z), "--out", str(out)])
        self.assertFalse((out.parent / "cec2017-reference").exists())
        quiet(fetch.main, ["--from-zip", str(z), "--out", str(out), "--with-reference-code"])
        self.assertTrue((out.parent / "cec2017-reference" / "cec17_test_func.cpp").is_file())

    def test_a_dimension_the_package_lacks_is_refused(self):
        self.assertEqual(quiet(fetch.main, ["--dims", "40", "--check"]), 2)


if __name__ == "__main__":
    unittest.main()
