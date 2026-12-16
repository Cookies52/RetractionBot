"""Test the repository checker without bot dependencies or live services."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.check_repository import check_paths, check_text, scan_repository


class TextTests(unittest.TestCase):
    def assert_violation(self, data, expected, path="example.py"):
        errors = check_text(path, data)
        self.assertTrue(any(expected in error for error in errors), errors)

    def test_ascii(self):
        self.assertEqual(check_text("example.py", b"print('hello')\n"), [])

    def test_nfc_multilingual_text(self):
        text = "R\u00e9tract\u00e9 \u65e5\u672c\u8a9e \u0645\u0631\u062d\u0628\u0627"
        self.assertEqual(check_text("bot_settings.yml", text.encode()), [])

    def test_nfd(self):
        self.assert_violation("e\u0301".encode(), "not NFC")

    def test_combining_mark_without_composed_equivalent(self):
        self.assertEqual(check_text("example.md", "q\u0301".encode()), [])

    def test_nfc_diagnostic_location(self):
        self.assert_violation(b"first\n" + "a e\u0301".encode(), ":2:3:")

    def test_invalid_utf8(self):
        self.assert_violation(b"a\xff", "invalid UTF-8 at byte 2")

    def test_truncated_utf8(self):
        self.assert_violation(b"\xe2\x82", "invalid UTF-8")

    def test_latin1(self):
        self.assert_violation("caf\u00e9".encode("latin-1"), "invalid UTF-8")

    def test_utf16(self):
        self.assert_violation("example".encode("utf-16"), "invalid UTF-8")

    def test_bom(self):
        self.assert_violation(b"\xef\xbb\xbfhello", "leading UTF-8 BOM")

    def test_nul(self):
        self.assert_violation(b"a\x00b", ":1:2: embedded NUL")

    def test_replacement_character(self):
        self.assert_violation("\ufffd".encode(), "U+FFFD")

    def test_workflow_format_character(self):
        for path in (".github/workflows/ci.yml", ".github/workflows/ci.yaml"):
            with self.subTest(path=path):
                self.assert_violation(
                    "name: a\u200bb".encode(), "Unicode format character", path
                )

    def test_source_bidi_control(self):
        for path in ("example.py", "example.sh", "example.sql"):
            with self.subTest(path=path):
                self.assert_violation(
                    "a\u202eb".encode(), "bidirectional control", path
                )

    def test_legitimate_format_character_in_translation(self):
        self.assertEqual(
            check_text("bot_settings.yml", "a\u200db".encode()), []
        )

    def test_empty_text(self):
        self.assertEqual(check_text("empty.py", b""), [])

    def test_crlf_is_allowed(self):
        self.assertEqual(check_text("schema.sql", b"SELECT 1;\r\n"), [])

    def test_compatibility_characters_are_not_normalized(self):
        self.assertEqual(check_text("example.md", "\u2460".encode()), [])

    def test_multiple_violations(self):
        self.assertEqual(len(check_text("example.py", b"\x00\n\xef\xbf\xbd")), 2)


class PathTests(unittest.TestCase):
    def test_portable_paths(self):
        self.assertEqual(check_paths(["src/RetractionBot/db.py", ".gitignore"]), [])

    def test_shared_directory_is_not_a_collision(self):
        self.assertEqual(check_paths(["src/a.py", "src/b.py"]), [])

    def test_non_ascii_filename(self):
        self.assertTrue(check_paths(["caf\u00e9.py"]))

    def test_non_ascii_directory(self):
        self.assertTrue(check_paths(["caf\u00e9/a.py"]))

    def test_whitespace_in_paths(self):
        for path in ("a b.py", "a\tb.py", "a\nb.py", "a b/file.py"):
            with self.subTest(path=path):
                self.assertTrue(check_paths([path]))

    def test_ascii_control_character(self):
        self.assertTrue(check_paths(["a\x7fb.py"]))

    def test_case_insensitive_file_collision(self):
        self.assertIn("collision", check_paths(["a.py", "A.py"])[0])

    def test_case_insensitive_directory_collision(self):
        self.assertIn("collision", check_paths(["src/a.py", "SRC/b.py"])[0])

    def test_case_insensitive_file_directory_collision(self):
        self.assertIn("collision", check_paths(["file", "FILE/a.py"])[0])

    def test_invalid_utf8_filename(self):
        self.assertTrue(check_paths(["a\udcff.py"]))


class GitIndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.git("init", "-q")
        self.git("config", "core.autocrlf", "false")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def write(self, path, data, stage=True):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        if stage:
            self.git("add", "--", path)

    def test_valid_tracked_and_empty_files(self):
        self.write("empty.py", b"")
        self.write("src/example.py", b"valid")
        self.assertEqual(scan_repository(self.root), [])

    def test_ignored_and_untracked_files_are_not_scanned(self):
        self.write(".gitignore", b"ignored.py\n")
        self.write("ignored.py", b"\xff", stage=False)
        self.write("untracked.py", b"\xff", stage=False)
        self.assertEqual(scan_repository(self.root), [])

    def test_index_content_not_unstaged_worktree(self):
        self.write("example.py", b"\xff")
        self.write("example.py", b"fixed", stage=False)
        self.assertTrue(scan_repository(self.root))
        self.git("add", "example.py")
        self.assertEqual(scan_repository(self.root), [])

    def test_explicit_binary_exception(self):
        self.write("image.bin", b"\x00\xff")
        self.assertTrue(scan_repository(self.root))
        self.assertEqual(scan_repository(self.root, {"image.bin"}), [])

    def test_binary_exception_does_not_exempt_path(self):
        self.write("bad name.bin", b"\x00\xff")
        self.assertTrue(scan_repository(self.root, {"bad name.bin"}))

    def test_symlink_target_is_not_followed(self):
        try:
            os.symlink("missing-file", self.root / "link")
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"symlinks unavailable: {error}")
        self.git("add", "link")
        self.assertEqual(scan_repository(self.root), [])

    def test_staged_deletion_is_not_scanned(self):
        self.write("bad.py", b"\xff")
        self.git("rm", "-f", "bad.py")
        self.assertEqual(scan_repository(self.root), [])


if __name__ == "__main__":
    unittest.main()
