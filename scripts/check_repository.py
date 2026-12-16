"""Validate tracked Git index paths and text blobs without importing the bot.

Stage changes with git add before running locally. Binary exceptions must be
explicit, repository-relative paths; they never exempt a path from name checks.
"""

import subprocess
import sys
import unicodedata
from pathlib import Path, PurePosixPath


BINARY_FILES = frozenset()
SOURCE_SUFFIXES = {".py", ".sh", ".sql"}
BIDI_CONTROLS = frozenset(
    "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e"
    "\u2066\u2067\u2068\u2069"
)


def check_paths(paths):
    """Check every file and directory prefix, even on case-sensitive hosts."""
    seen = {}
    errors = []
    for path in paths:
        parts = path.split("/")
        for index, part in enumerate(parts):
            prefix = "/".join(parts[: index + 1])
            kind = "file" if index == len(parts) - 1 else "directory"
            if not part or any(not 0x21 <= ord(char) <= 0x7E for char in part):
                errors.append(f"{prefix!a}: path component must be printable ASCII without whitespace")
            key = prefix.casefold()
            previous = seen.setdefault(key, (prefix, kind))
            if previous != (prefix, kind):
                errors.append(
                    f"{prefix!a} ({kind}): case-insensitive collision with "
                    f"{previous[0]!a} ({previous[1]})"
                )
    return list(dict.fromkeys(errors))


def check_text(path, data):
    """Return diagnostics for a text blob, including line and column."""
    try:
        text = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        return [f"{path!a}: invalid UTF-8 at byte {error.start + 1}"]

    errors = []
    suffix = PurePosixPath(path).suffix.lower()
    workflow = path.startswith(".github/workflows/") and suffix in {".yaml", ".yml"}
    source = suffix in SOURCE_SUFFIXES
    if text.startswith("\ufeff"):
        errors.append(f"{path!a}:1:1: leading UTF-8 BOM (U+FEFF)")

    for number, line in enumerate(text.split("\n"), start=1):
        normalized = unicodedata.normalize("NFC", line)
        if line != normalized:
            column = next(
                (i for i, (actual, expected) in enumerate(zip(line, normalized), 1)
                 if actual != expected),
                min(len(line), len(normalized)) + 1,
            )
            errors.append(f"{path!a}:{number}:{column}: text is not NFC normalized")

        for column, char in enumerate(line, start=1):
            reason = None
            if char == "\x00":
                reason = "embedded NUL"
            elif char == "\ufffd":
                reason = "Unicode replacement character"
            elif workflow and unicodedata.category(char) == "Cf":
                reason = "Unicode format character in workflow YAML"
            elif source and char in BIDI_CONTROLS:
                reason = "bidirectional control in source code"
            if reason:
                errors.append(f"{path!a}:{number}:{column}: {reason} (U+{ord(char):04X})")
    return errors


def git(root, *args):
    return subprocess.run(
        ["git", *args], cwd=root, check=True, stdout=subprocess.PIPE
    ).stdout


def scan_repository(root, binary_files=BINARY_FILES):
    """Read index blobs, not working-tree paths (including symlink targets)."""
    entries = []
    errors = []
    for entry in git(root, "ls-files", "--stage", "-z").split(b"\0"):
        if not entry:
            continue
        metadata, raw_path = entry.split(b"\t", 1)
        mode, sha, stage = metadata.decode("ascii").split()
        path = raw_path.decode("utf-8", errors="surrogateescape")
        if stage != "0":
            errors.append(f"{path!a}: unmerged Git index entry")
            continue
        entries.append((path, mode, sha))

    errors.extend(check_paths(path for path, _, _ in entries))
    for path, mode, sha in entries:
        if mode not in {"100644", "100755", "120000"}:
            errors.append(f"{path!a}: unsupported Git index mode {mode}")
            continue
        # Symlinks are stored as text blobs containing their target paths.
        # Do not follow them, or allow binary exemptions to hide their targets.
        if path in binary_files and mode != "120000":
            continue
        errors.extend(check_text(path, git(root, "cat-file", "blob", sha)))
    return errors


def main():
    root = Path(__file__).resolve().parents[1]
    try:
        errors = scan_repository(root)
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"Repository integrity check could not run: {error}", file=sys.stderr)
        return 1
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        print(f"Repository integrity: {len(errors)} violation(s)", file=sys.stderr)
        return 1
    print("Repository integrity: passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
