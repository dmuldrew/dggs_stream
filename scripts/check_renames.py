"""Reject retired project names outside explicit historical and regression references."""
import collections
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATTERN = re.compile(r"raster[_-]h3|RH3IPC|RH3PART|RH3P|total_hexagons|hexagons_per_sec", re.IGNORECASE)
EXEMPT = {"scripts/rename_allowlist.json", "scripts/check_renames.py"}


def main():
    allowed = json.loads((ROOT / "scripts/rename_allowlist.json").read_text())
    paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT)
    errors = []
    for name in paths.decode("utf-8").split("\0"):
        if not name or name in EXEMPT:
            continue
        if PATTERN.search(name):
            errors.append(f"{name}: retired name in tracked path")
        path = ROOT / name
        if not path.is_file() or path.is_symlink():
            continue
        data = path.read_bytes()
        if b"\0" in data:
            continue
        try:
            lines = data.decode("utf-8").splitlines()
        except UnicodeDecodeError:
            continue
        if name == "CHANGELOG.md":
            headings = [i for i, line in enumerate(lines) if line.startswith("## ")]
            if not headings or lines[headings[0]] != "## [Unreleased]":
                errors.append("CHANGELOG.md: missing initial Unreleased section")
            elif len(headings) > 1:
                lines = lines[:headings[1]]
        remaining = collections.Counter(allowed.get(name, []))
        for number, line in enumerate(lines, 1):
            if PATTERN.search(line):
                key = line.strip()
                if remaining[key]:
                    remaining[key] -= 1
                else:
                    errors.append(f"{name}:{number}: retired name: {key}")
    if errors:
        print("\n".join(errors))
        return 1
    print("Retired project name check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
