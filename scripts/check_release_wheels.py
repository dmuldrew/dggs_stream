#!/usr/bin/env python3
"""Check downloaded release wheels before they are uploaded to PyPI.

Usage: scripts/check_release_wheels.py <directory> <version>

The directory holds a release's wheels and its SHA256SUMS. A version on PyPI cannot be
replaced, so an upload that lacks a platform, or holds another version, must not start.
"""

import hashlib
import sys
from pathlib import Path

# The start of each platform tag that wheels.yml builds; macOS tags also carry a version.
PLATFORMS = {
    "Linux x86_64": ("manylinux_2_28_", "x86_64"),
    "Linux aarch64": ("manylinux_2_28_", "aarch64"),
    "macOS x86_64": ("macosx_", "x86_64"),
    "macOS arm64": ("macosx_", "arm64"),
    "Windows x86_64": ("win_amd64", "win_amd64"),
}


def check(directory, version):
    errors = []
    sums = {}
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        digest, _, name = line.partition(" ")
        sums[name.strip().lstrip("*")] = digest

    prefix = f"dggs_stream-{version}-py3-none-"
    missing = dict(PLATFORMS)
    for wheel in sorted(directory.glob("*.whl")):
        if not wheel.name.startswith(prefix):
            errors.append(f"{wheel.name}: expected {prefix}<platform>.whl")
            continue
        tag = wheel.name[len(prefix):-len(".whl")]
        name = next((n for n, (a, b) in missing.items() if tag.startswith(a) and tag.endswith(b)), None)
        if name is None:
            errors.append(f"{wheel.name}: unknown or repeated platform")
        else:
            del missing[name]
        if sums.get(wheel.name) != hashlib.sha256(wheel.read_bytes()).hexdigest():
            errors.append(f"{wheel.name}: does not match SHA256SUMS")
    errors.extend(f"no wheel for {name}" for name in missing)
    return errors


def main():
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    errors = check(Path(sys.argv[1]), sys.argv[2])
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"{len(PLATFORMS)} wheels of {sys.argv[2]} match SHA256SUMS.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
