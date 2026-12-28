#!/usr/bin/env python3
"""Check downloaded release wheels before they are uploaded to PyPI.

Usage: scripts/check_release_wheels.py <directory> <package> <version>

The directory holds one package's wheels from a release and its SHA256SUMS. A version on PyPI cannot be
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

# Package name: the wheels' Python and ABI tags, and the platforms. sedonadb, which
# dggs-stream-sedona needs, has no Windows wheels.
PACKAGES = {
    "dggs-stream": ("py3-none", list(PLATFORMS)),
    "dggs-stream-sedona": ("cp310-abi3", [p for p in PLATFORMS if not p.startswith("Windows")]),
}


def check(directory, package, version):
    errors = []
    sums = {}
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        digest, _, name = line.partition(" ")
        sums[name.strip().lstrip("*")] = digest

    python_tag, platforms = PACKAGES[package]
    prefix = f"{package.replace('-', '_')}-{version}-{python_tag}-"
    missing = {name: PLATFORMS[name] for name in platforms}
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
    if len(sys.argv) != 4 or sys.argv[2] not in PACKAGES:
        print(__doc__, file=sys.stderr)
        return 2
    directory, package, version = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
    errors = check(directory, package, version)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"{len(PACKAGES[package][1])} wheels of {package} {version} match SHA256SUMS.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
