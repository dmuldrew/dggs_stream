#!/usr/bin/env bash
# Extract a zip archive into a directory, overwriting existing files.
# Works on the Linux, macOS and Windows (Git Bash) CI runners: `unzip` where installed,
# else 7-Zip (preinstalled on the Windows images, whose Git Bash no longer ships unzip),
# else Python's zipfile module.
#
# Usage: scripts/extract_zip.sh <archive.zip> [<directory>]
set -euo pipefail

archive="${1:?usage: extract_zip.sh <archive.zip> [<directory>]}"
dest="${2:-.}"
mkdir -p "$dest"

if command -v unzip >/dev/null 2>&1; then
    unzip -o -q "$archive" -d "$dest"
elif command -v 7z >/dev/null 2>&1; then
    7z x -y -bd "-o$dest" "$archive" >/dev/null
else
    python="$(command -v python3 || command -v python)"
    "$python" -m zipfile -e "$archive" "$dest"
fi
