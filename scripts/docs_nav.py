#!/usr/bin/env python3
"""Write the "previous / back to README / next" links at the bottom of every docs page.

The pages are read in the order of ``PAGES`` below, which follows the README's Deep Dives
groups, with the engine pages after the Engines Overview. Each page ends with a line like

    [← Scan Options](scan-options.md) · [Back to README](../README.md) · [Super-Sampling →](super-sampling.md)

after a ``<!-- page-nav -->`` marker. Everything from the marker on is rewritten, so run this
script again after adding, moving or renaming a page (add new pages to ``PAGES`` first).

Usage:
    scripts/docs_nav.py           # rewrite the footers
    scripts/docs_nav.py --check   # exit 1 if a footer is missing or out of date
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
MARKER = "<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->"

# (path from the repository root, link text), in reading order.
PAGES = [
    # Start here
    ("docs/getting-started.md", "Getting Started"),
    ("docs/worked-examples.md", "Worked Examples"),
    ("docs/glossary.md", "Glossary"),
    # Using it
    ("docs/grids.md", "Grids"),
    ("docs/scan-options.md", "Scan Options"),
    ("docs/transfer-modes.md", "Transfer Modes"),
    ("docs/super-sampling.md", "Super-Sampling"),
    ("docs/crs-and-projection.md", "CRS & Projections"),
    ("docs/optimal-raster-format.md", "Optimal Raster Formats"),
    ("docs/pmtiles.md", "PMTiles & Multi-Resolution"),
    ("docs/stream-processors.md", "Stream Processors"),
    # Reference, then each engine
    ("docs/sql-api-reference.md", "SQL API Reference"),
    ("docs/polars-api-reference.md", "Polars API Reference"),
    ("docs/engines/README.md", "Engines Overview"),
    ("docs/engines/duckdb.md", "DuckDB"),
    ("docs/engines/python-polars.md", "Python & Polars"),
    ("docs/engines/postgresql.md", "PostgreSQL"),
    ("docs/engines/datafusion.md", "DataFusion & SedonaDB"),
    ("docs/engines/spark.md", "Spark & Apache Sedona"),
    ("docs/engines/cli.md", "Command Line"),
    ("docs/engines/core.md", "Rust Core"),
    # How it works inside
    ("docs/engineering.md", "Engineering Architecture"),
    ("docs/module-architecture.md", "Module Architecture"),
    ("docs/architecture-comparison.md", "Architecture Comparison"),
    ("docs/worker-scaling.md", "Worker Scaling"),
    ("docs/pruning-performance.md", "Pruning Performance"),
    ("docs/local-grids-and-ground-area.md", "Ground Area & Local Datum Grids"),
    ("docs/architecture-evolution.md", "Architecture Evolution"),
    ("docs/future-directions.md", "Future Directions"),
    ("docs/testing.md", "Test Coverage"),
]

# Pages that are not part of the reading order: they get no footer.
SKIPPED = {"docs/api-reference.md"}  # a pointer to the two API references


def link(page: str, target: str, text: str) -> str:
    rel = os.path.relpath(REPO / target, (REPO / page).parent)
    return f"[{text}]({Path(rel).as_posix()})"


def footer(index: int) -> str:
    page = PAGES[index][0]
    parts = []
    if index > 0:
        parts.append(link(page, PAGES[index - 1][0], f"← {PAGES[index - 1][1]}"))
    parts.append(link(page, "README.md", "Back to README"))
    if index + 1 < len(PAGES):
        parts.append(link(page, PAGES[index + 1][0], f"{PAGES[index + 1][1]} →"))
    return f"{MARKER}\n\n{' · '.join(parts)}\n"


def with_footer(text: str, index: int) -> str:
    body = text.split(MARKER)[0].rstrip()
    if not body.endswith("\n---") and body != "---":
        body += "\n\n---"
    return f"{body}\n\n{footer(index)}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="report, do not write")
    args = parser.parse_args()

    problems = []
    listed = {path for path, _ in PAGES}
    for path in sorted(
        p.relative_to(REPO).as_posix() for p in (REPO / "docs").rglob("*.md")
    ):
        if path not in listed and path not in SKIPPED:
            problems.append(f"{path}: not in PAGES or SKIPPED in scripts/docs_nav.py")
    for index, (path, _) in enumerate(PAGES):
        file = REPO / path
        if not file.exists():
            problems.append(f"{path}: listed in PAGES but missing")
            continue
        text = file.read_text(encoding="utf-8")
        new = with_footer(text, index)
        if new != text:
            if args.check:
                problems.append(f"{path}: page footer is missing or out of date")
            else:
                file.write_text(new, encoding="utf-8")
                print(f"updated {path}")

    for problem in problems:
        print(problem, file=sys.stderr)
    if problems and args.check:
        print("run scripts/docs_nav.py to fix the page footers", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
