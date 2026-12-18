#!/usr/bin/env python3
"""Run the code blocks in Markdown files that are marked as runnable, so the docs stay true.

A fenced block runs when the line before it is ``<!-- check -->``. A block marked
``<!-- check-output -->`` holds the output the previous checked block must print:

- ``json`` lines are compared line by line with what the command printed.
- ``text`` blocks drawn as a DuckDB box table are compared, row by row, with the rows of the
  last result the SQL block returned.

Blocks run from a scratch folder that links to the repository's ``examples`` folder, so
files they write stay out of the repository:

- ``bash`` blocks run with ``bash -euo pipefail``; ``dggs-stream-cli`` and
  ``./target/release/dggs-stream-cli`` run the executable given with ``--cli``.
- ``sql`` blocks run in the DuckDB command line given with ``--duckdb``, one database per
  Markdown file, so a table made in one block is there in the next. Every block starts by
  loading the extension given with ``--extension``, and a ``LOAD`` of the extension in the
  block itself is pointed at that file.
- ``python`` blocks run in the interpreter given with ``--python``.

A block whose tool is not given is skipped, so one CI job can check the SQL and command-line
blocks and another the Python blocks. The run fails if no block runs at all.

Usage:
    scripts/check_doc_snippets.py --cli target/release/dggs-stream \\
        --duckdb duckdb --extension target/release/dggs_stream.duckdb_extension \\
        README.md docs/getting-started.md
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
FENCE = re.compile(r"^(```+)(\w*)\s*$")
CHECK = "<!-- check -->"
CHECK_OUTPUT = "<!-- check-output -->"
CLI_PATH = re.compile(r"(?:\./)?target/release/dggs-stream-cli\b")
LOAD = re.compile(r"LOAD\s+'[^']*dggs_stream\.duckdb_extension'\s*;", re.IGNORECASE)


@dataclass
class Block:
    path: Path
    line: int
    lang: str
    body: str
    role: str  # "check" or "output"


def find_blocks(path: Path) -> list[Block]:
    """Return the marked fenced blocks of a Markdown file, in order."""
    lines = path.read_text(encoding="utf-8").splitlines()
    blocks: list[Block] = []
    i = 0
    while i < len(lines):
        match = FENCE.match(lines[i])
        if not match:
            i += 1
            continue
        fence, lang = match.groups()
        start = i
        i += 1
        body: list[str] = []
        while i < len(lines) and lines[i].strip() != fence:
            body.append(lines[i])
            i += 1
        i += 1
        marker = next(
            (line.strip() for line in reversed(lines[:start]) if line.strip()), ""
        )
        role = {CHECK: "check", CHECK_OUTPUT: "output"}.get(marker)
        if role:
            blocks.append(Block(path, start + 1, lang, "\n".join(body) + "\n", role))
    return blocks


def box_rows(text: str) -> list[list[str]]:
    """Return the data rows of a DuckDB box table, without the header."""
    rows: list[list[str]] = []
    header_done = False
    for line in text.splitlines():
        if line.startswith("├"):
            header_done = True
        elif line.startswith("│") and header_done:
            rows.append([cell.strip() for cell in line.strip("│").split("│")])
    return rows


class Runner:
    def __init__(self, args: argparse.Namespace, workdir: Path) -> None:
        self.args = args
        self.workdir = workdir
        self.env = dict(os.environ)
        if args.cli:
            bindir = workdir / "bin"
            bindir.mkdir()
            (bindir / "dggs-stream-cli").symlink_to(Path(args.cli).resolve())
            self.env["PATH"] = f"{bindir}{os.pathsep}{self.env.get('PATH', '')}"
        (workdir / "examples").symlink_to(REPO / "examples")

    def available(self, lang: str) -> bool:
        return {
            "bash": bool(self.args.cli),
            "sh": bool(self.args.cli),
            "sql": bool(self.args.duckdb and self.args.extension),
            "python": bool(self.args.python),
        }.get(lang, False)

    def run(self, block: Block) -> str:
        """Run a block and return what it printed; raise RuntimeError if it fails."""
        if block.lang in ("bash", "sh"):
            command = [
                "bash",
                "-euo",
                "pipefail",
                "-c",
                CLI_PATH.sub("dggs-stream-cli", block.body),
            ]
        elif block.lang == "sql":
            extension = Path(self.args.extension).resolve()
            load = f"LOAD '{extension}';"
            sql = load + "\n" + LOAD.sub(load, block.body)
            database = self.workdir / f"{block.path.stem}.duckdb"
            command = [
                self.args.duckdb,
                "-unsigned",
                "-bail",
                "-csv",
                str(database),
                "-c",
                sql,
            ]
        else:
            command = [self.args.python, "-c", block.body]
        result = subprocess.run(
            command,
            cwd=self.workdir,
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"exit code {result.returncode}\n{result.stdout}{result.stderr}"
            )
        return result.stdout


def compare(expected: Block, ran: Block, output: str) -> str | None:
    """Return a description of how the output differs from the expected block, or None."""
    if expected.lang == "json":
        want = [line for line in expected.body.splitlines() if line.strip()]
        got = [line for line in output.splitlines() if line.strip()]
    elif ran.lang == "sql":
        want = box_rows(expected.body)
        if not want:
            return "the expected block is not a DuckDB box table"
        got = list(csv.reader(io.StringIO(output)))[-len(want) :]
    else:
        return f"no way to compare {expected.lang} output with a {ran.lang} block"
    if want == got:
        return None
    return (
        "expected:\n"
        + "\n".join(map(str, want))
        + "\ngot:\n"
        + "\n".join(map(str, got))
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+", type=Path, help="Markdown files to check")
    parser.add_argument("--cli", help="the dggs-stream (or dggs-stream-cli) executable")
    parser.add_argument("--duckdb", help="the DuckDB command line")
    parser.add_argument("--extension", help="the packaged dggs_stream.duckdb_extension")
    parser.add_argument(
        "--python", help="a Python with dggs_stream and polars importable"
    )
    args = parser.parse_args()
    # Blocks run in a scratch folder, so a tool given by a relative path must be made absolute;
    # a bare name such as "duckdb" is looked up on PATH.
    for tool in ("cli", "duckdb", "extension", "python"):
        value = getattr(args, tool)
        if value and (os.sep in value or tool in ("cli", "extension")):
            setattr(args, tool, str(Path(value).absolute()))

    ran = skipped = 0
    failures: list[str] = []
    with tempfile.TemporaryDirectory(prefix="doc-snippets-") as tmp:
        runner = Runner(args, Path(tmp))
        for path in args.files:
            previous: tuple[Block, str] | None = None
            for block in find_blocks(path.resolve()):
                where = f"{path}:{block.line}"
                if block.role == "output":
                    if previous is None:
                        continue  # the block it describes was skipped
                    problem = compare(block, *previous)
                    if problem:
                        failures.append(f"{where}: output differs\n{problem}")
                        print(f"FAIL  {where} (output)")
                    else:
                        print(f"ok    {where} (output)")
                    continue
                previous = None
                if not runner.available(block.lang):
                    skipped += 1
                    print(f"skip  {where} ({block.lang or 'no language'})")
                    continue
                ran += 1
                try:
                    previous = (block, runner.run(block))
                    print(f"ok    {where} ({block.lang})")
                except RuntimeError as error:
                    failures.append(f"{where}: {block.lang} block failed: {error}")
                    print(f"FAIL  {where} ({block.lang})")

    print(f"\n{ran} block(s) ran, {skipped} skipped, {len(failures)} failure(s)")
    for failure in failures:
        print(f"\n{failure}", file=sys.stderr)
    if ran == 0:
        print(
            "no block ran: give --cli, --duckdb with --extension, or --python",
            file=sys.stderr,
        )
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
