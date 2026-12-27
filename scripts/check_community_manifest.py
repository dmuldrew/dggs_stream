#!/usr/bin/env python3
"""Run the example SQL of the DuckDB community-extension manifest.

Usage: scripts/check_community_manifest.py <dggs_stream.duckdb_extension>

DuckDB shows `docs.hello_world` on the extension's page and does not run it, so a renamed
option would go unnoticed. Needs the `duckdb` and `pyyaml` packages. The sample raster
stands in for every GeoTIFF that the examples name.
"""

import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

import duckdb
import yaml

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "packaging/duckdb-community/description.yml"
SAMPLE = ROOT / "examples/sample-data/kauai_dem.tif"


def main():
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    extension = Path(sys.argv[1]).resolve()
    sql = yaml.safe_load(MANIFEST.read_text())["docs"]["hello_world"]
    with tempfile.TemporaryDirectory() as directory:
        for name in set(re.findall(r"'([\w.-]+\.tif)'", sql)):
            shutil.copy(SAMPLE, Path(directory) / name)
        os.chdir(directory)
        connection = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        connection.execute(f"LOAD '{extension}'")
        statements = connection.extract_statements(sql)
        for statement in statements:
            if not connection.execute(statement).fetchall():
                print(f"no rows from: {statement.query.strip()}", file=sys.stderr)
                return 1
        connection.close()
        os.chdir(ROOT)
    print(f"{len(statements)} manifest examples ran on DuckDB {duckdb.__version__}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
