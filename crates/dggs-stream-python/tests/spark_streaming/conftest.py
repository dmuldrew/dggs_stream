"""Fixtures for the Structured Streaming tests of `dggs_stream.spark`.

They need PySpark 3.5 or later (with Java), pandas, NumPy and the `dggs_stream` package with
its native library, but not Apache Sedona. CI runs them in the `sedona` image on its Spark 4.0,
and on PySpark 3.5 and the latest 4.x in the `python-pytest` job:

    python3 -m pytest crates/dggs-stream-python/tests/spark_streaming
    pip3 install --target /tmp/ps35 "pyspark==3.5.*"
    env -u SPARK_HOME PYTHONPATH=/tmp/ps35 python3 -m pytest crates/dggs-stream-python/tests/spark_streaming

Without PySpark the module is skipped.
"""

from __future__ import annotations

import os
import sys

import pytest

for module in ("pyspark.sql", "dggs_stream.spark", "numpy", "pandas"):
    pytest.importorskip(module)


@pytest.fixture(scope="session")
def spark():
    import pyspark
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(f"dggs_stream streaming tests (PySpark {pyspark.__version__})")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
