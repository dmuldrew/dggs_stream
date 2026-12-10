"""
A PyFlink job that tags live pings with wildfire context and raises alerts.

The lookup table comes from `wildfire_lookup.build_lookup`, run once offline. Here a
vectorized UDF loads it once per worker and enriches each Arrow batch of pings with one
ROW: `high_hazard`, `hazard_class`, `people` and `coverage`. Two queries read the
enriched pings:

- `alerts_sql`: pings that are mostly in high or very high hazard and mostly on the
  hazard map, a stateless filter;
- `exposure_sql`: per minute and hazard class, the devices seen and the expected number
  of pings in mapped high hazard (the sum of `high_hazard * coverage`, so a vague ping,
  or one partly off the map, counts fractionally).

The Python workers need `dggs_stream` importable (with its native library) and the
lookup file readable on every TaskManager; `enrich` ships this module and
`wildfire_lookup.py` with the job.
"""

from __future__ import annotations

import os
import sys

import wildfire_lookup
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import DataTypes, StreamTableEnvironment
from pyflink.table.udf import ScalarFunction, udf
from wildfire_lookup import HazardLookup

CONTEXT_TYPE = DataTypes.ROW(
    [
        DataTypes.FIELD("high_hazard", DataTypes.DOUBLE()),
        DataTypes.FIELD("hazard_class", DataTypes.BIGINT()),
        DataTypes.FIELD("people", DataTypes.DOUBLE()),
        DataTypes.FIELD("coverage", DataTypes.DOUBLE()),
    ]
)


def pings_ddl(path: str) -> str:
    """Pings from a JSON file; in production the same columns come from a Kafka topic."""
    path = path.replace("'", "''")  # a SQL string literal
    return f"""
        CREATE TABLE pings (
            device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE, acc DOUBLE,
            rowtime AS TO_TIMESTAMP_LTZ(ts, 3),
            WATERMARK FOR rowtime AS rowtime - INTERVAL '5' SECOND
        ) WITH ('connector' = 'filesystem', 'path' = '{path}', 'format' = 'json')"""


class HazardContext(ScalarFunction):
    """Each batch of pings with its wildfire context; the lookup is loaded in `open`."""

    def __init__(self, lookup_path: str):
        self.lookup_path = lookup_path

    def open(self, function_context) -> None:
        self.lookup = HazardLookup.from_parquet(self.lookup_path)

    def eval(self, lon, lat, acc):  # pandas Series of one Arrow batch each
        # A ROW-typed pandas UDF returns a DataFrame, one column per field.
        return self.lookup.context(lon, lat, acc).to_pandas()


def table_env() -> StreamTableEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    t_env = StreamTableEnvironment.create(env)
    t_env.get_config().set("python.executable", sys.executable)
    t_env.get_config().set("table.local-time-zone", "UTC")
    return t_env


def enrich(t_env: StreamTableEnvironment, lookup_path: str) -> None:
    """The view `enriched`: every ping with its context columns."""
    # Workers unpickle the UDF by importing these modules: ship them with the job, since
    # a TaskManager has no examples/streaming on its path.
    for module in (wildfire_lookup.__file__, os.path.abspath(__file__)):
        t_env.add_python_file(module)
    t_env.create_temporary_function(
        "hazard_context",
        udf(HazardContext(lookup_path), result_type=CONTEXT_TYPE, func_type="pandas"),
    )
    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW enriched AS
        SELECT device, ts, rowtime, acc,
               c.high_hazard, c.hazard_class, c.people, c.coverage
        FROM (SELECT *, hazard_context(lon, lat, acc) AS c FROM pings)"""
    )


def alerts_sql(t_env: StreamTableEnvironment, threshold: float = 0.5,
               min_coverage: float = 0.9):
    """
    Pings at least `threshold` in high or very high hazard, with the people around, among
    pings at least `min_coverage` on the hazard map.
    """
    return t_env.sql_query(
        f"""
        SELECT device, ts, high_hazard, hazard_class, people
        FROM enriched
        WHERE high_hazard >= {float(threshold)} AND coverage >= {float(min_coverage)}"""
    )


def exposure_sql(t_env: StreamTableEnvironment):
    """Per minute and majority hazard class: devices, pings and expected pings in mapped high hazard."""
    return t_env.sql_query(
        """
        SELECT window_start, hazard_class,
               COUNT(DISTINCT device) AS devices,
               COUNT(*) AS pings,
               SUM(high_hazard * coverage) AS high_hazard_pings
        FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
        WHERE hazard_class IS NOT NULL
        GROUP BY window_start, window_end, hazard_class"""
    )


def main() -> None:
    pings_path, lookup_path = sys.argv[1:3]
    t_env = table_env()
    t_env.execute_sql(pings_ddl(pings_path))
    enrich(t_env, lookup_path)
    alerts_sql(t_env).execute().print()


if __name__ == "__main__":
    main()
