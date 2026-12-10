"""
Wildfire context for live pings: the lookup table, built once, and the per-batch lookup.

Two rasters become one row per H3 cell:

- wildfire hazard, a categorical raster (the USFS Wildfire Hazard Potential classes:
  1 very low, 2 low, 3 moderate, 4 high, 5 very high, 6 non-burnable, 7 water), read with
  a categorical `overlay`, so each cell gets the exact area share of every class even
  where pixels are about as large as the cells;
- population, a raster of people per pixel (WorldPop), read with a mass-preserving
  `overlay`, so each cell's `sum` is the people in it and the cells add up to the
  raster's total.

`HazardLookup.context` then gives each ping, from the cells its accuracy radius may
cover: the share of that area in high or very high hazard, the majority hazard class,
the people per cell there, and how much of the ping the rasters cover. It needs only
pyarrow and `dggs_stream`, so a plain Kafka consumer can call it per batch;
`pyflink_wildfire.py` calls it from a vectorized Flink UDF.
"""

from __future__ import annotations

from typing import Iterable, Optional

import pyarrow as pa

import dggs_stream

RESOLUTION = 9  # H3 cells of about 0.1 km²: a 270 m hazard pixel is 0.07 km²
HIGH_CLASSES = (4, 5)  # high and very high hazard
CONTEXT_COLUMNS = ("high_hazard", "hazard_class", "people", "coverage")


def build_lookup(
    hazard_path: str,
    population_path: str,
    out_path: Optional[str] = None,
    resolution: int = RESOLUTION,
    high_classes: Iterable[int] = HIGH_CLASSES,
) -> pa.Table:
    """
    One row per cell: `high_hazard` (area share in `high_classes`), the class `histogram`
    and `majority_class`, and `people`. Written to `out_path` as Parquet if given.
    """
    import polars as pl

    hazard = dggs_stream.read_raster(
        hazard_path, resolution, kind="categorical", transfer="overlay"
    )
    population = dggs_stream.read_raster(
        population_path, resolution, transfer="overlay", mass_preserve=True
    )
    # The histogram is JSON text of class shares, such as {"3": 0.4455, "5": 0.5545}.
    hist = pl.col("histogram")
    high = sum(
        hist.str.json_path_match(f'$["{int(c)}"]').cast(pl.Float64).fill_null(0.0)
        for c in high_classes
    )
    cells = hazard.select(
        "h3_index",
        "resolution",
        "histogram",
        "majority_class",
        pl.when(hist.is_null()).then(None).otherwise(high).alias("high_hazard"),
    ).join(
        population.select("h3_index", "resolution", pl.col("sum").alias("people")),
        on=["h3_index", "resolution"],
        how="full",
        coalesce=True,
    )
    table = cells.sort("h3_index").to_arrow()
    if out_path is not None:
        import pyarrow.parquet as pq

        pq.write_table(table, out_path)
    return table


class HazardLookup:
    """The lookup table in memory, ready to tag batches of pings."""

    def __init__(self, cells: pa.Table) -> None:
        self.lookup = dggs_stream.CellLookup(
            cells, columns=["high_hazard", "histogram", "majority_class", "people"]
        )

    @classmethod
    def from_parquet(cls, path: str) -> "HazardLookup":
        import pyarrow.parquet as pq

        return cls(pq.read_table(path))

    def context(self, lon, lat, acc) -> pa.Table:
        """
        `CONTEXT_COLUMNS` for each ping (arrays or sequences of equal length; `acc` is the
        accuracy radius in metres, null for an exact position). A ping with a radius gets
        each statistic weighted by its fraction in each cell, so `high_hazard` is the share
        of the ping in high-hazard ground and `hazard_class` the majority of the mixed class
        shares. Values are null where the rasters cover none of the ping.
        """
        points = pa.table(
            {
                "lon": pa.array(lon, pa.float64()),
                "lat": pa.array(lat, pa.float64()),
                "acc": pa.array(acc, pa.float64()),
            }
        )
        out = self.lookup.enrich(points, accuracy="acc", coverage="coverage")
        return pa.table(
            {
                "high_hazard": out.column("high_hazard"),
                "hazard_class": out.column("majority_class").cast(pa.int64()),
                "people": out.column("people"),
                "coverage": out.column("coverage"),
            }
        )
