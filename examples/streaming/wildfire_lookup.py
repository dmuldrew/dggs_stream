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
the people per cell there, and how much of the ping the hazard map covers. It needs only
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
    One row per cell of either raster: `high_hazard` (area share in `high_classes`), the
    class `histogram` and `majority_class`, `people`, and `hazard_mapped` (1 where the
    hazard map has data, 0 in cells only the population raster reaches). Written to
    `out_path` as Parquet if given.
    """
    import polars as pl

    hazard = dggs_stream.read_raster(
        hazard_path, resolution, kind="categorical", transfer="overlay"
    )
    population = dggs_stream.read_raster(
        population_path, resolution, transfer="overlay", mass_preserve=True
    )
    # The histogram is JSON text of class shares, such as {"3": 0.4455, "5": 0.5545}.
    classes = tuple(dict.fromkeys(int(c) for c in high_classes))
    hist = pl.col("histogram")
    has_hazard = hist.is_not_null() & (hist != "{}")
    high = (
        sum(
            (hist.str.json_path_match(f'$["{c}"]').cast(pl.Float64).fill_null(0.0) for c in classes),
            pl.lit(0.0, dtype=pl.Float64),
        )
        if classes
        else pl.lit(0.0, dtype=pl.Float64)
    )
    cells = hazard.select(
        "h3_index",
        "resolution",
        "histogram",
        "majority_class",
        pl.when(has_hazard).then(high).otherwise(None).alias("high_hazard"),
    ).join(
        population.select("h3_index", "resolution", pl.col("sum").alias("people")),
        on=["h3_index", "resolution"],
        how="full",
        coalesce=True,
    ).with_columns(hazard_mapped=has_hazard.cast(pl.Float64))
    table = cells.sort("h3_index").to_arrow()
    if out_path is not None:
        import pyarrow.parquet as pq

        pq.write_table(table, out_path)
    return table


class HazardLookup:
    """The lookup table in memory, ready to tag batches of pings."""

    def __init__(self, cells: pa.Table) -> None:
        self.lookup = dggs_stream.CellLookup(
            cells,
            columns=["high_hazard", "histogram", "majority_class", "people", "hazard_mapped"],
        )

    @classmethod
    def from_parquet(cls, path: str) -> "HazardLookup":
        import pyarrow.parquet as pq

        return cls(pq.read_table(path))

    def context(self, lon, lat, acc) -> pa.Table:
        """
        `CONTEXT_COLUMNS` for each ping (arrays or sequences of equal length; `acc` is the
        accuracy radius in metres, null for an exact position). A ping with a radius gets
        each statistic weighted by its fraction in each cell. `coverage` is the fraction of
        the ping the hazard map covers; `high_hazard` is the share of that covered part in
        high hazard (so `high_hazard * coverage` is the share of the whole ping), and
        `hazard_class` the majority of the mixed class shares. `people` comes from the
        population raster wherever it reaches. Values are null where no raster covers the
        ping, and the hazard values where the hazard map covers none of it.
        """
        import pyarrow.compute as pc

        points = pa.table(
            {
                "lon": pa.array(lon, pa.float64()),
                "lat": pa.array(lat, pa.float64()),
                "acc": pa.array(acc, pa.float64()),
            }
        )
        out = self.lookup.enrich(points, accuracy="acc", coverage="any_coverage")
        # Coverage by any lookup row counts cells only the population raster reaches; the
        # mean of hazard_mapped over those rows is the hazard map's part of it.
        mapped = pc.fill_null(out.column("hazard_mapped"), 0.0)
        coverage = pc.multiply(mapped, out.column("any_coverage"))
        return pa.table(
            {
                "high_hazard": out.column("high_hazard"),
                "hazard_class": out.column("majority_class").cast(pa.int64()),
                "people": out.column("people"),
                "coverage": coverage,
            }
        )
