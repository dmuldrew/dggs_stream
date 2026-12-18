# Worked Examples: One Engine, One Grid, One Question

[← Back to README](../README.md)

The README's [worked example](../README.md#raster-meets-table-a-worked-example) joins a land
cover raster to census tracts in DuckDB on H3. Every engine can also index pixels onto A5, S2
and HEALPix. The first example extends the README analysis to individual homes. The next four
use different raster [transfer modes](transfer-modes.md) to answer questions about wetlands,
flooding, snowpack and temperature. The sixth uses airborne LiDAR to estimate canopy height, and the seventh
grids polar-orbiting satellite swaths with `EvictionKey::Scanline`.

| Question | Engine | Grid | What the grid brings | Transfer / Scan mode |
| :--- | :--- | :--- | :--- | :--- |
| [Canopy around each home](#1-canopy-around-each-home--duckdb-on-h3-continued) | DuckDB | H3 | Fine hexagons, a third of a pixel, that fill a 100 m circle | Categorical `overlay` on cells smaller than a pixel |
| [Wetland loss inside vs. outside protected areas](#2-wetland-loss-inside-vs-outside-protected-areas--polars-on-a5) | Python & Polars | A5 | Equal-area cells, so cell fractions add up to true km² | Categorical `overlay`: exact class areas per cell |
| [Flooded area at parcels and roads](#3-flooded-area-at-parcels-and-roads--duckdb-on-h3) | DuckDB | H3 | Hexagons, the grid other datasets are most often indexed on | `auto`, which picks weighted `overlay` |
| [Snowpack per sub-basin, rolled up to the basin](#4-snowpack-per-sub-basin-rolled-up-to-the-basin--sedonadb-on-s2) | SedonaDB | S2 | Exact nesting: four children tile their parent | Weighted `overlay` at about one pixel per cell |
| [Land temperature by latitude band and by city](#5-land-temperature-by-latitude-band-and-by-city--cli-on-healpix) | CLI | HEALPix | Equal-area cells laid out in rings of constant latitude | Ground-area `overlay` with `auto` resolution; `interpolate` onto fine cells, `nearest` vs. `bicubic` |
| [Canopy height and forest structure from airborne LiDAR](#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3) | Python & CLI | H3 | Hexagons that join 3D point clouds straight to stand polygons and raster layers | Single-pass canopy height and class fractions in separate scans |
| [Sentinel-5P NO2 composites and MODIS bow-tie overlap](#7-sentinel-5p-no2-composites-and-modis-bow-tie-overlap--python-and-cli-on-h3) | Python & CLI | H3 | Equal-stride hexagons joining Level-2 swaths straight to downwind emission inventories | `EvictionKey::Scanline` with 4-corner footprint polygons, `qa_min`, `OverlapRule`, and UTC daily composites |

Without a shared spatial index, the raster examples need a GIS overlay: reprojecting rasters, clipping
polygons, rasterizing geometries and managing gigabytes of scratch files. With dggs_stream, the
raster becomes a table of cells and the rest is a join.

## 1. Canopy around each home — DuckDB on H3 (continued)

**The question**: *How much tree canopy lies within 100 m of each home in the low-income, densely
populated tracts?*

**Data**: the NLCD land cover raster and census tracts from the README's
[worked example](../README.md#raster-meets-table-a-worked-example), plus building footprints from
Overture Maps. Step 5 reuses the `census_tracts_h3` table from that example's step 2.

A tract average hides differences from street to street. With building footprints from Overture
Maps, the question becomes *how much tree canopy lies within 100 m of each home?* Each home gets
a 100 m circle filled with small hexagons (about 20 m across, a third of an NLCD pixel), roughly
a hundred per home, and is scored on those rather than on its tract's average.

![Two stacked panels of the README's made-up city. Step 4: 30 m pixels under resolution-12 hexagons a third of their size, shaded by forest share from overlay; only 16 of 56 hexagons hold a pixel center, so center assignment would drop the rest. Steps 5–7: a home's 100 m buffer filled with the 102 resolution-12 hexagons whose centers lie inside it; the mean of their forest shares, 0.20, is the canopy near that home.](../assets/example_h3_canopy.svg)

```sql
-- Overture is read straight from S3: INSTALL httpfs; LOAD httpfs; SET s3_region = 'us-west-2';

-- 4. Forest share of every resolution-12 hexagon (about 307 m², a third of an NLCD pixel).
--    transfer := 'overlay' splits each pixel across the hexagons it overlaps, so every
--    hexagon gets the exact share of its area in each class, even with no pixel center
--    inside it. In the long layout each class in a hexagon is its own row; summing over
--    all of them keeps hexagons with no forest (0).
CREATE TABLE forest_h3 AS
SELECT h3_index,
       sum(CASE WHEN category IN (41, 42, 43)     -- deciduous, evergreen, mixed forest
                THEN fraction ELSE 0 END) AS forest_share
FROM raster_to_cells(
    'nlcd_landcover_2021.tif', resolution := 12, kind := 'categorical', format := 'long',
    transfer := 'overlay',
    bbox := '-90.32,38.53,-90.12,38.77'          -- the city's bounding box
)
GROUP BY h3_index;

-- 5. Homes in the low-income, dense tracts, from Overture's buildings theme
CREATE TABLE homes AS
SELECT b.id, t.tract_name, b.geometry
FROM read_parquet(
    's3://overturemaps-us-west-2/release/<release>/theme=buildings/type=building/*',
    hive_partitioning = true) AS b
JOIN ST_Read('census_tracts.geojson') AS t
  ON ST_Contains(t.geom, ST_Centroid(b.geometry))
WHERE t.tract_name IN (SELECT tract_name FROM census_tracts_h3
                       WHERE median_income < 45000 AND pop_density_per_sqkm > 3000)
  AND b.subtype = 'residential'                   -- many buildings have no subtype yet
  AND b.bbox.xmin > -90.32 AND b.bbox.xmax < -90.12
  AND b.bbox.ymin >  38.53 AND b.bbox.ymax <  38.77;

-- 6. Each home's neighborhood: buffer 100 m in meters (EPSG:5070), back to lon/lat, then
--    every resolution-12 hexagon whose center is inside the buffer. 'contains_centroid'
--    (the default) lets edge hexagons fall in or out, so the errors roughly cancel;
--    'covers' would keep every hexagon the buffer touches and overshoot 100 m.
CREATE TABLE home_hexes AS
SELECT id, tract_name,
       unnest(h3_polygon_to_cells(ST_AsWKB(ST_Transform(
           ST_Buffer(ST_Transform(geometry, 'EPSG:4326', 'EPSG:5070', always_xy := true), 100),
           'EPSG:5070', 'EPSG:4326', always_xy := true)), 12, 'contains_centroid')) AS h3_index
FROM homes;

-- 7. Canopy near each home, then per tract. With overlay every hexagon over the raster
--    has a row, so the inner join loses nothing inside the city.
WITH per_home AS (
    SELECT h.id, h.tract_name, avg(f.forest_share) AS canopy_near_home
    FROM home_hexes AS h
    JOIN forest_h3 AS f USING (h3_index)
    GROUP BY h.id, h.tract_name
)
SELECT tract_name,
       count(*)                                           AS homes,
       round(avg(canopy_near_home), 3)                    AS avg_canopy_near_home,
       round(avg((canopy_near_home < 0.10)::INTEGER), 2)  AS share_of_homes_under_10pct
FROM per_home
GROUP BY tract_name
ORDER BY avg_canopy_near_home;
```

Hexagons this much smaller than the pixels only work because of the transfer mode. Assigning
pixels by their centers would leave two of every three hexagons empty; `overlay` gives each one
its exact share of every land cover class. Neighboring H3 hexagons are almost the same size, so
the plain averages in step 7 are effectively area-weighted.

For a more direct measure, NLCD's [Tree Canopy Cover](https://www.mrlc.gov/data) product gives
the percentage of canopy in each pixel: scan it with `raster_to_cells` and use `mean` in place of
`forest_share`.

## 2. Wetland loss inside vs. outside protected areas — Polars on A5

**The question**: *How much wetland did coastal Louisiana lose between 2001 and 2021, and did
strictly protected land lose less?*

**Data**: two 30-meter NLCD land cover rasters (2001 and 2021) and the PAD-US protected areas
database.

**Why A5**: every A5 cell at a resolution has the same area. A cell straddling a protected-area
boundary goes wholly to one side, by its center, and because every cell is the same size those
whole-cell assignments don't favor either side the way small and large H3 cells would (H3 cell
area varies by location). Per-cell results are comparable for the same reason: a map of wetland
lost per cell is a density map. The areas themselves come from pixel counts: NLCD is in an
equal-area projection (EPSG:5070), so every pixel covers exactly 900 m².

**Why categorical overlay**: with the default center assignment, a pixel on a cell's edge counts
wholly for one cell, so each cell's wetland area is off by up to a ring of pixels. With
`transfer="overlay"`, a pixel 40% inside a cell adds 0.4 of a pixel to that cell's count, so
every cell's wetland area is exact. At about 140 pixels per cell, `transfer="auto"` would pick
overlay too.

![Three panels drawn to scale, 30 m pixels under equal-area pentagonal cells of 0.127 km², about 141 pixels each (a Cairo tiling standing in for A5's pentagons). Left: wetland in 2001, with each cell's wetland area in km², edge pixels counted by the share inside. Middle: wetland kept and lost by 2021, with each cell's lost area as a share of its 0.127 km², a fair density map because every cell has the same area. Right: cells whose center lies inside a protected area are grouped apart from the rest; in this made-up landscape, protected cells lose 3% of their wetland and the rest 36%.](../assets/example_a5_wetland.svg)

```python
# pip install "./crates/dggs-stream-python[polars]" geopandas
import geopandas as gpd
import polars as pl
import dggs_stream
import shapely

RES = 14                                        # A5 cells of about 0.127 km² (~140 NLCD pixels)
CELL_KM2 = 510_065_622 / (60 * 4 ** (RES - 1))  # equal area: Earth's area / number of cells
PIXEL_KM2 = 900 / 1e6                           # every NLCD pixel (30 m x 30 m, EPSG:5070)
BBOX = (-93.9, 28.9, -88.8, 30.6)               # coastal Louisiana, lon/lat

# 1. Wetland area in every A5 cell, one lazy scan per year. With overlay, `count` is the
#    wetland area of the cell in pixels, fractions of edge pixels included, so times 900 m²
#    it is the area itself. It stays exact for cells cut by the raster or bbox edge (there,
#    `fraction` is a share of the area observed, not of the whole cell).
def wetland_area(path, year):
    return (
        dggs_stream.scan_raster(
            path, RES, grid="a5", categorical=True, format="long",
            transfer="overlay",               # split edge pixels between cells by area
            remap={90: 1, 95: 1, "else": 0},  # woody + emergent wetland -> 1, everything else -> 0
            bbox=BBOX, columns=["a5_index", "category", "count"],
        )
        .filter(pl.col("category") == 1)
        .select("a5_index", (pl.col("count") * PIXEL_KM2).alias(f"wet_{year}_km2"))
    )

wetland = (
    wetland_area("nlcd_2001_land_cover.tif", 2001)
    .join(wetland_area("nlcd_2021_land_cover.tif", 2021),
          on="a5_index", how="full", coalesce=True)
    .with_columns(pl.col("wet_2001_km2", "wet_2021_km2").fill_null(0.0))  # no wetland = no row
)

# 2. Polyfill strictly protected areas (GAP status 1 and 2) into the same A5 cells.
#    The default containment, 'contains_centroid', gives a cell to a polygon only if the cell's
#    center is inside it; unique() drops cells shared by overlapping designations.
padus = gpd.read_file(
    "PADUS4_1Geodatabase.gdb", layer="PADUS4_1Fee",
    bbox=gpd.GeoSeries([shapely.box(*BBOX)], crs=4326),
).to_crs(4326)
padus = padus[padus["GAP_Sts"].isin(["1", "2"])]
protected = pl.DataFrame(
    {"a5_index": [c for g in padus.geometry
                  for c in dggs_stream.polygon_to_cells(g.wkb, RES, grid="a5") or []]},
    schema={"a5_index": pl.UInt64},
).unique().with_columns(protected=pl.lit(True))

# 3. Wetland area and loss, inside vs. outside protected land
result = (
    wetland.join(protected.lazy(), on="a5_index", how="left")
    .with_columns(pl.col("protected").fill_null(False))
    .group_by("protected")
    .agg(
        pl.col("wet_2001_km2").sum().alias("wetland_2001_km2"),
        pl.col("wet_2021_km2").sum().alias("wetland_2021_km2"),
    )
    .with_columns(
        lost_km2=pl.col("wetland_2001_km2") - pl.col("wetland_2021_km2"),
        lost_pct=(1 - pl.col("wetland_2021_km2") / pl.col("wetland_2001_km2")) * 100,
    )
    .collect()
)
```

In Polars, both rasters are `LazyFrame`s, read only when `.collect()` runs, so the two-year
comparison is just a join and a `group_by`. Drop the `remap` and `pivot` on `category` to get a
full from→to change matrix in km². `columns=` is pushed into the scan, and `bbox` limits how much
of the raster is read. For a map, `(wet_2001_km2 - wet_2021_km2) / CELL_KM2` is the share of each
cell's ground that stopped being wetland; it compares fairly across cells only because they all
have the same area. Pixel counts are areas here only because every NLCD pixel covers the same
900 m². On a continuous lon/lat raster, whose pixels shrink toward the poles,
`ground_area=True` weights by true m² instead ([example 5](#5-land-temperature-by-latitude-band-and-by-city--cli-on-healpix));
categorical scans are weighted by pixel. See the
[Python scan parameters](engines/python-polars.md#scan-parameters).

## 3. Flooded area at parcels and roads — DuckDB on H3

**The question**: *In a 100-year flood in Houston, which parcels take on more than 30 cm of water,
how much of their ground is under water, and how many kilometers of road become impassable?*

**Data**: a 100-year flood depth GeoTIFF (3 m pixels in a projected CRS, depth in meters, NoData
where the ground stays dry), a county parcel GeoParquet file, and Overture Maps road segments read
directly from S3.

**Why H3**: resolution-11 hexagons (about 2,150 m²) are roughly parcel-sized, and H3 is the grid
other datasets you might join later are most likely to be indexed on already.

**Why `transfer := 'auto'`**: a hexagon holds about 240 of these 3 m pixels, so `auto` picks
weighted `overlay`. Each hexagon then gets every pixel it overlaps, split at its edges by area:
`count` becomes the wet area in pixels, exact to a fraction of a pixel, and `max` sees a deep
pixel even when its center lies in the next hexagon. Because dry ground is NoData, `count × 9 m²`
is the flooded area of each hexagon. Fed a 30 m flood model, the same call would still pick
`overlay` (about 2.4 pixels per hexagon), and at resolution 13, with cells finer than the
pixels, `interpolate`.

![Three panels drawn to scale, 3 m flood pixels under resolution-11 hexagons of about 2,150 m². Left: hexagons whose deepest water reaches 0.3 m are kept; one is kept only because overlay counts edge pixels centered in the next hexagon, where its water reaches 0.345 m against 0.297 m by centers alone. Middle: three parcels, polyfilled with covers, join the kept hexagons on h3_index, and each takes the deepest 90th-percentile depth among them; a 240 m² parcel smaller than a hexagon still gets cells. Right: roads are intersected with the kept hexagons, giving 78 m of an arterial and 66 m of a residential street impassable; since hexagons don't overlap, no length counts twice.](../assets/example_h3_flood.svg)

```sql
INSTALL spatial; LOAD spatial;
INSTALL httpfs;  LOAD httpfs;
SET s3_region = 'us-west-2';

-- 1. Flood depth into H3 resolution-11 hexagons. WHERE runs after aggregation,
--    so bbox is what keeps the scan to the city.
CREATE TABLE flood_h3 AS
SELECT h3_index, max AS max_depth_m, p90 AS p90_depth_m,
       count * 9 AS flooded_m2,         -- overlapped wet area in 3 m x 3 m pixels
       geom
FROM raster_to_cells(
    'flood_depth_100yr.tif', resolution := 11,  -- grid := 'h3' and kind := 'continuous' by default
    transfer := 'auto',                 -- ~240 pixels per hexagon: area-weighted overlay
    quantiles := 'p90',                 -- streaming 90th percentile per hexagon
    geom := true,                       -- native GEOMETRY column for the road join
    bbox := '-95.80,29.52,-95.01,30.11'
)
WHERE max >= 0.3;                       -- ~30 cm: enough to stall or float a car

-- 2. Parcels from GeoParquet. 'covers' keeps parcels smaller than a hexagon.
CREATE TABLE parcels_h3 AS
SELECT parcel_id, land_use, assessed_value,
       unnest(h3_polygon_to_cells(ST_AsWKB(geometry), 11, 'covers')) AS h3_index
FROM read_parquet('harris_county_parcels.parquet');

-- 3. Road segments straight from Overture's public S3 bucket. The test keeps every road whose
--    bbox overlaps the city's, including roads that cross its edge (step 4b counts only their
--    pieces inside flooded hexagons), and lets DuckDB skip row groups outside the city.
CREATE TABLE roads AS
SELECT id, class, geometry
FROM read_parquet(
    's3://overturemaps-us-west-2/release/<release>/theme=transportation/type=segment/*',
    hive_partitioning = true)
WHERE subtype = 'road'
  AND bbox.xmax > -95.80 AND bbox.xmin < -95.01
  AND bbox.ymax >  29.52 AND bbox.ymin <  30.11;

-- 4a. Flooded parcels: an integer hash join on the shared H3 index. A parcel can span several
--     hexagons and a hexagon several parcels, so depth is summarized per parcel, and flooded
--     ground per land use from distinct hexagons, so no hexagon counts twice in one land use.
WITH parcel_flood AS (
    SELECT p.parcel_id, p.land_use, p.assessed_value, f.h3_index, f.p90_depth_m, f.flooded_m2
    FROM parcels_h3 AS p
    JOIN flood_h3 AS f USING (h3_index)
),
parcel_depth AS (
    SELECT parcel_id,
           any_value(land_use)       AS land_use,
           any_value(assessed_value) AS assessed_value,
           max(p90_depth_m)          AS depth_m
    FROM parcel_flood
    GROUP BY parcel_id
),
land_use_ground AS (
    SELECT land_use, sum(flooded_m2) AS flooded_m2
    FROM (SELECT DISTINCT land_use, h3_index, flooded_m2 FROM parcel_flood)
    GROUP BY land_use
)
SELECT d.land_use,
       count(*)                                  AS parcels_flooded,
       round(avg(d.depth_m), 2)                  AS avg_depth_m,
       round(any_value(g.flooded_m2) / 1e6, 2)   AS flooded_km2,
       sum(d.assessed_value)                     AS value_at_risk
FROM parcel_depth AS d
JOIN land_use_ground AS g USING (land_use)
GROUP BY d.land_use
ORDER BY value_at_risk DESC;

-- 4b. Impassable road length: roads are lines, so join on shape. Hexagons don't overlap,
--     so summing each road's piece inside each hexagon counts no length twice.
SELECT r.class,
       round(sum(ST_Length_Spheroid(ST_FlipCoordinates(
           ST_Intersection(r.geometry, f.geom)))) / 1000, 1) AS km_impassable
FROM roads AS r
JOIN flood_h3 AS f ON ST_Intersects(r.geometry, f.geom)
GROUP BY r.class
ORDER BY km_impassable DESC;
```

DuckDB's advantage is reach: one session reads a local GeoTIFF, a GeoParquet file and a remote
dataset on S3, and joins them with a hash join where polygons can be polyfilled and a spatial join
where lines can't. The same SQL runs from the DuckDB CLI or from Python, Node.js and R. DuckDB
also exposes every engine option, including quantiles, compaction and memory budgets. Unlike
SedonaDB, `WHERE` filters apply after aggregation, so narrow the scan with `bbox := '...'`.
`flooded_km2` is the flooded ground in the hexagons that a land use's parcels touch (parcels were
polyfilled with `'covers'`), each hexagon counted once per land use. It measures exposure around
those parcels, not ground inside them, and a hexagon touching parcels of two land uses counts for
both, so the column does not add up to the city's flooded area.
To keep only hexagons that are mostly under water, add `valid_coverage_threshold := 0.5`: dry
NoData pixels count against a hexagon's coverage, so the filter keeps hexagons at least half
flooded.

## 4. Snowpack per sub-basin, rolled up to the basin — SedonaDB on S2

**The question**: *On April 1, how much snow water does each sub-basin of the Colorado Headwaters
hold, and how much does the basin hold as a whole?*

**Data**: SNODAS daily snow water equivalent (1 km, millimetres, as GeoTIFF) and the USGS
Watershed Boundary Dataset's HUC8 sub-basins.

**Why S2**: an S2 cell's four children tile it exactly (H3's children don't), so fine cells roll up
to coarse cells with no gaps or overlaps. Each cell is also given to exactly one sub-basin, so
sub-basins add up to the basin.

**Why `transfer="overlay"`**: a level-13 cell holds only about two SNODAS pixels (30 arc-seconds,
about 0.66 km² here). With center assignment that is one, two or three whole pixels depending on
where the centers fall, and a pixel on the edge counts wholly for one side. Overlay splits every
edge pixel by area, so each cell's `mean` is the true area-weighted mean and its `count` the
overlapped area in pixels. Because S2 children tile their parent and each pixel's shares add up
to the whole pixel, the level-9 roll-up in step 4 is the same weighted mean a direct level-9
overlay would give. (`transfer="auto"` picks overlay here too; it is spelled out because the
roll-up depends on it.)

![Three panels. Left: level-13 cells touching the basin's box are scanned; level-9 parents wholly inside the box have all 256 children, so their mean equals a direct level-9 overlay, while parents cut by the box are left out. Middle: each level-13 cell joins the one sub-basin holding its center, so the sub-basins' cell counts add up to the basin's. Right: cells whose minimum snow water is above zero are all snow and give a lower bound on snow cover; cells whose maximum is above zero include every snowy pixel and give an upper bound.](../assets/example_s2_snowpack.svg)

```python
# Build the bindings: cd crates/dggs-stream-sedona/python && maturin develop --release
# pip install "sedonadb==0.5.0" geoarrow-pyarrow pandas pyogrio pyproj geopandas
import geopandas as gpd
import sedonadb
import shapely
import dggs_stream_sedona
from dggs_stream_sedona import RasterTable

sd = sedonadb.connect()
sd.register(dggs_stream_sedona.scalar_functions())

# HUC8 sub-basins of the Colorado Headwaters basin (HUC6 140100)
huc8_path = "wbd_huc8_140100.geojson"
basin_box = shapely.box(*gpd.read_file(huc8_path).to_crs(4326).total_bounds).wkt

# 1. Snow water equivalent on S2 level-13 cells (~1.3 km²), scanned lazily by each query;
#    edge pixels are split between cells by area
sd.create_data_frame(
    RasterTable.continuous("snodas_swe_20260401.tif", 13, grid="s2", nodata=-9999,
                           transfer="overlay")
).to_view("swe_s2")
sd.read_pyogrio(huc8_path).to_view("huc8")

# 2. A filter against a fixed shape limits the scan to the tiles near the basin;
#    the rest of the CONUS raster is never aggregated
sd.sql(f"""
    SELECT s2_index, mean AS swe_mm, min AS min_swe_mm, max AS max_swe_mm, count, wkb
    FROM swe_s2
    WHERE ST_Intersects(wkb, ST_SetSRID(ST_GeomFromWKT('{basin_box}'), 4326))
""").to_view("swe_cells")

# 3. Each cell goes to the one sub-basin that holds its center. GROUPING SETS gives one row per
#    sub-basin plus one per basin (HUC6 = the first six digits of HUC8), with no grand total.
#    A cell's mean can't say how many of its pixels have snow, so snow cover is bracketed:
#    pixels in cells whose minimum SWE is above 0 are all snow-covered (a lower bound), and
#    pixels in cells whose maximum is above 0 include every snow-covered pixel (an upper bound).
by_basin = sd.sql("""
    WITH cells AS (
        SELECT h.huc8, c.swe_mm, c.min_swe_mm, c.max_swe_mm, c.count
        FROM swe_cells AS c
        JOIN huc8 AS h ON ST_Contains(h.wkb_geometry, ST_Centroid(c.wkb))
    )
    SELECT
        substr(huc8, 1, 6)                                   AS huc6,
        huc8,                                                -- NULL on the basin row
        round(sum(swe_mm * count) / sum(count), 1)           AS mean_swe_mm,
        round(sum(CASE WHEN min_swe_mm > 0 THEN count ELSE 0 END) / sum(count), 2)
                                                             AS snow_share_at_least,
        round(sum(CASE WHEN max_swe_mm > 0 THEN count ELSE 0 END) / sum(count), 2)
                                                             AS snow_share_at_most
    FROM cells
    GROUP BY GROUPING SETS ((substr(huc8, 1, 6), huc8), (substr(huc8, 1, 6)))
    ORDER BY huc6, huc8 NULLS FIRST
""").to_pandas()

# 4. Level-9 parents (~320 km²) are exact unions of their level-13 children. Step 2 kept every
#    child that touches the box, so a parent lying wholly inside the box has all its children
#    here, and its area-weighted mean equals a direct level-9 overlay scan (to overlay's 1/64-pixel
#    edge tolerance). Parents cut by the box's
#    edge would be missing children, so they are left out. Tile the rest for a web map.
dggs_stream_sedona.write_pmtiles(sd.sql(f"""
    SELECT s2_cell_to_parent(s2_index, 9) AS s2_index,
           sum(swe_mm * count) / sum(count) AS mean_swe_mm
    FROM swe_cells
    WHERE ST_Within(s2_to_wkb(s2_cell_to_parent(s2_index, 9)),
                    ST_SetSRID(ST_GeomFromWKT('{basin_box}'), 4326))
    GROUP BY 1
"""), "swe_s2_level9.pmtiles")
```

SedonaDB is a spatial engine, so the sub-basins don't need polyfilling: the join matches cell
shapes to basin shapes directly. It's also the only one of the three engines where a spatial
condition skips raster: `ST_Intersects(wkb, <constant shape>)` limits the scan to the tiles near
that shape, and `count >= n` or `mean >= x` drop cells inside the scan rather than after it.
S2 cells aren't equal-area and SNODAS pixels shrink with latitude, so this example reports
pixel-weighted means and shares, not totals. For the volume of water itself, scan the same file in
DuckDB or Python with `ground_area=True, transfer="overlay"`: SNODAS is a north-up lon/lat
raster, so each cell's `area_weighted_sum` is its SWE integrated over true ground area, in
mm × m², and `area_weighted_sum / 1e12` is km³ of water. To check SNODAS against SNOTEL station
readings, go the other way: `transfer="interpolate"` at a level far finer than the pixels (level
16, about 0.02 km², with a small `bbox`) gives a bilinear SWE at each station's cell, as
[example 5](#5-land-temperature-by-latitude-band-and-by-city--cli-on-healpix) does for cities.
To join on cell ids instead, as DuckDB and Polars do, see [DataFusion &
SedonaDB](engines/datafusion.md#from-sedonadbs-python-api).

## 5. Land temperature by latitude band and by city — CLI on HEALPix

**The question**: *How does average land temperature change from pole to pole, how much land
lies in each latitude band, and what is the mean temperature at each Alpine city?*

**Data**: WorldClim 2.1 annual mean temperature (BIO1), a 10-arc-minute global GeoTIFF in
lon/lat (EPSG:4326), with NoData over the ocean, and Natural Earth's populated places.

**Why HEALPix**: every cell has the same area, and the cells sit in rings of constant latitude, so
cells group cleanly into latitude bands. HEALPix also puts the poles on cell corners, so no cell
encloses one and the ground-area overlay below covers the whole globe.

**Why ground-area overlay**: a lon/lat raster's pixels shrink toward the poles: a 10′ pixel covers
about 342 km² at the equator and 171 km² at 60°. Averaging pixels over-weights high latitudes,
and on a coastline a cell is only partly land. `--ground-area --transfer overlay` clips every
pixel against every cell and weights each piece by its area on the WGS84 ellipsoid, so each cell
reports `retained_area_m2`, the true area of its land, and `area_weighted_sum`, temperature ×
m². Summed over a band, they give the band's land area and its area-weighted mean temperature
exactly, coastal cells included.

**Why `-r auto`**: it picks the resolution whose cells are closest in area to a pixel at the
raster's center: depth 8 here (786,432 cells of about 649 km²), without looking up either
number.

![Three panels. Left: HEALPix at depth 2 drawn exactly, every cell the same area and arranged in rings of constant latitude, shaded by latitude band. Middle: a coastal cell that is 80% land over land and NoData ocean pixels, so its retained area is about 522 of its 649 km². Right: cells at depth 11, 24 per 10-arc-minute pixel, valued by nearest, where every cell in a pixel shares one value, and by bicubic, which varies smoothly; a city just inside a pixel edge reads 10.0 °C nearest and 8.5 °C bicubic.](../assets/example_healpix_temperature.svg)

```bash
# 1. Ground-area overlay on HEALPix, at the depth that matches the pixel size.
#    stderr reports: dggs-stream: -r auto selected HEALPix resolution 8
dggs-stream-cli jsonl wc2.1_10m_bio_1.tif --grid healpix -r auto \
    --ground-area --transfer overlay \
    --columns healpix_index,retained_area_m2,area_weighted_sum > bio1_healpix.jsonl

# 2. The same raster as a web map: one PMTiles archive, zooming from depth 4 to depth 8
dggs-stream-cli pmtiles wc2.1_10m_bio_1.tif --grid healpix -r 4,5,6,7,8 -o bio1_healpix.pmtiles

# 3. Summarize by 10° band in DuckDB; healpix_to_lat comes from the dggs_stream extension.
#    (Installed from a custom repository? Use LOAD dggs_stream FROM <repository> instead.)
duckdb -c "
LOAD dggs_stream;
SELECT floor(healpix_to_lat(healpix_index) / 10) * 10           AS band_south_deg,
       round(sum(retained_area_m2) / 1e6)                       AS land_km2,
       round(sum(area_weighted_sum) / sum(retained_area_m2), 1) AS mean_temp_c
FROM read_json('bio1_healpix.jsonl')
GROUP BY ALL
ORDER BY band_south_deg DESC"

# 4. City-scale cells over the Alps: the third depth finer than a pixel (depth 11, about
#    10 km², 1/24 of a pixel here; `auto` is depth 8, just over a pixel). Too fine for center assignment, so interpolate, once per kernel.
for kernel in nearest bicubic; do
  dggs-stream-cli jsonl wc2.1_10m_bio_1.tif --grid healpix -r auto+3 --bbox 5,43,17,49 \
      --transfer interpolate --interpolation $kernel \
      --columns healpix_index,mean > bio1_alps_$kernel.jsonl
done

# 5. Each city's cell, looked up in both
duckdb -c "
INSTALL spatial; LOAD spatial; LOAD dggs_stream;
WITH cities AS (
    SELECT NAME AS city, healpix_lonlat_to_cell(LONGITUDE, LATITUDE, 11) AS healpix_index
    FROM ST_Read('ne_10m_populated_places.shp')
    WHERE LONGITUDE BETWEEN 5 AND 17 AND LATITUDE BETWEEN 43 AND 49
)
SELECT city,
       round(n.mean, 1)          AS nearest_c,
       round(b.mean, 1)          AS bicubic_c,
       round(b.mean - n.mean, 1) AS difference
FROM cities
LEFT JOIN read_json('bio1_alps_nearest.jsonl') AS n USING (healpix_index)
LEFT JOIN read_json('bio1_alps_bicubic.jsonl') AS b USING (healpix_index)
WHERE n.mean IS NOT NULL OR b.mean IS NOT NULL
ORDER BY abs(b.mean - n.mean) DESC NULLS FIRST"
```

The CLI's advantage is that it needs nothing else installed: one executable (also put on `PATH`
by the Python wheel) that suits shell scripts, cron jobs and CI. It writes GeoParquet or PMTiles
directly, or streams NDJSON to stdout (`dggs-stream-cli jsonl ... | jq`); ground-area scans
stream as `jsonl` or `ipc`. It has no SQL of its own, so the band summary runs in whatever reads
its output next. See the [CLI deep dive](engines/cli.md).

Both columns are additive: a band's land area is the sum of its cells' `retained_area_m2`, and
its mean temperature is the summed integral over the summed area, so cells cut by the coastline
count only for their land. A plain scan (`dggs-stream-cli parquet ... -r 8`) would weight every
pixel the same, and counting cells × 649 km² would count coastal cells in full. Each cell's
centroid latitude lies within a fraction of a cell (about 0.2°) of its ring's, which is plenty for
10° bands; a cell straddling a band's edge counts wholly in one band.

**Why interpolate for the cities**: a 10′ pixel is about 13 × 18 km at the Alps' latitude, far
larger than a city's cell at depth 11. With center assignment, about 23 of every 24 depth-11
cells would hold no pixel center and be missing, cities included. `interpolate` gives every cell
whose center lies on the raster one value, read at that center:

- `nearest` returns the value of the pixel holding the center, so the two dozen cells in a pixel
  share one value and a city near a pixel edge takes whichever side its center falls on. It is
  the only kernel for categorical rasters.
- `bicubic` fits a smooth surface through the 4 × 4 surrounding pixels, so the value changes
  continuously from cell to cell, and the `difference` column shows how much the nearest pixel
  was off. Its catch is overshoot next to sharp steps, such as a ridge between two valleys.
- `bilinear`, the default and what `--transfer auto` picks here, never overshoots;
  `lanczos` is the sharpest and rings most.

On the coast, ocean pixels are NoData: `bilinear` leaves them out and renormalizes the rest, and
`bicubic` and `lanczos` fall back to `bilinear` when any tap is NoData, so a harbour city still
gets a value. `nearest` has no such fallback: a city whose cell center falls on an ocean pixel
gets no `nearest` row, so step 5 uses outer joins, keeps such cities with an empty `nearest_c`,
and lists them first. Interpolation smooths between pixels but adds no detail finer than them. A valley
city still gets the average of its 18 km neighborhood, mountains included; for that you need a
finer raster or a lapse-rate correction from a DEM.

---

## 6. Canopy height and forest structure from airborne LiDAR — Python and CLI on H3

**The question**: *Across a multi-gigabyte airborne LiDAR survey, which forest stands hold the tallest
canopy (95th-percentile height above bare earth), what share of each cell is bare ground vs.
vegetation vs. buildings, and how do we preview an area without downloading the whole point cloud?*

**Data**: a [Cloud-Optimized Point Cloud](https://copc.io/) (`.copc.laz`, either on local disk or
over `https://` / `s3://`, e.g. USGS 3DEP, or the repository's bundled synthetic fixture
`crates/dggs-stream-python/tests/data/sample_forest.copc.laz`), joined to forest stand polygons.

**How the scan works**

The COPC header points to an octree hierarchy. `copc_info` reads the metadata and hierarchy
without downloading point payloads. The scan uses `bbox`, `target_spacing` and `max_depth`
to skip unnecessary pages and nodes. When the projection provides certified bounds, the
reader processes nodes from north to south. It can release a cell once its southern edge
lies north of all unread nodes.

**How to interpret canopy height**

In one pass, `mode="canopy"` tracks ground returns (class 2 by default), canopy returns,
`point_count` and `first_return_count`. It computes `max(0, canopy_top - ground_mean)`.
The default canopy sample excludes noise classes 7 and 18. The scan also skips withheld points.

Setting `canopy_quantile=0.95` estimates the 95th percentile to reduce the influence of
isolated high returns. In sparsely sampled cells the percentile can still reach the maximum.
The sketch uses the file minimum Z as its origin. Elevation columns retain the file’s vertical
datum, and a constant shift in that datum cancels out of canopy height.

```python
# Runnable standalone version:
#   PYTHONPATH=crates/dggs-stream-python/python python3 examples/streaming/copc_canopy_height.py
import dggs_stream
import polars as pl
import shapely

COPC_PATH = "crates/dggs-stream-python/tests/data/sample_forest.copc.laz"
RES = 7

# 1. Inspect header, octree depth, horizontal CRS, and vertical datum without reading points.
info = dggs_stream.copc_info(COPC_PATH)
print(
    f"LAS {info['version']} COPC={info['is_copc']} pts={info['point_count']:,} "
    f"nodes={info['hierarchy_nodes']} EPSG:{info['epsg']} vertical={info['vertical_crs']!r}"
)

# 2. Coarse LOD preview: stop traversing once nominal point spacing meets 500 m (or e.g. 2 m
#    on dense 3DEP surveys), touching only coarse octree levels.
preview = dggs_stream.scan_copc(COPC_PATH, RES, mode="z", target_spacing=500.0)
print(f"LOD preview: {preview.num_rows} cells from {preview.schema.metadata[b'nodes_read'].decode()} nodes")

# 3. Single-pass Canopy Height Model (CHM) streamed north-to-south with early cell eviction.
chm_batches = []
with dggs_stream.scan_copc(
    COPC_PATH,
    RES,
    mode="canopy",
    canopy_quantile=0.95,
    stream=True,
) as reader:
    for batch in reader:
        if batch.num_rows > 0:
            chm_batches.append(pl.from_arrow(batch))
    stats = reader.stats

chm = pl.concat(chm_batches)
print(f"evicting={stats['evicting']} peak_cells={stats['peak_cells']}/{chm.height}")

# 4. Categorical ASPRS classification mix on the same cells, then join to stand polygons.
classes = pl.from_arrow(
    dggs_stream.scan_copc(
        COPC_PATH,
        RES,
        mode="classification",
        columns=["h3_index", "majority_class", "majority_fraction"],
    )
)
stand = shapely.box(-123.0, 37.95, -122.80, 38.80)
stand_cells = dggs_stream.h3_polygon_to_cells(shapely.to_wkb(stand), RES)

forest_summary = (
    chm.filter(pl.col("h3_index").is_in(stand_cells))
    .join(classes, on="h3_index", how="left")
    .select(
        "h3_index",
        "point_count",
        "first_return_count",
        "ground_mean",
        "canopy_top",
        "canopy_height",
        "majority_class",
        "majority_fraction",
    )
    .sort("canopy_height", descending=True)
)
print(forest_summary)
```

The CLI exposes the exact same octree planner and filters without Python:

```bash
# 1. Inspect COPC header + octree hierarchy as JSON (header range requests only)
dggs-stream-cli copc forest.copc.laz --info

# 2. Stream single-pass 95th-percentile canopy height inside an AOI as Arrow IPC or JSONL
dggs-stream-cli copc forest.copc.laz -r 9 \
    --bbox -123.0,37.95,-122.80,38.80 \
    --mode canopy --canopy-quantile 0.95 \
    --target-spacing 2.0 --format ipc -o canopy_h3.dggs

# 3. ASPRS land-cover breakdown (categorical majority + histogram per cell)
dggs-stream-cli copc forest.copc.laz -r 9 --mode classification -o classes_h3.jsonl
```

On the bundled 30-point multi-depth fixture (`examples/streaming/copc_canopy_height.py`), `copc_info`
reads 1,555 of 2,220 bytes across 10 range requests (`EPSG:32610`, vertical datum `NAVD88 height`,
`bounds_certified=True`), `target_spacing=500.0` decodes 3 of 5 octree nodes, and the full
single-pass `mode="canopy"` scan emits all 5 H3 resolution-7 cells with `peak_cells=2/5` open at
once (`evicting=True`). Plain `.las` and standard `.laz` files work through the same API and CLI
via a sequential fallback (`evicting=False`).

---

## 7. Sentinel-5P NO2 composites and MODIS bow-tie overlap — Python and CLI on H3

**The question**: *Across two polar-crossing TROPOMI / Sentinel-5P orbits (ascending over Europe to
88°N, turning over the Arctic, and descending across the ±180° antimeridian), what is the daily
area-weighted NO2 column per H3 cell after filtering low-quality (`qa_value < 0.75`) pixels — and
how do MODIS/VIIRS bow-tie sweeps resolve overlap at high view zenith angles?*

**Why `EvictionKey::Scanline` instead of `Latitude`**: a satellite orbit turns across the poles, so
latitude climbs and falls within a single granule. Keying by latitude would hold every cell until
the granule ended (or fail on the descending leg). `SwathScanlineSource` partitions granules into
scanline blocks, bounds each block on the 3D unit sphere (safe at the poles and ±180°), and keys
each cell by the negated index of the last block whose 3D box can touch the cell's bounding sphere
inside that UTC composite bin. Cells complete and evict mid-orbit once later scanlines move away.

**Why 4-corner footprints and `OverlapRule`**: Sentinel-5P pixels span several kilometres with
explicit corner quads (`lon_bounds`, `lat_bounds`, shape `(along, across, 4)`). `footprint="polygon"`
unwraps each quad continuously across ±180° and clips it against DGGS cells via `polygon_shares`,
weighting either by spherical area (`footprint_weight="area"`) or normalized fraction
(`"fraction"`). When detector sweeps overlap in MODIS/VIIRS granules (`detector_rows=10` or `16`)
or between orbits, `overlap_rule` selects `"average"` (combine all), `"first"` (lowest
`(granule_id, scan_index)` wins), or `"cutline"` (smallest `view_zenith` / closest-to-nadir wins).

```python
# Runnable standalone version:
#   PYTHONPATH=crates/dggs-stream-python/python python3 examples/streaming/swath_sentinel5p_no2.py
import dggs_stream

# 1. Stream two polar-crossing Sentinel-5P orbits into daily H3 composites with qa_min=0.75.
with dggs_stream.swath_to_cells(
    [orbit_day1, orbit_day2],
    5,
    grid="h3",
    footprint="polygon",
    footprint_weight="area",
    qa_min=0.75,
    composite="daily",
    block_scanlines=16,
    stream=True,
) as reader:
    daily = reader.read_all()
    stats = reader.stats  # stats["eviction_key"] == "scanline", stats["evicting"] is True

# 2. MODIS/VIIRS bow-tie overlap resolution across 16-detector sweeps:
cutline = dggs_stream.swath_to_cells(
    modis_granule,
    6,
    footprint="polygon",
    overlap_rule="cutline",  # lowest view_zenith wins on overlapping bow-tie pixels
    detector_rows=16,
    qa_mask_zero=0b11,       # require quality bitmask bits 0 and 1 to be clear
)
```

Equivalent `dggs-stream-cli swath` command on Parquet swath dumps (`scanline`, `pixel`, `lon`, `lat`, `value`, `lon0..lon3`, `lat0..lat3`, `qa`, `time`):

```bash
dggs-stream-cli swath orbit_day1.parquet orbit_day2.parquet -r 5 \
    --footprint polygon --footprint-weight area \
    --qa-min 0.75 --composite daily \
    --format ipc -o s5p_daily_h3.dggs
```

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Getting Started](getting-started.md) · [Back to README](../README.md) · [Glossary →](glossary.md)
