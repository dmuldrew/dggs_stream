# Supported Coordinate Reference Systems (CRS)

[← Back to README](../README.md) · [Optimal Raster Format](optimal-raster-format.md)

dggs_stream automatically detects the Coordinate Reference System (CRS) embedded in your GeoTIFF file and reprojects all pixel coordinates to WGS84 (EPSG:4326) for H3 indexing. You can also override the CRS manually via the `source_crs` parameter.

## How CRS Detection Works

1. **GeoTIFF metadata**: The extension reads the `ModelTiepointTag`, `ModelPixelScaleTag`, and `GeoKeyDirectoryTag` from the TIFF header to extract the embedded projection definition.
2. **EPSG matching**: If an EPSG code is found, the transformer selects the optimal tier (Identity → Analytical → PROJ4).
3. **PROJ string fallback**: If only a PROJ.4 definition string or WKT is present (e.g. Lambert Conformal Conic, Albers Equal-Area), it is parsed and transformed via `proj4rs`.
4. **Mandatory Explicit CRS if Undetected**: If a GeoTIFF lacks embedded CRS metadata or uses an unrecognized projection code, dggs_stream **strictly halts with an error** (`DggsStreamError::CrsNotDetected` / `UnsupportedEpsg`) instead of guessing. You must supply the CRS explicitly.
5. **Manual specification & override**: The `crs` (or `source_crs`) parameter accepts `'EPSG:XXXX'` codes or full PROJ.4 definition strings, taking strict precedence over any embedded metadata.

## Supported Projection Families

| Projection Family | Common Use Cases | Example EPSG Codes |
| :--- | :--- | :--- |
| **Geographic (lat/lon)** | Global datasets, climate grids (ERA5, PRISM) | `EPSG:4326` (WGS84), `EPSG:4269` (NAD83, see datum policy) |
| **Web Mercator** | Web tile services, Google/Bing/OSM basemaps | `EPSG:3857`, `EPSG:3785`, `EPSG:900913` |
| **UTM (Universal Transverse Mercator)** | High-resolution regional data, Sentinel-2, Landsat | `EPSG:32601`–`32660` (North), `EPSG:32701`–`32760` (South) |
| **Transverse Mercator** | National grids | `EPSG:27700` (British National Grid), `EPSG:31466`–`31469` (DHDN / Gauss–Krüger), `EPSG:23028`–`23038` (ED50 / UTM), `EPSG:25828`–`25838` (ETRS89 / UTM), `EPSG:7846`–`7859` (GDA2020 / MGA) |
| **Oblique Stereographic** | Netherlands | `EPSG:28992` (Amersfoort / RD New) |
| **Albers Equal-Area** | Area-preserving thematic maps, NLCD | `EPSG:5070` (CONUS), `EPSG:3338` (Alaska) |
| **Lambert Azimuthal Equal-Area** | Pan-European statistics | `EPSG:3035` (LAEA Europe) |
| **Cylindrical Equal-Area** | EASE-Grid 2.0 global products | `EPSG:6933` |
| **Lambert Conformal Conic** | National and continental datasets | `EPSG:2154` (Lambert-93), custom PROJ strings |
| **Polar Stereographic** | Arctic/Antarctic datasets, sea ice, NSIDC | `EPSG:3413` (North), `EPSG:3031` (South) |

These EPSG codes are the complete built-in list: `proj4rs` is compiled without
an EPSG database, so `'EPSG:XXXX'` and `+init=epsg:XXXX` work only for the codes
above. Any other CRS must be supplied as a PROJ string; see the datum policy
below for which datum shifts are applied.

### Fast paths and fallback

EPSG:4326, Web Mercator and Albers use analytical fast paths only when every
PROJ parameter is understood: linear units in meters, a Greenwich prime
meridian, a zero datum shift, and no `+axis`, `+geoc`, `+lon_wrap` or similar
modifiers. Anything
else is handed to `proj4rs`, which honors units (`+units=us-ft`,
`+to_meter`), axis order and geographic prime meridians. A non-Greenwich prime
meridian on a projected CRS is rejected.

### GeoTIFF definitions

Registered EPSG codes in the GeoKeys are used directly. User-defined
(`32767`) projections are reconstructed only for Transverse Mercator, Lambert
Conformal Conic (2SP) and Albers on a WGS84 or NAD83 geodetic CRS with a
Greenwich meridian, degree angular units and a meter, foot, US survey foot or
explicit linear unit. A WKT1/ESRI `PROJCS` string in `GeoAsciiParamsTag` is
accepted under the same restrictions. Incomplete or other definitions are not
guessed: the file reports no CRS and `crs := ...` is required.

### Transformation failures

A sample whose coordinates lie outside the projection's valid domain (the
inverse fails, or yields a non-finite or out-of-range latitude) is skipped,
not aborted on and not counted. Successful transforms always return finite
latitudes in [-90, 90].

### Bounding boxes and pruning

![Left: twelve chunks of a polar-stereographic raster drawn in lon/lat, where they are curved; against a query bbox, five are read and the rest are never decoded. Middle: one chunk whose top edge bulges toward the pole. A box from its four corners tops out at 75.99°N, but the edge's point nearest the pole reaches 76.57°N, so a query bbox north of 76.15° overlaps data that corner-only bounds would have pruned unread. Right: analytic bounds for EPSG:4326, Web Mercator and the Albers fast path; four corners plus the point nearest the pole for EPSG:3413 and 3031; 11×11 samples widened by the maximum bend for Transverse Mercator; whole-globe bounds, and so no pruning, for everything else.](../assets/bbox_pruning.svg)

Tiles and chunks are pruned against a query `bbox`, and mosaic overlap is
pre-filtered, using WGS84 bounds of each pixel rectangle
(`CrsTransformer::transform_rect_bounds`). Data dropped by such a test never
reaches the exact per-sample check, so the bounds used for rejection must
enclose the rectangle's true image. `CrsTransformer::bounds_certified` reports
whether they do, and callers prune only with
`CrsTransformer::rejection_bounds`, which returns the whole globe for
uncertified bounds:

| CRS | Bounds | Pruning |
| :--- | :--- | :--- |
| EPSG:4326, Web Mercator, Albers fast path | Analytic | Yes |
| EPSG:3413 / EPSG:3031 (built-in definitions) | Analytic radial/angular enclosure | Yes |
| Transverse Mercator: `utm`, `etmerc`, exact `tmerc` on a named ellipsoid | Certified (see below) | Yes, within 2,500 km of the central meridian (divided by `k0`) |
| Other `proj4rs` projections, spherical/approximate `tmerc`, custom ellipsoid sizes, `+towgs84` beyond the limits below | Sampled estimate | No: every tile and chunk is read and checked exactly |

Transverse Mercator bounds rest on the projection being conformal with point
scale at least `k0`: a segment of length `L` maps to a ground path no longer
than `L / k0`, so latitude and longitude change by at most that length over
the radii of curvature (6.3e6 m is used, below every named ellipsoid). The
rectangle is sampled on an 11×11 grid and widened by these amounts. For a
512 px × 30 m chunk the widening is about 0.01–0.02°. Explicit `+towgs84`
shifts are certified up to 1.5 km translation, 10″ rotation and 50 ppm scale,
which covers every named datum. Certification fails open for duplicate parameters,
quoted values, non-lowercase keys, or whitespace around `=`; projection still
uses proj4rs normally. Scale follows the backend's effective parameters:
proj4rs 0.1.10 uses `+k0` before `+k` and ignores `+k_0`. This rule also applies
when several scale aliases occur together. UTM retains its fixed scale.

For the built-in WGS84 north/south polar stereographic definitions
(EPSG:3413 and EPSG:3031), the inverse latitude is monotonic in distance
from the projected origin, and longitude is the angle around that origin.
We enclose the affine pixel rectangle in a source-axis rectangle, then
project its four corners and its closest point to the origin. These five
points include both radial extrema and the angular extrema. Rectangles
containing the origin, or whose longitude bounds cross the antimeridian,
get full longitude. A 1e-7 degree margin exceeds the inverse iteration's
1e-10 radian stopping tolerance. See the [PROJ polar stereographic definition](https://proj.org/en/stable/operations/projections/stere.html)
and proj4rs 0.1.10's `stere::Projection::e_inverse` for the radial/atan2 form.
Rotated and sheared grids may get wider bounds because of the source-axis
enclosure; pruning still never relies on sampled interior extrema.

Only the built-in EPSG constructors enable this polar certificate. Custom
stereographic strings, shifted datums, LCC and LAEA remain uncertified.
Uncertified bbox tests now return immediately instead of computing an
estimate they would discard. This saves planning work, but does not
restore tile/chunk pruning or bypass ownership checks for those CRSs.
See [pruning benchmarks](pruning-performance.md) for measured scope and limits.

If any probe of a rectangle fails to project (part of it lies outside the
projection's domain), its bounds are the whole globe. GeoTIFFs whose affine
transform is non-finite or singular are rejected when opened.

## Datum Shifts

Coordinates end up on WGS84 in one of three ways:

| Treatment | Applies to | Accuracy relative to WGS84 |
| :--- | :--- | :--- |
| **Helmert shift** (`+towgs84`, 3 or 7 parameters) | Any PROJ string with `+towgs84=...`, named datums that imply one (`+datum=OSGB36`, `potsdam`, `ire65`, ...), and the built-in codes below | The accuracy of the chosen parameters, typically 1–10 m |
| **Treated as WGS84** (no shift) | WGS84, NAD83 (`EPSG:4269`, `5070`, `3338`), ETRS89 (`2154`, `3035`, `25828`–`25838`), GDA2020 (`7846`–`7859`), and `+towgs84=0,0,0` | Meter-level for NAD83; sub-meter and growing with time for ETRS89 and GDA2020. This matches PROJ's default for these datums. |
| **NTv2 grid shift** | A PROJ string with `+nadgrids=<file>` naming one local NTv2 (`.gsb`) file; see [Grid shifts](#grid-shifts) | The grid's accuracy, plus the meter-level WGS84 approximation of its target datum (NAD83, ETRS89, GDA94, ...) |
| **Rejected** | `+datum=NAD27` without a grid file, optional or listed grids (`+nadgrids=@name`, `a.gsb,b.gsb`), grids other than NTv2, and unrecognized `+datum` names | Grid files are not bundled or downloaded; name a local NTv2 file, or supply a `+towgs84` approximation explicitly if one is acceptable |

Built-in codes with a Helmert shift, chosen from the EPSG registry:

| EPSG | CRS | Transformation | Published accuracy |
| :--- | :--- | :--- | :--- |
| `27700` | OSGB36 / British National Grid | OSGB36 to WGS 84 (6), EPSG:1314 | 2 m |
| `28992` | Amersfoort / RD New | Amersfoort to WGS 84 (4), EPSG:4833 | 1 m |
| `31466`–`31469` | DHDN / 3-degree Gauss–Krüger | DHDN to WGS 84 (2), EPSG:1777 | 3 m (former West Germany) |
| `23028`–`23038` | ED50 / UTM | ED50 to WGS 84 (1), EPSG:1133 | 10 m (Europe-wide mean) |

PROJ itself may prefer a different transformation for these CRSs, for example
a national grid (OSTN15 for OSGB36) or a regional ED50 Helmert. The tests in
`crates/dggs-stream-core/tests/it/datum_shifts.rs` check agreement with PROJ for the same parameters
(≤ 0.01 m) and with PROJ's preferred transformation (within the published
accuracy above).

Shifts are applied in PROJ's order (axis normalization, then prime meridian,
then datum) with zero ellipsoidal height; the horizontal effect of ignoring
height is negligible. Time-dependent (epoch-aware) transformations are not
supported.

### Grid shifts

![Left: a coarse parent NTv2 shift grid containing a denser nested subgrid with shift vectors; point P1 inside the nested subgrid uses bilinear interpolation from its four enclosing fine nodes, point P2 in the parent uses the parent shift, and point P3 outside all subgrids is explicitly rejected. Right: four-step pure-Rust validation and safety summary covering header/ellipsoid checks, forward shift, fixed-point inverse for transfer modes, and fail-open pruning with partition fingerprints.](../assets/ntv2_nested_subgrids.svg)

A CRS override can name a local NTv2 horizontal-shift grid, as in PROJ's
legacy syntax:

```text
+proj=tmerc +lat_0=0 +lon_0=-81 +k=0.9999 +x_0=304800 +y_0=0 +datum=NAD27 +nadgrids=/data/grids/ntv2_0.gsb +units=m
+proj=longlat +ellps=airy +nadgrids=/data/grids/OSTN15_NTv2_OSGBtoETRS.gsb
```

The source coordinates are inverse-projected on the definition's own
ellipsoid, shifted by the grid, and the grid's target datum is taken as
WGS84. That is PROJ's behavior for `+nadgrids`, and it puts the target
datum under the same meter-level approximation as NAD83 and ETRS89 above.

- **One required local file.** The value is one path, absolute or relative to
  the working directory, without spaces. Grids are never searched for in PROJ
  data directories or downloaded. Optional grids (`@name`) and grid lists are
  rejected, because a missing grid would silently skip the shift, as is
  `@null` combined with anything else (`+nadgrids=@null` alone stays the
  identity it always was).
- **Checked before scanning.** The file is read and validated when the CRS is
  resolved: header layout, byte order, subgrid hierarchy, node counts (at most
  2^24 nodes, 128 MiB, per file), spacing and finite shifts. Its source
  ellipsoid (`MAJOR_F`/`MINOR_F`) must match the definition's within 0.1 m,
  and its target ellipsoid (`MAJOR_T`/`MINOR_T`) must be WGS84 or GRS80.
- **Datums.** `+datum=NAD27`, `nad83` and `wgs84` give their ellipsoid
  (Clarke 1866, GRS80, WGS84) and no other shift. Datums that carry a Helmert
  shift (`+datum=OSGB36`, ...) and `+towgs84` cannot be combined with a grid.
- **Subgrids.** Files with several subgrids, nested or side by side, are
  supported. A point uses the deepest subgrid containing it, as in PROJ: the
  first root in file order whose extent contains it, then the first such
  child, recursively. Subgrid edges are inclusive, and a longitude is tried
  one full turn away when it falls outside a subgrid, so grids stored past
  180 degrees west work.
- **Read like the raster.** The grid file is read the way the raster it
  describes was opened. When the DuckDB extension reads rasters through
  DuckDB's file system (`dggs_stream_use_duckdb_fs`), the grid is read
  through it too, so DuckDB's access controls (`allowed_directories`,
  `enable_external_access`) and remote schemes apply to it, and a path DuckDB
  refuses fails the query rather than being read from the local disk.
  Otherwise the grid is read from the local file system with the process's
  permissions; in PostgreSQL that is the server's, as for rasters, which is
  why the scan functions are granted only to `pg_read_server_files`.
- **Outside the grid.** A sample outside every subgrid fails to transform. It
  is counted in the scan's transform failures, or stops the scan under
  `strict_transforms`, like any other point outside a CRS's domain.
- **Inverse.** Transfer modes that map WGS84 back to the source CRS invert
  the shift by fixed-point iteration (at most 20 steps, 1e-11 degree
  residual); points whose iteration leaves the grid or does not converge fail.
- **Pruning.** Bounds of grid-shifted rasters are never certified, so bbox and
  mosaic pruning fail open and the exact per-sample test decides, and cells are
  only evicted at the end of the scan (or spilled), as for other uncertified
  PROJ definitions. Transfer modes (`interpolate`, `overlay`) plan each block's
  extent with the projection alone, widened by the grid's largest node shift,
  so a block that the grid covers only between its probe points keeps that data.
- **Longitude branches.** A geographic source keeps its exact 360-degree
  period with a grid, so mosaic tiles storing the same ground one turn apart
  are owned once under `first` and `cutline`.
- **Partitions.** A digest of the grid file's content is part of each tile's
  CRS identity and so of the partition fingerprint: a worker whose grid file
  differs from the planner's refuses the partition.
- **Memory.** A loaded grid is shared by every transformer built from the
  same unchanged file while any of them is alive, so a mosaic reads it once.

The golden tests in `crates/dggs-stream-core/tests/it/ntv2_grid_shifts.rs`
compare geographic and transverse Mercator definitions with a nested grid
against PROJ 9.8.1 (`scripts/generate_ntv2_proj_golden.py`) to 1 mm, and
check cell assignment, coverage failures, concurrent transformers, partition
merges and spills.

### Minor-axis ellipsoids

proj4rs 0.1.10 derives the flattening of an ellipsoid defined by its minor
axis as `(a - b) / b` instead of `(a - b) / a`. Its eccentricity is right, but
projections that use the flattening, transverse Mercator among them, were off
by meters (2.6 m at 1 degree north for Clarke 1866). Definitions with `+b=`,
or a named ellipsoid that proj4rs defines by its minor axis (`clrk66`,
`mod_airy`, `new_intl`, `plessis`, `SEasia`, `walbeck`), are therefore
restated with the exactly equivalent `+rf=a/(a-b)` before proj4rs sees them.

## Accuracy and Validity Boundaries

- **Datum policy.** See [Datum Shifts](#datum-shifts). Golden tests for the
  unshifted paths compare against PROJ using the source datum as the target;
  their 0.01 m tolerance measures projection agreement, **not** absolute WGS84
  accuracy. Any datum displacement can move samples across cell boundaries at
  any resolution.
- **Vertical datums (3D point clouds).** COPC/LAZ/LAS scans extract the
  horizontal CRS from WKT (`PROJCS`/`GEOGCS`, ignoring `VERT_CS`/`VERTCRS` in
  compound 3D definitions) or GeoKeys, and leave `z` elevations in the file's
  vertical datum without applying a geoid shift. Absolute elevation statistics
  reflect the source vertical datum, while relative `canopy_height` cancels any
  constant vertical offset.
- **Weighting.** Counts and means are sample-weighted, not area-weighted (see
  [Super-Sampling](super-sampling.md)).
- **H3 model.** H3 indexes on a sphere using its own conventions; geodetic
  WGS84 latitudes are passed to it unchanged.
- **Compaction.** Hierarchical compaction is a logical aggregation of seven
  children into their parent. H3 parents only approximately contain their
  children, so a compacted parent is not geometrically identical to indexing
  directly at the coarse resolution.
- **Mosaic overlap.** `first` and `cutline` test each candidate tile's actual
  footprint (exact inverse projection into its pixel grid); bounding boxes are
  only a candidate filter. `first` does not fall back to later tiles where the
  first tile holds nodata.
- **Geometry export.** WKB geometries stay within [-180, 180] × [-90, 90] and are
  valid for planar GIS tools: a cell crossing the antimeridian is split into a
  `MultiPolygon` of its eastern and western parts, and the two cells containing a
  pole are polar-cap `Polygon`s closed along ±180° and the pole's latitude. All
  rings are counter-clockwise. Edges are straight in longitude/latitude
  (GeoParquet `"edges": "planar"`), so exported boundaries approximate H3's
  spherical (great-circle) edges; edges are not densified.

## Usage Examples

```sql
-- Auto-detect from GeoTIFF metadata (most common)
SELECT * FROM raster_to_cells('sentinel2_utm32n.tif', resolution := 8);

-- Explicitly supply CRS for unreferenced GeoTIFFs (or override existing CRS)
SELECT * FROM raster_to_cells('legacy_raster.tif', resolution := 8, crs := 'EPSG:32632');

-- Supply full PROJ string (Lambert Conformal Conic)
SELECT * FROM raster_to_cells(
    'conus_climate.tif',
    resolution := 7,
    crs := '+proj=lcc +lat_1=25 +lat_2=60 +lat_0=42.5 +lon_0=-100 +datum=NAD83 +units=m'
);
```

---

## Optimal Raster Format & Ingestion Speed

While dggs_stream supports arbitrary projected coordinate reference systems (Albers, UTM, Lambert Conformal Conic, etc.), the physical layout and projection of the source file significantly affect ingestion throughput (up to **4.5×–6× faster** with tiled WGS84 COGs).

For complete benchmarks, in-depth architectural explanations, and universal GDAL recipes for continuous and categorical rasters:

👉 **[Optimal Raster Format & Ingestion Speed Deep Dive](optimal-raster-format.md)**

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Super-Sampling](super-sampling.md) · [Back to README](../README.md) · [Optimal Raster Formats →](optimal-raster-format.md)
