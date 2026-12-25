//! Configurable Discrete Global Grid System (DGGS) abstraction supporting
//! Uber H3 hexagons ([`h3o`]), A5 equal-area dodecahedral pentagons ([`a5`]),
//! Google S2 cube-face quadrilaterals ([`s2`]) and HEALPix equal-area
//! quadrilaterals ([`healpix`], nested scheme, NUNIQ cell ids).

use std::fmt;
use std::str::FromStr;
use std::sync::OnceLock;

use h3o::{CellIndex, LatLng, LatLngIndexer, Resolution};
use serde::{Deserialize, Serialize};

use crate::scalar_ops::H3_AREA_M2;

/// Maximum resolution index (`30`) across all supported grid systems, plus one (`0..=30`).
pub const MAX_GRID_RESOLUTIONS: usize = 31;

/// Supported Discrete Global Grid Systems (DGGS).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GridKind {
    /// Uber H3 hexagonal grid (`0..=15`, aperture 7).
    #[default]
    H3,
    /// A5 equal-area dodecahedral pentagonal grid (`0..=30`, aperture 4 for `r >= 2`).
    A5,
    /// Google S2 cube-face quadrilateral grid (levels `0..=30`, aperture 4).
    S2,
    /// HEALPix equal-area quadrilateral grid (depths `0..=29`, aperture 4), nested
    /// scheme. Cell ids are NUNIQ: `4 * 4^depth + nested_pixel`.
    Healpix,
}

/// How a cell's edges run between its vertices, which decides how far a cell can reach
/// south of them (see [`GridSpec::edge_dips_south`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeModel {
    /// Great-circle arcs. An arc bulges toward the nearer pole, so only an edge with an
    /// endpoint on or south of the equator can pass south of both endpoints.
    Geodesic,
    /// Curves that are not great-circle arcs and may pass south of both endpoints in
    /// either hemisphere.
    Curved,
    /// Sides of a diamond in a projection whose northing depends on latitude alone: the
    /// south vertex is the cell's southernmost point.
    IsoLatitudeDiamond,
}

/// Where the poles sit relative to a grid's cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoleModel {
    /// One cell at every resolution holds each pole in its interior; no cell has a
    /// vertex on a pole.
    InteriorAtEveryResolution,
    /// A resolution-0 cell holds each pole in its interior; finer cells meet at the
    /// pole as a vertex.
    InteriorAtBaseOnly,
    /// Cells meet at each pole as a vertex at every resolution.
    VertexOnly,
}

/// How a grid's resolutions map to Web Mercator zoom levels in PMTiles pyramids.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZoomModel {
    /// Aperture 7: the hand-tuned H3 table, where a resolution spans one or two zooms.
    Aperture7Table,
    /// Aperture 4, like the tile pyramid: zoom equals resolution, capped at `max_zoom`.
    OnePerLevel {
        /// Highest zoom written.
        max_zoom: u8,
    },
}

/// The algorithm that fills a polygon with a grid's cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolygonFill {
    /// `h3o`'s polygon tiler (geodesic containment).
    H3Tiler,
    /// The `a5` crate's `polygon_to_cells`.
    A5Native,
    /// The polygon fill's descent through the grid's 4-ary hierarchy, testing
    /// cells against the polygon in lon/lat.
    NestedDescent,
}

/// A bound, in degrees of latitude, on how far north or south of its center a cell
/// reaches: `head[res]` for the coarsest resolutions, then `tail` halved for each
/// further one. Stretched cells (HEALPix near 45 degrees) can be wider east to west.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RadiusModel {
    /// Bounds of resolutions `0..head.len()`.
    pub head: &'static [f64],
    /// Bound at resolution `head.len()`; each finer resolution halves it.
    pub tail: f64,
}

impl RadiusModel {
    /// The bound at `res`.
    #[inline]
    pub fn at(&self, res: u8) -> f64 {
        match self.head.get(usize::from(res)) {
            Some(&radius) => radius,
            None => {
                let steps = i32::from(res) - self.head.len() as i32;
                // Past the table an aperture-7 grid shrinks faster than halving, so the
                // last entry halved stays a bound.
                self.tail * 0.5_f64.powi(steps)
            }
        }
    }
}

/// The fixed properties and invariants of one grid: the single place pipeline stages
/// and engine adapters read them from, instead of matching on [`GridKind`].
///
/// Per-cell operations (indexing, hierarchy, geometry) are methods of [`GridKind`];
/// the per-sample indexing kernels are the [`GridBackend`] types.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GridSpec {
    /// The grid these properties describe.
    pub kind: GridKind,
    /// Canonical lowercase identifier (`"h3"`), also the prefix of SQL function names.
    pub name: &'static str,
    /// Display name (`"HEALPix"`).
    pub label: &'static str,
    /// Name of the 64-bit integer cell column (`"h3_index"`).
    pub index_column: &'static str,
    /// Name of the hexadecimal string cell column (`"h3_hex"`).
    pub hex_column: &'static str,
    /// Finest resolution; resolutions are `0..=max_resolution`.
    pub max_resolution: u8,
    /// Number of resolution-0 cells.
    pub base_cell_count: u16,
    /// Children of an ordinary cell at the next resolution (see
    /// [`GridKind::expected_immediate_children`] for the exceptions).
    pub aperture: u8,
    /// Whether every cell of a resolution has the same area.
    pub equal_area: bool,
    /// Whether ids use bit 63, so they do not fit a signed 64-bit integer as a
    /// non-negative value. Adapters without an unsigned type keep the bit pattern.
    pub ids_use_sign_bit: bool,
    /// Whether the Parquet exporters annotate the index column `UINT_64`. H3's stays a
    /// plain `INT64`, as in every earlier release (its ids never use the sign bit).
    pub parquet_index_unsigned: bool,
    /// How edges run between vertices.
    pub edges: EdgeModel,
    /// Where the poles sit.
    pub poles: PoleModel,
    /// Whether streams may evict cells by raster row (`eviction_space::RowSpace`) rather
    /// than latitude. The row caps are certified for great-circle edges of H3's size
    /// bounds only.
    pub row_space_eviction: bool,
    /// PMTiles zoom mapping.
    pub zoom: ZoomModel,
    /// Bound on a cell's north-south extent around its center, per resolution.
    pub radius: RadiusModel,
    /// Polygon-fill algorithm.
    pub polygon_fill: PolygonFill,
}

/// Empirical bounds (with at least 8% headroom) for `h3o` cells.
const H3_RADIUS_DEG: [f64; 16] = [
    13.5, 5.2, 1.95, 0.74, 0.28, 0.106, 0.04, 0.015, 0.006, 0.0025, 0.001, 0.0004, 0.00015,
    0.00006, 0.000025, 0.00001,
];

static GRID_SPECS: [GridSpec; 4] = [
    GridSpec {
        kind: GridKind::H3,
        name: "h3",
        label: "H3",
        index_column: "h3_index",
        hex_column: "h3_hex",
        max_resolution: 15,
        base_cell_count: 122,
        aperture: 7,
        equal_area: false,
        ids_use_sign_bit: false,
        parquet_index_unsigned: false,
        edges: EdgeModel::Geodesic,
        poles: PoleModel::InteriorAtEveryResolution,
        row_space_eviction: true,
        zoom: ZoomModel::Aperture7Table,
        radius: RadiusModel {
            head: &H3_RADIUS_DEG,
            tail: 0.000005,
        },
        polygon_fill: PolygonFill::H3Tiler,
    },
    GridSpec {
        kind: GridKind::A5,
        name: "a5",
        label: "A5",
        index_column: "a5_index",
        hex_column: "a5_hex",
        max_resolution: 30,
        base_cell_count: 12,
        aperture: 4,
        equal_area: true,
        ids_use_sign_bit: true,
        parquet_index_unsigned: true,
        edges: EdgeModel::Curved,
        poles: PoleModel::InteriorAtBaseOnly,
        row_space_eviction: false,
        // One zoom per level: a tile then holds roughly 15 cells.
        zoom: ZoomModel::OnePerLevel { max_zoom: 24 },
        // Measured extents are 37.5, 21.5 and 11.5 degrees, then halve per level.
        radius: RadiusModel {
            head: &[42.0, 23.0],
            tail: 12.5,
        },
        polygon_fill: PolygonFill::A5Native,
    },
    GridSpec {
        kind: GridKind::S2,
        name: "s2",
        label: "S2",
        index_column: "s2_index",
        hex_column: "s2_hex",
        max_resolution: 30,
        base_cell_count: 6,
        aperture: 4,
        equal_area: false,
        ids_use_sign_bit: true,
        parquet_index_unsigned: true,
        edges: EdgeModel::Geodesic,
        poles: PoleModel::InteriorAtBaseOnly,
        row_space_eviction: false,
        // One zoom per level: a tile then holds roughly 6 cells.
        zoom: ZoomModel::OnePerLevel { max_zoom: 24 },
        // S2's maximum cell diagonal is 2.44 rad / 2^level; half of it is 70 degrees.
        radius: RadiusModel {
            head: &[],
            tail: 70.0,
        },
        polygon_fill: PolygonFill::NestedDescent,
    },
    GridSpec {
        kind: GridKind::Healpix,
        name: "healpix",
        label: "HEALPix",
        index_column: "healpix_index",
        hex_column: "healpix_hex",
        max_resolution: 29,
        base_cell_count: 12,
        aperture: 4,
        equal_area: true,
        ids_use_sign_bit: false,
        parquet_index_unsigned: true,
        edges: EdgeModel::IsoLatitudeDiamond,
        poles: PoleModel::VertexOnly,
        row_space_eviction: false,
        zoom: ZoomModel::OnePerLevel { max_zoom: 24 },
        // A polar base cell reaches 48 degrees from its center; cells halve per depth
        // but stretch near the polar-cap boundary.
        radius: RadiusModel {
            head: &[],
            tail: 60.0,
        },
        polygon_fill: PolygonFill::NestedDescent,
    },
];

impl GridSpec {
    /// Every grid's spec, in [`GridKind::ALL`] order.
    pub fn all() -> &'static [GridSpec; 4] {
        &GRID_SPECS
    }

    /// Whether `res` is a resolution of this grid.
    #[inline]
    pub const fn has_resolution(&self, res: u8) -> bool {
        res <= self.max_resolution
    }

    /// Average cell area in square meters at `res` (clamped to the grid's range).
    #[inline]
    pub fn area_m2(&self, res: u8) -> f64 {
        self.kind.area_m2(res)
    }

    /// Whether a cell can have a vertex on a pole. Such a vertex has no longitude of its
    /// own, so bounds computed from vertex longitudes are not valid near it.
    #[inline]
    pub const fn has_pole_vertices(&self) -> bool {
        !matches!(self.poles, PoleModel::InteriorAtEveryResolution)
    }

    /// Whether an edge between vertices at latitudes `p_lat` and `q_lat` (degrees) can
    /// pass south of both, so a southern bound must be padded below the lower vertex.
    #[inline]
    pub fn edge_dips_south(&self, p_lat: f64, q_lat: f64) -> bool {
        match self.edges {
            EdgeModel::IsoLatitudeDiamond => false,
            EdgeModel::Curved => true,
            EdgeModel::Geodesic => p_lat <= 0.0 || q_lat <= 0.0,
        }
    }

    /// The northern mirror of [`Self::edge_dips_south`]: whether an edge can pass north
    /// of both of its endpoints.
    #[inline]
    pub fn edge_bulges_north(&self, p_lat: f64, q_lat: f64) -> bool {
        match self.edges {
            EdgeModel::IsoLatitudeDiamond => false,
            EdgeModel::Curved => true,
            EdgeModel::Geodesic => p_lat >= 0.0 || q_lat >= 0.0,
        }
    }

    /// A bound, in degrees of latitude, on how far north or south of its center a cell
    /// at `res` reaches.
    #[inline]
    pub fn max_cell_radius_deg(&self, res: u8) -> f64 {
        self.radius.at(res)
    }

    /// A distance in kilometers larger than the diameter of any cell at `res`,
    /// including the points a cell owns along curved edges. Widening a box by it
    /// makes every cell that touches the box lie wholly inside the widened one.
    pub fn max_cell_diameter_km(&self, res: u8) -> f64 {
        /// Kilometers per degree of great-circle arc, rounded up.
        const KM_PER_DEG: f64 = 111.4;
        let res = res.min(self.max_resolution);
        match Resolution::try_from(res) {
            // The largest H3 cells have edges about 1.4x the average and a diameter
            // about 2x their edge, so roughly 2.8x the average edge; 4x leaves headroom.
            Ok(h3_res) if self.kind == GridKind::H3 => 4.0 * h3_res.edge_length_km(),
            // The widest HEALPix cell at depth d spans 90 degrees of arc at depth 0 and
            // 122.13 / 2^d at depth 7, the most stretched cells by the polar-cap
            // boundary; the ratio grows by half as much each depth (0.73, 0.36), toward
            // about 122.5. 128 / 2^d bounds every depth with 4% headroom.
            _ if self.kind == GridKind::Healpix => {
                HEALPIX_DIAMETER_DEG * 0.5_f64.powi(i32::from(res)) * KM_PER_DEG
            }
            // Four times the north-south reach: twice it is the diameter only for a
            // cell centered in its extent, and cells can be wider east to west.
            _ => 4.0 * self.max_cell_radius_deg(res) * KM_PER_DEG,
        }
    }

    /// Whether the 64-bit ids of this grid need an unsigned column type (or a documented
    /// bit-pattern conversion) to be stored without loss of the natural ordering.
    #[inline]
    pub const fn needs_unsigned_ids(&self) -> bool {
        self.ids_use_sign_bit
    }
}

impl GridKind {
    /// Every supported grid.
    pub const ALL: [Self; 4] = [Self::H3, Self::A5, Self::S2, Self::Healpix];

    /// The grid's fixed properties and invariants.
    #[inline]
    pub fn spec(self) -> &'static GridSpec {
        &GRID_SPECS[self as usize]
    }

    /// The grid whose discriminant (`GridKind as u8`) is `index`; H3 if there is none.
    /// Lets a grid be a const generic argument.
    pub const fn from_index(index: u8) -> Self {
        match index {
            1 => Self::A5,
            2 => Self::S2,
            3 => Self::Healpix,
            _ => Self::H3,
        }
    }

    /// The accepted identifiers, for error messages.
    pub const EXPECTED: &'static str = "'h3', 'a5', 's2' or 'healpix'";

    /// Parse a grid system identifier (case-insensitive: `"h3"`, `"a5"`, `"s2"` or `"healpix"`).
    #[inline]
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "h3" => Some(Self::H3),
            "a5" => Some(Self::A5),
            "s2" => Some(Self::S2),
            "healpix" => Some(Self::Healpix),
            _ => None,
        }
    }

    /// Canonical lowercase identifier (`"h3"`, `"a5"`, `"s2"` or `"healpix"`).
    #[inline]
    pub fn as_str(self) -> &'static str {
        self.spec().name
    }

    /// Display name (`"H3"`, `"A5"`, `"S2"` or `"HEALPix"`).
    #[inline]
    pub fn label(self) -> &'static str {
        self.spec().label
    }

    /// Canonical 64-bit integer cell index column name (`"h3_index"`, `"a5_index"`, ...).
    #[inline]
    pub fn index_column_name(self) -> &'static str {
        self.spec().index_column
    }

    /// Canonical hexadecimal string cell index column name (`"h3_hex"`, `"a5_hex"`, ...).
    #[inline]
    pub fn hex_column_name(self) -> &'static str {
        self.spec().hex_column
    }

    /// The grid whose index or hex column is called `name` (case-insensitive), also
    /// accepting the bare identifier (`"s2"`).
    pub fn from_cell_column_name(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        Self::ALL.into_iter().find(|g| {
            name == g.index_column_name() || name == g.hex_column_name() || name == g.as_str()
        })
    }

    /// Maximum supported resolution level (`15` for H3, `30` for A5 and S2, `29` for HEALPix).
    #[inline]
    pub fn max_resolution(self) -> u8 {
        self.spec().max_resolution
    }

    /// Average cell area in square meters at `res`.
    #[inline]
    pub fn area_m2(self, res: u8) -> f64 {
        let res = res.min(self.max_resolution());
        match self {
            Self::H3 => H3_AREA_M2.get(res as usize).copied().unwrap_or(7.373e5),
            Self::A5 => a5::cell_area(i32::from(res)),
            Self::S2 => EARTH_AREA_M2 / (6.0 * (1u64 << (2 * res)) as f64),
            Self::Healpix => EARTH_AREA_M2 / (12.0 * (1u64 << (2 * res)) as f64),
        }
    }

    /// Return `true` if `cell` is a valid, canonical 64-bit cell ID for this grid.
    #[inline]
    pub fn is_valid(self, cell: u64) -> bool {
        match self {
            Self::H3 => CellIndex::try_from(cell).is_ok(),
            Self::A5 => a5_is_valid_cell(cell),
            Self::S2 => S2CellId(cell).is_valid(),
            Self::Healpix => healpix_decode(cell).is_some(),
        }
    }

    /// Extract the resolution (`0..=max_resolution`) of `cell`, or `None` if invalid.
    #[inline]
    pub fn resolution(self, cell: u64) -> Option<u8> {
        match self {
            Self::H3 => CellIndex::try_from(cell)
                .ok()
                .map(|idx| u8::from(idx.resolution())),
            Self::A5 => {
                if !a5_is_valid_cell(cell) {
                    return None;
                }
                u8::try_from(a5::get_resolution(cell)).ok()
            }
            Self::S2 => {
                let id = S2CellId(cell);
                id.is_valid().then(|| id.level() as u8)
            }
            Self::Healpix => healpix_decode(cell).map(|(depth, _)| depth),
        }
    }

    /// Compute the ancestor cell of `cell` at `parent_res`, or `None` if invalid or
    /// `parent_res` is finer than `cell`'s resolution.
    #[inline]
    pub fn parent(self, cell: u64, parent_res: u8) -> Option<u64> {
        match self {
            Self::H3 => {
                let idx = CellIndex::try_from(cell).ok()?;
                let target = Resolution::try_from(parent_res).ok()?;
                idx.parent(target).map(u64::from)
            }
            Self::A5 => {
                let cur_res = self.resolution(cell)?;
                if parent_res > cur_res {
                    return None;
                }
                a5::cell_to_parent(cell, Some(i32::from(parent_res))).ok()
            }
            Self::S2 => {
                let id = S2CellId(cell);
                (id.is_valid() && u64::from(parent_res) <= id.level())
                    .then(|| id.parent(u64::from(parent_res)).0)
            }
            Self::Healpix => {
                let (depth, pixel) = healpix_decode(cell)?;
                (parent_res <= depth)
                    .then(|| healpix_encode(parent_res, pixel >> (2 * (depth - parent_res))))
            }
        }
    }

    /// Immediate parent `(parent_res, parent_cell)` at resolution `res - 1`.
    #[inline]
    pub fn immediate_parent(self, cell: u64) -> Option<(u8, u64)> {
        let res = self.resolution(cell)?;
        if res == 0 {
            return None;
        }
        let parent_res = res - 1;
        let parent = self.parent(cell, parent_res)?;
        Some((parent_res, parent))
    }

    /// Append the immediate or descendant children of `cell` at `child_res` into `out`.
    #[inline]
    pub fn children_into(self, cell: u64, child_res: u8, out: &mut Vec<u64>) {
        out.clear();
        match self {
            Self::H3 => {
                if let (Ok(idx), Ok(res)) =
                    (CellIndex::try_from(cell), Resolution::try_from(child_res))
                {
                    out.extend(idx.children(res).map(u64::from));
                }
            }
            Self::A5 => {
                if self.is_valid(cell) {
                    if let Ok(children) = a5::cell_to_children(cell, Some(i32::from(child_res))) {
                        out.extend(children);
                        out.dedup();
                    }
                }
            }
            Self::S2 => {
                let id = S2CellId(cell);
                if id.is_valid()
                    && child_res <= self.max_resolution()
                    && u64::from(child_res) >= id.level()
                {
                    let end = id.child_end_at_level(u64::from(child_res));
                    let mut child = id.child_begin_at_level(u64::from(child_res));
                    while child != end {
                        out.push(child.0);
                        child = child.next();
                    }
                }
            }
            Self::Healpix => {
                if let Some((depth, pixel)) = healpix_decode(cell) {
                    if child_res >= depth && child_res <= self.max_resolution() {
                        let shift = 2 * (child_res - depth);
                        out.extend(
                            ((pixel << shift)..((pixel + 1) << shift))
                                .map(|child| healpix_encode(child_res, child)),
                        );
                    }
                }
            }
        }
    }

    /// Expected number of immediate children (`parent_res -> parent_res + 1`) for `parent_cell`.
    #[inline]
    pub fn expected_immediate_children(self, parent_cell: u64, parent_res: u8) -> usize {
        match self {
            Self::H3 => match CellIndex::try_from(parent_cell) {
                Ok(p) if p.is_pentagon() => 6,
                _ => 7,
            },
            Self::A5 => {
                if parent_res == 0 {
                    5
                } else {
                    4
                }
            }
            Self::S2 | Self::Healpix => 4,
        }
    }

    /// Cell center in WGS84 degrees `(lat, lng)` with `lng` in `[-180, 180]`.
    #[inline]
    pub fn center_lat_lng(self, cell: u64) -> Option<(f64, f64)> {
        match self {
            Self::H3 => CellIndex::try_from(cell).ok().map(|idx| {
                let ll = LatLng::from(idx);
                (ll.lat(), ll.lng())
            }),
            Self::A5 => {
                if !a5_is_valid_cell(cell) {
                    return None;
                }
                let ll = a5::cell_to_lonlat(cell).ok()?;
                Some((ll.latitude(), wrap_lon_180(ll.longitude())))
            }
            Self::S2 => {
                let id = S2CellId(cell);
                if !id.is_valid() {
                    return None;
                }
                let ll = s2::latlng::LatLng::from(id);
                Some((ll.lat.deg().clamp(-90.0, 90.0), wrap_lon_180(ll.lng.deg())))
            }
            Self::Healpix => {
                let (depth, pixel) = healpix_decode(cell)?;
                let c = healpix::get(depth).center(pixel);
                Some((c.lat.to_degrees(), wrap_lon_180(c.lon.to_degrees())))
            }
        }
    }

    /// Write the unclosed counter-clockwise boundary vertices `(lng, lat)` in degrees
    /// (`lng` in `[-180, 180]`) into `out` and return the vertex count (`<= 10`).
    #[inline]
    pub fn boundary_lng_lat(self, cell: u64, out: &mut [(f64, f64); 10]) -> usize {
        self.boundary_lng_lat_inner(cell, out, true)
    }

    /// Variant of [`Self::boundary_lng_lat`] for cell IDs already produced by internal
    /// grid enumeration (`cells_in_bboxes`), skipping redundant A5 canonical round-trip
    /// re-serialization while keeping identical output.
    #[inline]
    pub(crate) fn boundary_lng_lat_trusted(self, cell: u64, out: &mut [(f64, f64); 10]) -> usize {
        self.boundary_lng_lat_inner(cell, out, false)
    }

    #[inline]
    fn boundary_lng_lat_inner(
        self,
        cell: u64,
        out: &mut [(f64, f64); 10],
        validate_a5_canonical: bool,
    ) -> usize {
        match self {
            Self::H3 => {
                let Ok(idx) = CellIndex::try_from(cell) else {
                    return 0;
                };
                let boundary = idx.boundary();
                let count = boundary.len().min(10);
                for (i, v) in boundary.iter().take(count).enumerate() {
                    out[i] = (v.lng(), v.lat());
                }
                count
            }
            Self::A5 => {
                let Some(id) = (if validate_a5_canonical {
                    a5_deserialize_valid(cell)
                } else if cell == 0 {
                    None
                } else {
                    a5::core::serialization::deserialize(cell)
                        .ok()
                        .filter(|parsed| (0..=a5::MAX_RESOLUTION).contains(&parsed.resolution))
                }) else {
                    return 0;
                };
                if id.resolution >= 1 {
                    let Ok(pentagon) = a5::core::cell::get_pentagon(&id) else {
                        return 0;
                    };
                    let verts = pentagon.get_vertices();
                    let m = verts.len().min(9);
                    let mut ring = [(0.0, 0.0); 9];
                    let proj =
                        a5::projections::dodecahedron::DodecahedronProjection::get_thread_local();
                    // `cell_to_boundary` reverses the face winding on output.
                    for (slot, &face) in ring[..m].iter_mut().zip(verts[..m].iter().rev()) {
                        let Ok(spherical) = proj.inverse(face, id.origin_id) else {
                            return 0;
                        };
                        let ll = a5::core::coordinate_transforms::to_lon_lat(spherical);
                        *slot = (ll.longitude(), ll.latitude());
                    }
                    return write_lng_lat_ring(&ring[..m], out);
                }
                let Ok(verts) = a5::cell_to_boundary(
                    cell,
                    Some(a5::CellToBoundaryOptions {
                        closed_ring: false,
                        segments: Some(1),
                    }),
                ) else {
                    return 0;
                };
                let mut ring = [(0.0, 0.0); 9];
                let m = verts.len().min(9);
                for (slot, v) in ring.iter_mut().zip(&verts) {
                    *slot = (v.longitude(), v.latitude());
                }
                write_lng_lat_ring(&ring[..m], out)
            }
            Self::S2 => {
                let id = S2CellId(cell);
                if !id.is_valid() {
                    return 0;
                }
                // Counter-clockwise, as S2 defines them.
                let ring = s2::cell::Cell::from(id).vertices().map(|p| {
                    let ll = s2::latlng::LatLng::from(p);
                    (ll.lng.deg(), ll.lat.deg())
                });
                write_lng_lat_ring(&ring, out)
            }
            Self::Healpix => {
                let Some((depth, pixel)) = healpix_decode(cell) else {
                    return 0;
                };
                // South, east, north, west: counter-clockwise.
                let ring = healpix::get(depth)
                    .vertices(pixel)
                    .map(|v| (v.lon.to_degrees(), v.lat.to_degrees()));
                write_lng_lat_ring(&ring, out)
            }
        }
    }

    /// The boundary of `cell` as `(lng, lat)` degrees into `out` (cleared first), unclosed,
    /// with `segments` points per edge, spaced along the edge as the grid defines it.
    /// Empty for an invalid cell.
    pub(crate) fn dense_boundary_lng_lat(
        self,
        cell: u64,
        segments: usize,
        out: &mut Vec<(f64, f64)>,
    ) {
        out.clear();
        let segments = segments.max(1);
        match self {
            Self::H3 | Self::S2 => {
                let mut ring = [(0.0, 0.0); 10];
                let n = self.boundary_lng_lat(cell, &mut ring);
                let unit = |(lng, lat): (f64, f64)| {
                    let (sp, cp) = lat.to_radians().sin_cos();
                    let (sl, cl) = lng.to_radians().sin_cos();
                    [cp * cl, cp * sl, sp]
                };
                for i in 0..n {
                    out.push(ring[i]);
                    let (a, b) = (unit(ring[i]), unit(ring[(i + 1) % n]));
                    for k in 1..segments {
                        // Points on the chord, seen from the center of the sphere, lie on
                        // the great-circle arc.
                        let t = k as f64 / segments as f64;
                        let p: [f64; 3] = std::array::from_fn(|j| a[j] + t * (b[j] - a[j]));
                        out.push((
                            p[1].atan2(p[0]).to_degrees(),
                            p[2].atan2(p[0].hypot(p[1])).to_degrees(),
                        ));
                    }
                }
            }
            Self::A5 => {
                if let Ok(ring) = a5::cell_to_boundary(
                    cell,
                    Some(a5::CellToBoundaryOptions {
                        closed_ring: false,
                        segments: Some(segments as i32),
                    }),
                ) {
                    out.extend(ring.iter().map(|v| (v.longitude(), v.latitude())));
                }
            }
            Self::Healpix => {
                if let Some((depth, pixel)) = healpix_decode(cell) {
                    let path = healpix::get(depth).path_along_cell_edge(
                        pixel,
                        healpix::dir::Cardinal::S,
                        false,
                        segments as u32,
                    );
                    out.extend(
                        path.iter()
                            .map(|v| (v.lon.to_degrees(), v.lat.to_degrees())),
                    );
                }
            }
        }
    }

    /// Whether cell edges are great-circle arcs, which lets latitude bounds assume an
    /// edge stays on its endpoints' side of the equator-ward bulge.
    #[inline]
    pub fn has_geodesic_edges(self) -> bool {
        self.spec().edges == EdgeModel::Geodesic
    }

    /// Conservative WGS84 bounding box `[min_lon, min_lat, max_lon, max_lat]` of a cell:
    /// every point of the cell is inside it. `min_lon > max_lon` for a box crossing the
    /// antimeridian; a cell holding or touching a pole spans every longitude. `None` for
    /// an invalid cell.
    pub fn wgs84_bbox(self, cell_u64: u64) -> Option<[f64; 4]> {
        let grid = self;
        let spec = grid.spec();
        let res = grid.resolution(cell_u64)?;
        let pole = grid.interior_pole(cell_u64);
        let (is_north_pole, is_south_pole) = (pole == Some(true), pole == Some(false));
        let mut verts = [(0.0, 0.0); 10];
        let n = grid.boundary_lng_lat(cell_u64, &mut verts);
        if n == 0 {
            return Some([-180.0, -90.0, 180.0, 90.0]);
        }

        let south_lat =
            crate::aggregator::horizon_streamer::compute_cell_south_lat_for(grid, cell_u64);
        // By symmetry, great-circle edges in the northern hemisphere can bulge northward by at most
        // (|delta_lat| + |delta_lon|) / 2 relative to their endpoints.
        let mut north_lat = if is_north_pole { 90.0 } else { -90.0_f64 };
        if !is_north_pole {
            for i in 0..n {
                let (p_lng, p_lat) = verts[i];
                let (q_lng, q_lat) = verts[(i + 1) % n];
                let mut edge_north = p_lat.max(q_lat).next_up();
                // Whether the edge can pass north of both endpoints depends on the grid's
                // edge model.
                if spec.edge_bulges_north(p_lat, q_lat) {
                    let direct = (p_lng - q_lng).abs();
                    let delta_lon = direct.min(360.0 - direct);
                    let delta_lat = (p_lat - q_lat).abs();
                    edge_north = (edge_north + 0.5 * (delta_lat + delta_lon)).next_up();
                }
                north_lat = north_lat.max(edge_north);
            }
            north_lat = north_lat.min(90.0);
        }

        if is_north_pole || is_south_pole || north_lat >= 89.5 || south_lat <= -89.5 {
            return Some([-180.0, south_lat, 180.0, north_lat]);
        }

        // Unwrap boundary vertex longitudes around vertex 0 so antimeridian-crossing
        // cells form a tight continuous interval instead of [-180, 180].
        let mut lngs = [0.0f64; 10];
        lngs[0] = verts[0].0;
        let mut min_u = lngs[0];
        let mut max_u = lngs[0];
        for i in 1..n {
            let mut lng = verts[i].0;
            while lng - lngs[i - 1] > 180.0 {
                lng -= 360.0;
            }
            while lng - lngs[i - 1] < -180.0 {
                lng += 360.0;
            }
            lngs[i] = lng;
            min_u = min_u.min(lng);
            max_u = max_u.max(lng);
        }

        // Pad longitude by a small geodesic safety margin scaled by sec(lat).
        let max_abs_lat = south_lat.abs().max(north_lat.abs()).min(89.0);
        let r = spec.max_cell_radius_deg(res);
        let pad_lon = (r * 0.25 / max_abs_lat.to_radians().cos()).max(1e-5);
        let lo = min_u - pad_lon;
        let hi = max_u + pad_lon;
        if hi - lo >= 360.0 {
            return Some([-180.0, south_lat, 180.0, north_lat]);
        }

        let wrap = crate::crs::transformer::wrap_lon;
        let (min_lon, max_lon) = if lo >= -180.0 && hi <= 180.0 {
            (lo, hi)
        } else {
            (wrap(lo), wrap(hi))
        };

        Some([min_lon, south_lat, max_lon, north_lat])
    }

    /// Append every resolution-0 cell of the grid to `out`.
    pub fn base_cells_into(self, out: &mut Vec<u64>) {
        match self {
            Self::H3 => out.extend(CellIndex::base_cells().map(u64::from)),
            Self::A5 => {
                if let Ok(cells) = a5::get_res0_cells() {
                    out.extend(cells);
                }
            }
            Self::S2 => out.extend((0..6).map(|face| S2CellId::from_face(face).0)),
            Self::Healpix => out.extend((0..12).map(|pixel| healpix_encode(0, pixel))),
        }
    }

    /// `Some(true)` if `cell` holds the north pole in its interior, `Some(false)` for
    /// the south pole, `None` otherwise (a pole on a vertex does not count).
    pub fn interior_pole(self, cell: u64) -> Option<bool> {
        let [north, south] = match self {
            Self::H3 => {
                let res = CellIndex::try_from(cell).ok()?.resolution();
                h3_pole_cells(res)
            }
            Self::A5 => a5_pole_cells(),
            // The +z and -z cube faces; finer cells meet at the pole as a vertex.
            Self::S2 => [S2CellId::from_face(2).0, S2CellId::from_face(5).0],
            // Four base cells meet at each pole.
            Self::Healpix => return None,
        };
        if cell == north {
            Some(true)
        } else if cell == south {
            Some(false)
        } else {
            None
        }
    }

    /// Index a single WGS84 `(lat, lon)` coordinate in degrees at `res`.
    #[inline]
    pub fn cell_at(self, lat: f64, lon: f64, res: u8) -> Option<u64> {
        if !(-90.0..=90.0).contains(&lat) || !lon.is_finite() {
            return None;
        }
        match self {
            Self::H3 => {
                let r = Resolution::try_from(res).ok()?;
                let ll = LatLng::new(lat, lon).ok()?;
                Some(crate::aggregator::multi_horizon::profile::index(ll, r).into())
            }
            Self::A5 => {
                if res > 30 {
                    return None;
                }
                let pt = a5::core::coordinate_transforms::from_lon_lat(a5::LonLat::new(
                    wrap_lon_180(lon),
                    lat,
                ));
                if a5_near_pole(lat) {
                    crate::aggregator::multi_horizon::profile::a5_forget_last_cell(pt, res);
                }
                crate::aggregator::multi_horizon::profile::index_a5(pt, res)
            }
            Self::S2 | Self::Healpix => {
                if res > self.max_resolution() {
                    return None;
                }
                let mut cell = [0u64];
                match self {
                    Self::S2 => S2Backend::index_all(
                        &mut (),
                        S2Backend::make_point(lon, lat)?,
                        &[res],
                        &mut cell,
                    ),
                    _ => HealpixBackend::index_all(
                        &mut (),
                        HealpixBackend::make_point(lon, lat)?,
                        &[res],
                        &mut cell,
                    ),
                }
                Some(cell[0])
            }
        }
    }

    /// Return `true` if `cell` contains or touches the South Pole (`-90°`), requiring a
    /// conservative `-90.0` southern latitude bound.
    #[inline]
    pub fn is_south_pole_cell(self, cell: u64) -> bool {
        match self {
            Self::H3 => {
                static H3_SOUTH_POLE: OnceLock<[CellIndex; 16]> = OnceLock::new();
                let Ok(idx) = CellIndex::try_from(cell) else {
                    return false;
                };
                let cells = H3_SOUTH_POLE.get_or_init(|| {
                    core::array::from_fn(|r| {
                        LatLng::new(-90.0, 0.0)
                            .unwrap()
                            .to_cell(Resolution::try_from(r as u8).unwrap())
                    })
                });
                cells[u8::from(idx.resolution()) as usize] == idx
            }
            Self::A5 | Self::S2 | Self::Healpix => self.interior_pole(cell) == Some(false),
        }
    }
}

impl fmt::Display for GridKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GridKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
            .ok_or_else(|| format!("Invalid grid system '{s}': expected {}", Self::EXPECTED))
    }
}

/// The resolution-0 A5 cells containing the north and south poles, in that order
/// (finer cells meet at a pole as a vertex).
/// Cached H3 cell IDs enclosing the north and south poles at every resolution `0..=15`.
fn h3_pole_cells(res: Resolution) -> [u64; 2] {
    static H3_POLES: OnceLock<[[u64; 2]; 16]> = OnceLock::new();
    let table = H3_POLES.get_or_init(|| {
        std::array::from_fn(|r| {
            let h3_res = Resolution::try_from(r as u8).expect("valid H3 resolution");
            [90.0, -90.0].map(|lat| u64::from(LatLng::new(lat, 0.0).expect("pole").to_cell(h3_res)))
        })
    });
    table[usize::from(u8::from(res))]
}

/// Resolution-0 A5 cells enclosing the north and south poles.
pub fn a5_pole_cells() -> [u64; 2] {
    static A5_POLES: OnceLock<[u64; 2]> = OnceLock::new();
    *A5_POLES.get_or_init(|| {
        [
            a5::lonlat_to_cell(a5::LonLat::new(0.0, 90.0), 0).expect("north pole a5"),
            a5::lonlat_to_cell(a5::LonLat::new(0.0, -90.0), 0).expect("south pole a5"),
        ]
    })
}

/// Latitudes within this many degrees of a pole (about 110 m) are indexed on A5 without
/// the `a5` crate's last-cell shortcut, which misplaces points within about 1e-5 degrees
/// of a pole (see `profile::a5_forget_last_cell`).
pub const A5_POLE_GUARD_DEG: f64 = 1e-3;

#[inline(always)]
fn a5_near_pole(lat: f64) -> bool {
    lat.abs() > 90.0 - A5_POLE_GUARD_DEG
}

/// Surface area of the authalic sphere in square meters.
const EARTH_AREA_M2: f64 = 5.100_656_217_240_886e14;

use s2::cellid::CellID as S2CellId;

/// Deepest HEALPix depth; a point is indexed once here and shifted to coarser depths.
const HEALPIX_MAX_DEPTH: u8 = healpix::MAX_DEPTH;

/// A bound, in degrees of great-circle arc, on the diameter of a HEALPix cell at depth
/// 0; each depth halves it (see `GridSpec::max_cell_diameter_km`).
pub(crate) const HEALPIX_DIAMETER_DEG: f64 = 128.0;

/// NUNIQ id of nested pixel `pixel` at `depth`: `4 * 4^depth + pixel`.
#[inline(always)]
pub const fn healpix_encode(depth: u8, pixel: u64) -> u64 {
    (4u64 << (2 * depth)) + pixel
}

/// `(depth, nested pixel)` of a NUNIQ id, or `None` if it is not one at depth `0..=29`.
#[inline]
pub const fn healpix_decode(uniq: u64) -> Option<(u8, u64)> {
    // Depth `d` ids fill `[4 * 4^d, 16 * 4^d)`.
    if uniq < 4 || uniq >= 16u64 << (2 * HEALPIX_MAX_DEPTH) {
        return None;
    }
    let depth = ((61 - uniq.leading_zeros()) >> 1) as u8;
    Some((depth, uniq - (4u64 << (2 * depth))))
}

/// Write an unclosed counter-clockwise `(lng, lat)` ring in degrees into `out`, with
/// longitudes wrapped to `[-180, 180]`, and return the vertex count.
///
/// A pole has no longitude (grids report an arbitrary one). A vertex on a pole is
/// replaced by two that run along it between the neighboring vertices' meridians, so
/// the lon/lat ring covers the cell. `ring` holds at most 9 vertices.
fn write_lng_lat_ring(ring: &[(f64, f64)], out: &mut [(f64, f64); 10]) -> usize {
    let m = ring.len().min(9);
    let mut count = 0;
    let mut pole_expanded = false;
    let mut has_antimeridian = false;
    for i in 0..m {
        let lat = ring[i].1.clamp(-90.0, 90.0);
        if !pole_expanded && lat.abs() >= 90.0 - 1e-9 {
            let lng_prev = wrap_lon_180(ring[(i + m - 1) % m].0);
            let lng_next = wrap_lon_180(ring[(i + 1) % m].0);
            has_antimeridian |= lng_prev.abs() == 180.0 || lng_next.abs() == 180.0;
            out[count] = (lng_prev, lat);
            out[count + 1] = (lng_next, lat);
            count += 2;
            pole_expanded = true;
        } else {
            let lng = wrap_lon_180(ring[i].0);
            has_antimeridian |= lng.abs() == 180.0;
            out[count] = (lng, lat);
            count += 1;
        }
    }
    if has_antimeridian {
        // A vertex on the antimeridian is at both -180 and 180. Put it on the side the
        // rest of the cell is on, so a cell that only touches the antimeridian is not
        // taken for one that crosses it.
        let side = |lng: f64| {
            if lng.abs() == 180.0 {
                0.0
            } else {
                lng.signum()
            }
        };
        let east = out[..count].iter().any(|v| side(v.0) > 0.0);
        let west = out[..count].iter().any(|v| side(v.0) < 0.0);
        if east != west {
            let edge = if east { 180.0 } else { -180.0 };
            for v in &mut out[..count] {
                if v.0.abs() == 180.0 {
                    v.0 = edge;
                }
            }
        }
    }
    count
}

/// Normalize a finite longitude (in degrees) into `[-180.0, 180.0]`.
#[inline(always)]
pub fn wrap_lon_180(lon: f64) -> f64 {
    if (-180.0..=180.0).contains(&lon) {
        return lon;
    }
    let wrapped = ((lon + 180.0) % 360.0 + 360.0) % 360.0 - 180.0;
    if wrapped == -180.0 && lon > 0.0 {
        180.0
    } else {
        wrapped
    }
}

thread_local! {
    /// The last A5 cell this thread found valid (0 is never valid). Callers ask for a
    /// cell's center, boundary and resolution in turn, each of which validates it.
    static A5_LAST_VALID: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Check whether `cell` is a valid, canonical A5 cell index at resolution `0..=30`.
#[inline]
pub fn a5_is_valid_cell(cell: u64) -> bool {
    if cell == 0 {
        return false;
    }
    if A5_LAST_VALID.get() == cell {
        return true;
    }
    a5_deserialize_valid(cell).is_some()
}

/// Deserialize `cell` as a canonical A5 cell at resolution `0..=30`, validating once.
#[inline]
fn a5_deserialize_valid(cell: u64) -> Option<a5::A5Cell> {
    if cell == 0 {
        return None;
    }
    let parsed = a5::core::serialization::deserialize(cell).ok()?;
    if A5_LAST_VALID.get() == cell {
        return Some(parsed);
    }
    if !(0..=a5::MAX_RESOLUTION).contains(&parsed.resolution) {
        return None;
    }
    if a5::core::serialization::serialize(&parsed) != Ok(cell) {
        return None;
    }
    A5_LAST_VALID.set(cell);
    Some(parsed)
}

/// Static dispatch backend for the inner pixel scanline walker (`walker.rs`).
pub trait GridBackend: Copy + Send + Sync + 'static {
    /// Projected point representation shared across all resolutions of a sample.
    type Point: Copy;
    /// Per-thread/per-window indexer state.
    type Indexer;

    /// Construct a fresh indexer for the given sorted `resolutions`.
    fn new_indexer(resolutions: &[u8]) -> Self::Indexer;

    /// Validate `(lon, lat)` in degrees and convert to `Self::Point`.
    fn make_point(lon: f64, lat: f64) -> Option<Self::Point>;

    /// Index `point` across all `resolutions`, writing the resulting `u64` cell IDs to `out`.
    fn index_all(
        indexer: &mut Self::Indexer,
        point: Self::Point,
        resolutions: &[u8],
        out: &mut [u64],
    );
}

/// The longitude a scalar walk computes for a column of a constant-latitude row:
/// `c0 + (col_offset + col + dx) * a` in the source CRS, then (for Web Mercator)
/// converted to degrees. Batched rows approximate it by stepping from the first
/// column; samples near a cell boundary are recomputed with this exact formula, so
/// they land in the same cell as the scalar walk.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExactLon {
    pub c0: f64,
    pub a: f64,
    pub col_offset: usize,
    pub dx: f64,
    pub mercator: bool,
}

impl ExactLon {
    /// A row whose column `col` lies at `lon_col0 + col * dlon` exactly.
    #[cfg(test)]
    pub(crate) fn linear(lon_col0: f64, dlon: f64) -> Self {
        Self {
            c0: lon_col0,
            a: dlon,
            col_offset: 0,
            dx: 0.0,
            mercator: false,
        }
    }

    #[inline]
    pub(crate) fn at(&self, col: usize) -> f64 {
        let x = self.c0 + ((self.col_offset + col) as f64 + self.dx) * self.a;
        if self.mercator {
            crate::crs::transformer::web_mercator_lon(x)
        } else {
            x
        }
    }
}

/// Optional row-hoisted & batched indexing for constant-latitude affine-longitude
/// scanlines (`RowBatchBackend::SUPPORTS_ROW_BATCH == true`).
///
/// Backends opt in when indexing at the finest requested resolution supports
/// per-row coordinate hoisting (such as S2 and HEALPix) and coarser requested
/// resolutions can be derived purely by bit masking/shifting (`parents_from_finest`).
pub(crate) trait RowBatchBackend: GridBackend {
    /// Per-row hoisted constants shared across every pixel in a constant-latitude row.
    type RowState: Copy;

    /// Whether this backend implements fast row-hoisted batch indexing.
    const SUPPORTS_ROW_BATCH: bool = false;

    /// Whether [`Self::parents_from_finest`] can derive multiple resolutions from `finest_cell`.
    const SUPPORTS_MULTI_RES_ROW_BATCH: bool = true;

    /// Precompute row-invariant constants for a row at `lat_deg` with column `0` at
    /// `lon_col0_deg` and per-column longitude step `dlon_deg`, indexing at `max_res`.
    /// Returns `None` for singular rows (e.g. near poles or projection transitions).
    #[inline(always)]
    fn prepare_row(
        _indexer: &mut Self::Indexer,
        _lat_deg: f64,
        _lon_col0_deg: f64,
        _dlon_deg: f64,
        _exact: ExactLon,
        _max_res: u8,
    ) -> Option<Self::RowState> {
        None
    }

    /// Index consecutive columns `start_col .. start_col + out.len()` into `out`
    /// at the `max_res` given to [`Self::prepare_row`].
    #[inline(always)]
    fn index_row_batch(
        _indexer: &mut Self::Indexer,
        _state: &Self::RowState,
        _start_col: usize,
        _out: &mut [u64],
    ) {
    }

    /// Derive cell IDs for all sorted/arbitrary `resolutions` from `finest_cell`
    /// (which is at `max_res`), writing into `out`.
    #[inline(always)]
    fn parents_from_finest(_finest_cell: u64, _max_res: u8, _resolutions: &[u8], _out: &mut [u64]) {
    }
}

mod backends;
pub use backends::{A5Backend, A5Indexer, H3Backend, H3Indexer, HealpixBackend, S2Backend};

#[cfg(test)]
mod tests;
