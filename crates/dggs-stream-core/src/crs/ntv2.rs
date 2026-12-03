//! Bounded reader for NTv2 horizontal shift files.
//!
//! A file holds one or more root subgrids, each of which may hold nested,
//! denser child subgrids. A point uses the deepest subgrid that contains it,
//! as PROJ does: the first root (in file order) whose extent contains the
//! point, then recursively the first child of that subgrid containing it.
//! All four subgrid boundaries are inclusive, and a longitude outside a
//! subgrid is tried once more one full turn away, so grids stored across the
//! antimeridian (west longitudes beyond 180 degrees) are usable.
//!
//! The grid is immutable once read. [`CrsTransformer`](super::CrsTransformer)
//! applies it for an explicit `+nadgrids=<file>` PROJ definition.

use std::io::Read;

use crate::error::{DggsStreamError, Result};

const HEADER: usize = 176;
const RECORD: usize = 16;
/// Arc-seconds in 360 degrees.
const FULL_TURN_SECONDS: f64 = 1_296_000.0;
/// Upper bound on the number of subgrids in one file.
pub const MAX_SUBGRIDS: usize = 4096;

fn invalid(message: &str) -> DggsStreamError {
    DggsStreamError::CrsError(format!("invalid NTv2 grid: {message}"))
}

/// Reader adapter keeping a stable FNV-1a digest of every byte read.
struct Digesting<R> {
    inner: R,
    hash: u64,
}

impl<R: Read> Digesting<R> {
    fn read_exact(&mut self, buf: &mut [u8]) -> Result<()> {
        self.inner.read_exact(buf).map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                invalid("file is truncated")
            } else {
                e.into()
            }
        })?;
        for &byte in buf.iter() {
            self.hash ^= u64::from(byte);
            self.hash = self.hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Endian {
    Little,
    Big,
}

impl Endian {
    fn u32(self, b: &[u8]) -> u32 {
        let b = b.try_into().expect("four-byte field");
        match self {
            Self::Little => u32::from_le_bytes(b),
            Self::Big => u32::from_be_bytes(b),
        }
    }
    fn f32(self, b: &[u8]) -> f32 {
        f32::from_bits(self.u32(b))
    }
    fn f64(self, b: &[u8]) -> f64 {
        let b = b.try_into().expect("eight-byte field");
        match self {
            Self::Little => f64::from_le_bytes(b),
            Self::Big => f64::from_be_bytes(b),
        }
    }
}

fn labels(header: &[u8; HEADER], expected: &[&[u8; 8]; 11]) -> Result<()> {
    for (i, name) in expected.iter().enumerate() {
        if &header[i * RECORD..i * RECORD + 8] != name.as_slice() {
            return Err(invalid("unexpected header record"));
        }
    }
    Ok(())
}

/// A shift pair in arc-seconds, using NTv2's positive-west longitude convention.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Ntv2Shift {
    /// Latitude shift, positive north.
    pub latitude_seconds: f32,
    /// Longitude shift, positive west.
    pub longitude_seconds_west: f32,
}

/// One subgrid. Node order is south-to-north, east-to-west.
#[derive(Debug, Clone)]
pub struct Ntv2Subgrid {
    /// Subgrid name (`SUB_NAME`).
    pub name: String,
    /// Index of the parent subgrid in [`Ntv2Grid::subgrids`], `None` for a root.
    pub parent: Option<usize>,
    /// Southern latitude. Bounds and spacing are in arc-seconds; longitude is positive west.
    pub south: f64,
    /// Northern latitude.
    pub north: f64,
    /// Eastern longitude, positive west.
    pub east: f64,
    /// Western longitude, positive west.
    pub west: f64,
    /// Latitude interval.
    pub latitude_step: f64,
    /// Longitude interval.
    pub longitude_step: f64,
    /// Number of rows.
    pub rows: usize,
    /// Number of columns.
    pub columns: usize,
    children: Vec<usize>,
    nodes: Box<[Ntv2Shift]>,
}

impl Ntv2Subgrid {
    /// Return the shift at a row and column, in the file's native order.
    pub fn node(&self, row: usize, column: usize) -> Option<Ntv2Shift> {
        if row >= self.rows || column >= self.columns {
            return None;
        }
        row.checked_mul(self.columns)
            .and_then(|offset| offset.checked_add(column))
            .and_then(|index| self.nodes.get(index))
            .copied()
    }

    /// The point in positive-west arc-seconds if this subgrid contains it,
    /// trying the longitude one full turn away when it falls outside.
    fn locate(&self, west: f64, north: f64) -> Option<f64> {
        if !(north >= self.south && north <= self.north) {
            return None;
        }
        let west = if west < self.east {
            west + FULL_TURN_SECONDS
        } else if west > self.west {
            west - FULL_TURN_SECONDS
        } else {
            west
        };
        (west >= self.east && west <= self.west).then_some(west)
    }

    /// Bilinear shift (west, north) in arc-seconds at a located point.
    fn interpolate(&self, west: f64, north: f64) -> (f64, f64) {
        let row_position = (north - self.south) / self.latitude_step;
        let col_position = (west - self.east) / self.longitude_step;
        let row = (row_position.floor().max(0.0) as usize).min(self.rows - 2);
        let col = (col_position.floor().max(0.0) as usize).min(self.columns - 2);
        let dy = (row_position - row as f64).clamp(0.0, 1.0);
        let dx = (col_position - col as f64).clamp(0.0, 1.0);
        let at = |r: usize, c: usize| self.nodes[r * self.columns + c];
        let (a, b, c, d) = (
            at(row, col),
            at(row, col + 1),
            at(row + 1, col),
            at(row + 1, col + 1),
        );
        let blend = |a: f32, b: f32, c: f32, d: f32| {
            let low = f64::from(a) * (1.0 - dx) + f64::from(b) * dx;
            let high = f64::from(c) * (1.0 - dx) + f64::from(d) * dx;
            low * (1.0 - dy) + high * dy
        };
        (
            blend(
                a.longitude_seconds_west,
                b.longitude_seconds_west,
                c.longitude_seconds_west,
                d.longitude_seconds_west,
            ),
            blend(
                a.latitude_seconds,
                b.latitude_seconds,
                c.latitude_seconds,
                d.latitude_seconds,
            ),
        )
    }
}

/// Immutable NTv2 grid file: its datums and subgrid hierarchy.
#[derive(Debug, Clone)]
pub struct Ntv2Grid {
    /// Source datum name as stored in the overview header (`SYSTEM_F`).
    pub source: String,
    /// Target datum name as stored in the overview header (`SYSTEM_T`).
    pub target: String,
    /// Source ellipsoid semi-major and semi-minor axes in metres (`MAJOR_F`, `MINOR_F`).
    pub source_axes: (f64, f64),
    /// Target ellipsoid semi-major and semi-minor axes in metres (`MAJOR_T`, `MINOR_T`).
    pub target_axes: (f64, f64),
    subgrids: Box<[Ntv2Subgrid]>,
    roots: Box<[usize]>,
    digest: u64,
    max_shift: (f64, f64),
}

fn field_string(bytes: &[u8]) -> Result<String> {
    let s = std::str::from_utf8(bytes).map_err(|_| invalid("non-ASCII name"))?;
    if !s.is_ascii() {
        return Err(invalid("non-ASCII name"));
    }
    Ok(s.trim_matches(|c: char| c == '\0' || c == ' ').to_owned())
}

fn dimension(low: f64, high: f64, step: f64) -> Result<usize> {
    if !low.is_finite() || !high.is_finite() || !step.is_finite() || step <= 0.0 || high <= low {
        return Err(invalid("invalid extent or spacing"));
    }
    let intervals = (high - low) / step;
    let rounded = intervals.round();
    if !intervals.is_finite()
        || (intervals - rounded).abs() > 1e-7
        || rounded > u32::MAX as f64 - 1.0
    {
        return Err(invalid("extent does not match spacing"));
    }
    Ok(rounded as usize + 1)
}

fn axes(major: f64, minor: f64) -> Result<(f64, f64)> {
    // Every Earth ellipsoid in use lies well within these limits.
    let plausible = |v: f64| v.is_finite() && (6_000_000.0..=7_000_000.0).contains(&v);
    if !plausible(major) || !plausible(minor) || minor > major {
        return Err(invalid("implausible ellipsoid axes"));
    }
    Ok((major, minor))
}

impl Ntv2Grid {
    /// Read an NTv2 file holding at most `max_nodes` nodes over all subgrids.
    /// Rejects malformed metadata, unknown or later-declared parents,
    /// duplicate subgrid names and non-finite shifts.
    pub fn read(input: impl Read, max_nodes: usize) -> Result<Self> {
        let mut input = Digesting {
            inner: input,
            hash: 0xcbf2_9ce4_8422_2325,
        };
        let mut overview = [0u8; HEADER];
        input.read_exact(&mut overview)?;
        labels(
            &overview,
            &[
                b"NUM_OREC",
                b"NUM_SREC",
                b"NUM_FILE",
                b"GS_TYPE ",
                b"VERSION ",
                b"SYSTEM_F",
                b"SYSTEM_T",
                b"MAJOR_F ",
                b"MINOR_F ",
                b"MAJOR_T ",
                b"MINOR_T ",
            ],
        )?;
        let endian = if u32::from_le_bytes(overview[8..12].try_into().unwrap()) == 11 {
            Endian::Little
        } else if u32::from_be_bytes(overview[8..12].try_into().unwrap()) == 11 {
            Endian::Big
        } else {
            return Err(invalid("invalid overview record count"));
        };
        if endian.u32(&overview[24..28]) != 11 {
            return Err(invalid("subgrid headers must have 11 records"));
        }
        let count = endian.u32(&overview[40..44]) as usize;
        if count == 0 || count > MAX_SUBGRIDS {
            return Err(invalid("subgrid count is zero or exceeds the limit"));
        }
        if field_string(&overview[56..64])? != "SECONDS" {
            return Err(invalid("only arc-second grids are supported"));
        }
        let source = field_string(&overview[88..96])?;
        let target = field_string(&overview[104..112])?;
        if source.is_empty() || target.is_empty() {
            return Err(invalid("source and target datums are required"));
        }
        let source_axes = axes(
            endian.f64(&overview[120..128]),
            endian.f64(&overview[136..144]),
        )?;
        let target_axes = axes(
            endian.f64(&overview[152..160]),
            endian.f64(&overview[168..176]),
        )?;

        let mut subgrids: Vec<Ntv2Subgrid> = Vec::new();
        let mut roots = Vec::new();
        let mut total_nodes = 0usize;
        let mut max_shift = (0.0f64, 0.0f64);
        for _ in 0..count {
            let mut header = [0u8; HEADER];
            input.read_exact(&mut header)?;
            labels(
                &header,
                &[
                    b"SUB_NAME",
                    b"PARENT  ",
                    b"CREATED ",
                    b"UPDATED ",
                    b"S_LAT   ",
                    b"N_LAT   ",
                    b"E_LONG  ",
                    b"W_LONG  ",
                    b"LAT_INC ",
                    b"LONG_INC",
                    b"GS_COUNT",
                ],
            )?;
            let name = field_string(&header[8..16])?;
            if name.is_empty() || subgrids.iter().any(|s| s.name == name) {
                return Err(invalid("subgrid names must be present and unique"));
            }
            let parent_name = field_string(&header[24..32])?;
            // A parent must precede its children, as PROJ requires; this
            // also rules out cycles.
            let parent = if parent_name.eq_ignore_ascii_case("NONE") {
                None
            } else {
                Some(
                    subgrids
                        .iter()
                        .position(|s| s.name == parent_name)
                        .ok_or_else(|| invalid("subgrid parent is unknown or declared later"))?,
                )
            };
            let south = endian.f64(&header[72..80]);
            let north = endian.f64(&header[88..96]);
            let east = endian.f64(&header[104..112]);
            let west = endian.f64(&header[120..128]);
            let latitude_step = endian.f64(&header[136..144]);
            let longitude_step = endian.f64(&header[152..160]);
            if south < -324_000.0
                || north > 324_000.0
                || east < -FULL_TURN_SECONDS
                || west > FULL_TURN_SECONDS
                || west - east > FULL_TURN_SECONDS
            {
                return Err(invalid("extent outside geographic domain"));
            }
            let rows = dimension(south, north, latitude_step)?;
            let columns = dimension(east, west, longitude_step)?;
            if rows < 2 || columns < 2 {
                return Err(invalid("subgrid must have at least two rows and columns"));
            }
            let nodes_here = rows
                .checked_mul(columns)
                .ok_or_else(|| invalid("node count overflow"))?;
            total_nodes = total_nodes
                .checked_add(nodes_here)
                .ok_or_else(|| invalid("node count overflow"))?;
            if nodes_here != endian.u32(&header[168..172]) as usize || total_nodes > max_nodes {
                return Err(invalid("node count mismatch or limit exceeded"));
            }
            let mut nodes = Vec::new();
            nodes
                .try_reserve_exact(nodes_here)
                .map_err(|_| invalid("node allocation failed"))?;
            for _ in 0..nodes_here {
                let mut raw = [0u8; RECORD];
                input.read_exact(&mut raw)?;
                let latitude_seconds = endian.f32(&raw[0..4]);
                let longitude_seconds_west = endian.f32(&raw[4..8]);
                if !latitude_seconds.is_finite() || !longitude_seconds_west.is_finite() {
                    return Err(invalid("non-finite node shift"));
                }
                max_shift.0 = max_shift.0.max(f64::from(longitude_seconds_west.abs()));
                max_shift.1 = max_shift.1.max(f64::from(latitude_seconds.abs()));
                nodes.push(Ntv2Shift {
                    latitude_seconds,
                    longitude_seconds_west,
                });
            }
            let index = subgrids.len();
            match parent {
                Some(p) => subgrids[p].children.push(index),
                None => roots.push(index),
            }
            subgrids.push(Ntv2Subgrid {
                name,
                parent,
                south,
                north,
                east,
                west,
                latitude_step,
                longitude_step,
                rows,
                columns,
                children: Vec::new(),
                nodes: nodes.into_boxed_slice(),
            });
        }
        Ok(Self {
            source,
            target,
            source_axes,
            target_axes,
            subgrids: subgrids.into_boxed_slice(),
            roots: roots.into_boxed_slice(),
            digest: input.hash,
            max_shift,
        })
    }

    /// All subgrids, in file order.
    pub fn subgrids(&self) -> &[Ntv2Subgrid] {
        &self.subgrids
    }

    /// A stable 64-bit digest (FNV-1a) of the bytes the grid was read from.
    pub fn digest(&self) -> u64 {
        self.digest
    }

    /// The largest absolute (longitude, latitude) node shift over all
    /// subgrids, in arc-seconds. Bilinear interpolation stays between node
    /// values, so no point moves further than this along either axis.
    pub fn max_shift_seconds(&self) -> (f64, f64) {
        self.max_shift
    }

    /// The subgrid used at longitude and latitude in degrees (positive east),
    /// with the point in that subgrid's positive-west arc-seconds.
    fn locate(&self, lon: f64, lat: f64) -> Result<(&Ntv2Subgrid, f64, f64)> {
        if !lon.is_finite() || !lat.is_finite() {
            return Err(invalid("non-finite coordinate"));
        }
        let (west, north) = (-lon * 3600.0, lat * 3600.0);
        let mut candidates: &[usize] = &self.roots;
        let mut found = None;
        while let Some((grid, w)) = candidates.iter().find_map(|&i| {
            self.subgrids[i]
                .locate(west, north)
                .map(|w| (&self.subgrids[i], w))
        }) {
            found = Some((grid, w));
            candidates = &grid.children;
        }
        found
            .map(|(grid, w)| (grid, w, north))
            .ok_or_else(|| invalid("coordinate outside grid coverage"))
    }

    /// The index in [`Self::subgrids`] of the subgrid used at a point in degrees.
    pub fn subgrid_at(&self, lon: f64, lat: f64) -> Result<usize> {
        let (grid, ..) = self.locate(lon, lat)?;
        Ok(self
            .subgrids
            .iter()
            .position(|s| std::ptr::eq(s, grid))
            .expect("located subgrid belongs to this grid"))
    }

    /// Bilinearly interpolate a horizontal shift at longitude and latitude in
    /// degrees, as (west, north) arc-seconds.
    ///
    /// The input is on the grid's source datum. Longitudes use the conventional
    /// positive-east sign; NTv2 grid longitudes are positive west. Points
    /// outside every subgrid are rejected.
    pub fn interpolate(&self, lon: f64, lat: f64) -> Result<(f64, f64)> {
        let (grid, west, north) = self.locate(lon, lat)?;
        Ok(grid.interpolate(west, north))
    }

    /// Apply the source-to-target grid shift to longitude and latitude in degrees.
    pub fn forward(&self, lon: f64, lat: f64) -> Result<(f64, f64)> {
        let (west_shift, lat_shift) = self.interpolate(lon, lat)?;
        Ok((lon - west_shift / 3600.0, lat + lat_shift / 3600.0))
    }

    /// Invert a shift with a bounded fixed-point iteration.
    ///
    /// Each trial coordinate selects its own subgrid, so an inverse may cross
    /// from a child into its parent. The target and each trial coordinate must
    /// lie within the grid's coverage; this conservative restriction can reject
    /// valid inverse points at the outer boundary. Convergence uses a 1e-11
    /// degree residual.
    pub fn inverse(&self, lon: f64, lat: f64) -> Result<(f64, f64)> {
        const TOLERANCE: f64 = 1e-11;
        const MAX_ITERATIONS: usize = 20;
        let (mut x, mut y) = (lon, lat);
        for _ in 0..MAX_ITERATIONS {
            let (west_shift, lat_shift) = self.interpolate(x, y)?;
            let next_x = lon + west_shift / 3600.0;
            let next_y = lat - lat_shift / 3600.0;
            if (next_x - x).abs().max((next_y - y).abs()) <= TOLERANCE {
                let (out_x, out_y) = self.forward(next_x, next_y)?;
                if (out_x - lon).abs().max((out_y - lat).abs()) <= TOLERANCE {
                    return Ok((next_x, next_y));
                }
            }
            (x, y) = (next_x, next_y);
        }
        Err(invalid("inverse grid shift did not converge"))
    }
}

/// Test fixtures for NTv2 files, shared with the CRS transformer tests.
#[cfg(test)]
pub(crate) mod fixture {
    use super::{HEADER, RECORD};

    /// A subgrid to write: name, parent, (S, N, E, W, lat step, lon step) in
    /// arc-seconds (positive west), and node (lat, west-lon) shifts in native order.
    pub struct Sub<'a> {
        pub name: &'a str,
        pub parent: &'a str,
        pub extent: [f64; 6],
        pub nodes: Vec<(f32, f32)>,
    }

    /// Clarke 1866 source axes and GRS80 target axes.
    pub const CLRK66_TO_GRS80: [f64; 4] = [6378206.4, 6356583.8, 6378137.0, 6356752.314140356];

    pub fn write(big: bool, axes: [f64; 4], subgrids: &[Sub<'_>]) -> Vec<u8> {
        let int = |v: u32| {
            if big {
                v.to_be_bytes()
            } else {
                v.to_le_bytes()
            }
        };
        let double = |v: f64| {
            if big {
                v.to_be_bytes()
            } else {
                v.to_le_bytes()
            }
        };
        let float = |v: f32| {
            if big {
                v.to_be_bytes()
            } else {
                v.to_le_bytes()
            }
        };
        let text = |s: &str| {
            let mut b = [b' '; 8];
            b[..s.len()].copy_from_slice(s.as_bytes());
            b
        };
        let mut data = Vec::new();
        let record = |data: &mut Vec<u8>, key: &str, value: [u8; 8]| {
            data.extend_from_slice(&text(key));
            data.extend_from_slice(&value);
        };
        let int8 = |v: u32| {
            let mut b = [0u8; 8];
            b[..4].copy_from_slice(&int(v));
            b
        };
        record(&mut data, "NUM_OREC", int8(11));
        record(&mut data, "NUM_SREC", int8(11));
        record(&mut data, "NUM_FILE", int8(subgrids.len() as u32));
        record(&mut data, "GS_TYPE", text("SECONDS"));
        record(&mut data, "VERSION", text("TEST"));
        record(&mut data, "SYSTEM_F", text("SRC"));
        record(&mut data, "SYSTEM_T", text("DST"));
        for (key, value) in ["MAJOR_F", "MINOR_F", "MAJOR_T", "MINOR_T"]
            .iter()
            .zip(axes)
        {
            record(&mut data, key, double(value));
        }
        for sub in subgrids {
            record(&mut data, "SUB_NAME", text(sub.name));
            record(&mut data, "PARENT", text(sub.parent));
            record(&mut data, "CREATED", text("20261203"));
            record(&mut data, "UPDATED", text("20261203"));
            for (key, value) in ["S_LAT", "N_LAT", "E_LONG", "W_LONG", "LAT_INC", "LONG_INC"]
                .iter()
                .zip(sub.extent)
            {
                record(&mut data, key, double(value));
            }
            record(&mut data, "GS_COUNT", int8(sub.nodes.len() as u32));
            for &(lat, lon) in &sub.nodes {
                let mut raw = [0u8; RECORD];
                raw[0..4].copy_from_slice(&float(lat));
                raw[4..8].copy_from_slice(&float(lon));
                data.extend_from_slice(&raw);
            }
        }
        data.extend_from_slice(&text("END"));
        data.extend_from_slice(&[0u8; 8]);
        debug_assert!(data.len() >= HEADER);
        data
    }

    /// The one-degree, single-subgrid grid used by the PROJ golden values:
    /// node shifts (0.5, 0), (1.5, -1), (2.5, -2), (3.5, -3).
    pub fn single(big: bool) -> Vec<u8> {
        write(
            big,
            [6378137.0, 6356752.0, 6378137.0, 6356752.0],
            &[Sub {
                name: "ROOT",
                parent: "NONE",
                extent: [0.0, 3600.0, 0.0, 3600.0, 3600.0, 3600.0],
                nodes: (0..4).map(|i| (i as f32 + 0.5, -(i as f32))).collect(),
            }],
        )
    }

    /// Two roots and a nested child, on Clarke 1866 to GRS80 axes:
    /// `ROOT` covers 0..2 N, 2 W..0 at 1 degree; `CHILD` covers 0.5..1.5 N,
    /// 1.5 W..0.5 W at 0.5 degree; `EAST` covers 0..1 N, 0..1 E at 1 degree.
    pub fn nested(big: bool) -> Vec<u8> {
        let shifts = |rows: usize, cols: usize, lat0: f32, lon0: f32| -> Vec<(f32, f32)> {
            (0..rows)
                .flat_map(|r| {
                    (0..cols).map(move |c| {
                        (
                            lat0 + 0.25 * r as f32 + 0.125 * c as f32,
                            lon0 - 0.5 * r as f32 + 0.375 * c as f32,
                        )
                    })
                })
                .collect()
        };
        write(
            big,
            CLRK66_TO_GRS80,
            &[
                Sub {
                    name: "ROOT",
                    parent: "NONE",
                    extent: [0.0, 7200.0, 0.0, 7200.0, 3600.0, 3600.0],
                    nodes: shifts(3, 3, 1.0, 2.0),
                },
                Sub {
                    name: "EAST",
                    parent: "NONE",
                    extent: [0.0, 3600.0, -3600.0, 0.0, 3600.0, 3600.0],
                    nodes: shifts(2, 2, -1.0, -2.0),
                },
                Sub {
                    name: "CHILD",
                    parent: "ROOT",
                    extent: [1800.0, 5400.0, 1800.0, 5400.0, 1800.0, 1800.0],
                    nodes: shifts(3, 3, 4.0, -3.0),
                },
            ],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::fixture::{nested, single, write, Sub, CLRK66_TO_GRS80};
    use super::*;

    #[test]
    fn reads_both_byte_orders_and_preserves_native_node_order() {
        for big in [false, true] {
            let grid = Ntv2Grid::read(&single(big)[..], 4).unwrap();
            assert_eq!((grid.source.as_str(), grid.target.as_str()), ("SRC", "DST"));
            let root = &grid.subgrids()[0];
            assert_eq!((root.rows, root.columns), (2, 2));
            assert_eq!(root.node(0, 0).unwrap().latitude_seconds, 0.5);
            assert_eq!(root.node(1, 1).unwrap().longitude_seconds_west, -3.0);
            assert!(root.node(0, 2).is_none());
            assert!(root.node(2, 0).is_none());
            assert_eq!(
                grid.digest(),
                Ntv2Grid::read(&single(big)[..], 4).unwrap().digest()
            );
        }
        assert_ne!(
            Ntv2Grid::read(&single(false)[..], 4).unwrap().digest(),
            Ntv2Grid::read(&single(true)[..], 4).unwrap().digest()
        );
    }

    #[test]
    fn interpolates_nodes_edges_and_interior_with_ntv2_longitude_sign() {
        for big in [false, true] {
            let grid = Ntv2Grid::read(&single(big)[..], 4).unwrap();
            // Native layout: southwest is row 0, column 1; southeast is column 0.
            assert_eq!(grid.interpolate(0.0, 0.0).unwrap(), (0.0, 0.5));
            assert_eq!(grid.interpolate(-1.0, 0.0).unwrap(), (-1.0, 1.5));
            assert_eq!(grid.interpolate(0.0, 1.0).unwrap(), (-2.0, 2.5));
            assert_eq!(grid.interpolate(-1.0, 1.0).unwrap(), (-3.0, 3.5));
            assert_eq!(grid.interpolate(-0.5, 0.5).unwrap(), (-1.5, 2.0));
            let (lon, lat) = grid.forward(-0.5, 0.5).unwrap();
            assert!((lon - (-0.5 + 1.5 / 3600.0)).abs() < 1e-12);
            assert!((lat - (0.5 + 2.0 / 3600.0)).abs() < 1e-12);
            let (back_lon, back_lat) = grid.inverse(lon, lat).unwrap();
            assert!((back_lon + 0.5).abs() < 1e-11);
            assert!((back_lat - 0.5).abs() < 1e-11);
        }
    }

    #[test]
    fn inverse_reports_nonconvergent_grid() {
        let nodes = (0..4)
            .map(|i| (if i < 2 { -1800.0 } else { 1800.0 }, 0.0))
            .collect();
        let data = write(
            false,
            CLRK66_TO_GRS80,
            &[Sub {
                name: "ROOT",
                parent: "NONE",
                extent: [0.0, 3600.0, 0.0, 3600.0, 3600.0, 3600.0],
                nodes,
            }],
        );
        let grid = Ntv2Grid::read(&data[..], 4).unwrap();
        let error = grid.inverse(-0.5, 0.6).unwrap_err().to_string();
        assert!(error.contains("did not converge"), "{error}");
    }

    #[test]
    fn horizontal_shift_matches_proj_golden_values() {
        // Generated by scripts/generate_ntv2_proj_golden.py with PROJ 9.6.0
        // (single) and 9.8.1 (nested). Each case is a source point and PROJ's
        // shifted point; the inverse starts from PROJ's output, so it does not
        // reuse our forward result as an oracle.
        let single_reference = [
            (-0.5, 0.5, -0.4995833333304815, 0.5005555555571868),
            (-0.25, 0.75, -0.24951388888013357, 0.7506250000026494),
            (-0.75, 0.25, -0.7496527777743156, 0.25048611110846736),
        ];
        let nested_reference = include!("ntv2_nested_golden.in");
        for big in [false, true] {
            for (data, reference) in [
                (single(big), &single_reference[..]),
                (nested(big), &nested_reference[..]),
            ] {
                let grid = Ntv2Grid::read(&data[..], 64).unwrap();
                for &(lon, lat, expected_lon, expected_lat) in reference {
                    let (actual_lon, actual_lat) = grid.forward(lon, lat).unwrap();
                    assert!((actual_lon - expected_lon).abs() < 5e-11, "{lon} {lat}");
                    assert!((actual_lat - expected_lat).abs() < 5e-11, "{lon} {lat}");
                    let (inverse_lon, inverse_lat) =
                        grid.inverse(expected_lon, expected_lat).unwrap();
                    assert!((inverse_lon - lon).abs() < 5e-11, "{lon} {lat}");
                    assert!((inverse_lat - lat).abs() < 5e-11, "{lon} {lat}");
                }
            }
        }
    }

    #[test]
    fn selects_the_deepest_subgrid_with_roots_in_file_order() {
        let grid = Ntv2Grid::read(&nested(false)[..], 64).unwrap();
        let names: Vec<_> = grid.subgrids().iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["ROOT", "EAST", "CHILD"]);
        assert_eq!(grid.subgrids()[2].parent, Some(0));
        let at = |lon, lat| names[grid.subgrid_at(lon, lat).unwrap()];
        assert_eq!(at(-1.0, 1.0), "CHILD");
        // Child boundaries are inclusive.
        assert_eq!(at(-0.5, 0.5), "CHILD");
        assert_eq!(at(-1.5, 1.5), "CHILD");
        assert_eq!(at(-0.25, 1.75), "ROOT");
        assert_eq!(at(0.5, 0.5), "EAST");
        // On the shared meridian the first root in file order wins.
        assert_eq!(at(0.0, 0.5), "ROOT");
        assert!(grid.subgrid_at(0.5, 1.5).is_err());
        assert!(grid.subgrid_at(-2.5, 1.0).is_err());
    }

    #[test]
    fn longitudes_wrap_once_around_the_globe() {
        // A grid stored from 179 to 181 degrees west, i.e. across the antimeridian.
        let data = write(
            false,
            CLRK66_TO_GRS80,
            &[Sub {
                name: "ROOT",
                parent: "NONE",
                extent: [0.0, 3600.0, 644_400.0, 651_600.0, 3600.0, 3600.0],
                nodes: (0..6).map(|i| (i as f32, 0.0)).collect(),
            }],
        );
        let grid = Ntv2Grid::read(&data[..], 6).unwrap();
        // 180.5 W is 179.5 E.
        let east = grid.interpolate(179.5, 0.0).unwrap();
        let west = grid.interpolate(-180.5, 0.0).unwrap();
        assert_eq!(east, west);
        assert_eq!(east.1, 1.5);
        assert!(grid.interpolate(178.5, 0.0).is_err());
    }

    #[test]
    fn rejects_outside_and_nonfinite_coordinates() {
        let grid = Ntv2Grid::read(&single(false)[..], 4).unwrap();
        for (lon, lat) in [
            (0.0001, 0.5),
            (-1.0001, 0.5),
            (-0.5, -0.0001),
            (-0.5, 1.0001),
            (f64::NAN, 0.5),
            (-0.5, f64::INFINITY),
        ] {
            assert!(grid.forward(lon, lat).is_err());
            assert!(grid.inverse(lon, lat).is_err());
        }
    }

    #[test]
    fn rejects_malformed_truncated_and_oversized_files() {
        let data = single(false);
        let nodes_end = HEADER * 2 + RECORD * 4;
        for end in [0, HEADER - 1, HEADER, HEADER * 2 - 1, nodes_end - 1] {
            assert!(Ntv2Grid::read(&data[..end], 4).is_err());
        }
        // The END record is not required.
        assert!(Ntv2Grid::read(&data[..nodes_end], 4).is_ok());
        assert!(Ntv2Grid::read(&data[..], 3).is_err());
        for offset in [0, HEADER, HEADER + 64] {
            let mut bad = data.clone();
            bad[offset] ^= 0x40;
            assert!(Ntv2Grid::read(&bad[..], 4).is_err());
        }
        let patch = |offset: usize, bytes: &[u8]| {
            let mut bad = data.clone();
            bad[offset..offset + bytes.len()].copy_from_slice(bytes);
            Ntv2Grid::read(&bad[..], 64)
        };
        // Subgrid count 0, more subgrids than present, more than the limit.
        assert!(patch(40, &0u32.to_le_bytes()).is_err());
        assert!(patch(40, &2u32.to_le_bytes()).is_err());
        assert!(patch(40, &(MAX_SUBGRIDS as u32 + 1).to_le_bytes()).is_err());
        assert!(patch(HEADER + 136, &0.0_f64.to_le_bytes()).is_err());
        assert!(patch(HEADER + 168, &3u32.to_le_bytes()).is_err());
        assert!(patch(HEADER * 2, &f32::NAN.to_le_bytes()).is_err());
        // Implausible ellipsoid axes, and a minor axis above the major.
        assert!(patch(120, &0.0_f64.to_le_bytes()).is_err());
        assert!(patch(168, &6_400_000.0_f64.to_le_bytes()).is_err());
        // A root must name NONE as its parent.
        assert!(patch(HEADER + 24, b"MISSING ").is_err());
    }

    #[test]
    fn rejects_bad_hierarchies_and_limits_total_nodes() {
        let sub = |name, parent| Sub {
            name,
            parent,
            extent: [0.0, 3600.0, 0.0, 3600.0, 3600.0, 3600.0],
            nodes: vec![(0.0, 0.0); 4],
        };
        let read =
            |subs: &[Sub<'_>], max| Ntv2Grid::read(&write(false, CLRK66_TO_GRS80, subs)[..], max);
        assert!(read(&[sub("A", "NONE"), sub("B", "A")], 8).is_ok());
        // A one-row subgrid (extent much smaller than its spacing) cannot interpolate.
        let thin = Sub {
            name: "A",
            parent: "NONE",
            extent: [0.0, 1e-9, 0.0, 3600.0, 3600.0, 3600.0],
            nodes: vec![(0.0, 0.0); 2],
        };
        let error = read(&[thin], 8).unwrap_err().to_string();
        assert!(error.contains("at least two rows"), "{error}");
        // The node limit counts every subgrid.
        assert!(read(&[sub("A", "NONE"), sub("B", "A")], 7).is_err());
        // A child before its parent, an unknown parent, a duplicate name.
        assert!(read(&[sub("B", "A"), sub("A", "NONE")], 8).is_err());
        assert!(read(&[sub("A", "NONE"), sub("B", "C")], 8).is_err());
        assert!(read(&[sub("A", "NONE"), sub("A", "NONE")], 8).is_err());
    }
}
