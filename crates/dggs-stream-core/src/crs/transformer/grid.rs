//! Datum shifts from an explicit, local NTv2 grid file (`+nadgrids=<file>`).
//!
//! The transformation follows PROJ's legacy `+nadgrids` semantics: the source
//! definition is inverse-projected to geographic coordinates on its own
//! ellipsoid, the grid shifts them to the grid's target datum, and that datum
//! is taken as WGS84. Only grids whose target ellipsoid is WGS84 or GRS80 are
//! accepted, so the result is WGS84 under the same metre-level approximation
//! already applied to NAD83, ETRS89 and GDA2020. The grid's source ellipsoid
//! must match the definition's.
//!
//! Grid files are never searched for or downloaded: the value must name one
//! readable NTv2 file, absolute or relative to the working directory. When the
//! raster was opened through a [`RemoteSourceFactory`] (an engine's own file
//! system, such as DuckDB's), the grid is read through that factory too, so
//! the engine's access controls apply to it as they do to the raster. Loaded
//! grids are immutable and shared between transformers through a cache of
//! weak references, so a mosaic of many tiles reads a grid once while it is in
//! use, and nothing stays resident after the last transformer drops.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::SystemTime;

use proj4rs::proj::Proj;

use crate::crs::ntv2::Ntv2Grid;
use crate::error::{DggsStreamError, Result};
use crate::raster::http_range::{RemoteHttpSource, RemoteSourceFactory};

/// Upper bound on the nodes of one grid file over all its subgrids
/// (8 bytes each in memory, 128 MiB in all). National grids are well below it.
pub const MAX_GRID_NODES: usize = 1 << 24;

/// Semi-axis tolerance, in metres, when comparing a grid's ellipsoids with a
/// definition's. Distinct ellipsoids in use differ by far more; variants that
/// differ by less (GRS80 and WGS84) are the same surface for this purpose.
const AXIS_TOLERANCE_M: f64 = 0.1;
const WGS84_AXES: (f64, f64) = (6378137.0, 6356752.314245179);

fn error(message: String) -> DggsStreamError {
    DggsStreamError::CrsError(message)
}

/// A loaded grid and the file it came from.
#[derive(Debug, Clone)]
pub struct DatumGrid {
    grid: Arc<Ntv2Grid>,
    path: PathBuf,
}

impl DatumGrid {
    /// The grid.
    pub fn grid(&self) -> &Ntv2Grid {
        &self.grid
    }

    /// The file the grid was read from, as named in the definition.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Shift source-datum (lon, lat) degrees to WGS84.
    pub(super) fn forward(&self, lon: f64, lat: f64) -> Result<(f64, f64)> {
        self.grid.forward(lon, lat).map_err(|e| {
            error(format!(
                "grid shift ({}) failed at ({lon}, {lat}): {e}",
                self.path.display()
            ))
        })
    }

    /// Shift WGS84 (lon, lat) degrees back to the source datum.
    pub(super) fn inverse(&self, lon: f64, lat: f64) -> Result<(f64, f64)> {
        self.grid.inverse(lon, lat).map_err(|e| {
            error(format!(
                "inverse grid shift ({}) failed at ({lon}, {lat}): {e}",
                self.path.display()
            ))
        })
    }
}

/// The raw (case-preserved) value of `+nadgrids`, if any.
pub(super) fn nadgrids_value(src_proj: &str) -> Option<&str> {
    src_proj.split_whitespace().find_map(|t| {
        let (key, value) = t.trim_start_matches('+').split_once('=')?;
        key.eq_ignore_ascii_case("nadgrids").then_some(value)
    })
}

/// Whether a `+nadgrids` value requests a grid file (rather than `@null` or nothing).
pub(super) fn requests_grid(value: &str) -> bool {
    !value.is_empty() && !value.eq_ignore_ascii_case("@null")
}

/// The ellipsoid a datum without a shift of its own stands for when a grid
/// replaces its transformation.
fn datum_ellipsoid(datum: &str) -> Option<&'static str> {
    match datum {
        "nad27" => Some("clrk66"),
        "nad83" => Some("GRS80"),
        "wgs84" => Some("WGS84"),
        _ => None,
    }
}

/// Load the grid a definition names and return it with the definition
/// rewritten for proj4rs: `+nadgrids` removed, and a `+datum` replaced by its
/// ellipsoid so proj4rs applies no datum shift of its own.
pub(super) fn prepare(
    src_proj: &str,
    value: &str,
    source: Option<&RemoteSourceFactory>,
) -> Result<(DatumGrid, String)> {
    if value.contains(',') {
        return Err(error(format!(
            "+nadgrids={value}: name exactly one NTv2 grid file; grid lists are not supported"
        )));
    }
    if value.starts_with('@') {
        return Err(error(format!(
            "+nadgrids={value}: optional grids (@) are not supported, because a missing grid \
             would silently skip the shift; name a required local NTv2 file"
        )));
    }
    let tokens = super::tokenize_proj_string(src_proj);
    if tokens.contains_key("towgs84") {
        return Err(error(
            "+nadgrids cannot be combined with +towgs84; give one datum transformation".into(),
        ));
    }
    let datum_ellps = match tokens.get("datum") {
        None => None,
        Some(d) => Some(datum_ellipsoid(d).ok_or_else(|| {
            error(format!(
                "+nadgrids cannot be combined with +datum={d}, which carries its own shift; \
                 give the ellipsoid (+ellps=...) instead"
            ))
        })?),
    };
    let mut kept: Vec<String> = src_proj
        .split_whitespace()
        .filter(|t| {
            let key = t.trim_start_matches('+').split('=').next().unwrap_or("");
            !key.eq_ignore_ascii_case("nadgrids") && !key.eq_ignore_ascii_case("datum")
        })
        .map(str::to_owned)
        .collect();
    // As in proj4rs, the datum's ellipsoid applies unless `+ellps` or `+R`
    // replaces it; `+a` and shape tokens only override its values.
    let replaced = tokens.contains_key("ellps") || tokens.contains_key("r");
    if let (Some(ellps), false) = (datum_ellps, replaced) {
        kept.push(format!("+ellps={ellps}"));
    }
    let definition = kept.join(" ");

    let grid = match source {
        Some(factory) => load_through(factory, value)?,
        None => load(Path::new(value))?,
    };
    check_ellipsoids(&grid, &definition)?;
    Ok((
        DatumGrid {
            grid,
            path: PathBuf::from(value),
        },
        definition,
    ))
}

/// A local file by canonical path, length and modification time, or a path
/// as one factory (and its clones) opens it. Factories have no modification
/// times; a grid read through one is shared by the transformers of that
/// factory only, which an engine creates per query.
#[derive(PartialEq, Eq, Hash)]
enum CacheKey {
    Local(PathBuf, u64, Option<SystemTime>),
    Factory(u64, String),
}

fn cache() -> &'static Mutex<HashMap<CacheKey, Weak<Ntv2Grid>>> {
    static CACHE: OnceLock<Mutex<HashMap<CacheKey, Weak<Ntv2Grid>>>> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Read a grid file, or share one already loaded from the same unchanged file.
fn load(path: &Path) -> Result<Arc<Ntv2Grid>> {
    let unreadable = |e: std::io::Error| {
        error(format!(
            "NTv2 grid file '{}' could not be read: {e} (grid files are not searched for or \
             downloaded; give a local path)",
            path.display()
        ))
    };
    let canonical = std::fs::canonicalize(path).map_err(unreadable)?;
    let metadata = std::fs::metadata(&canonical).map_err(unreadable)?;
    if !metadata.is_file() {
        return Err(error(format!(
            "NTv2 grid path '{}' is not a file",
            path.display()
        )));
    }
    let key = CacheKey::Local(canonical.clone(), metadata.len(), metadata.modified().ok());
    cached(key, &path.display().to_string(), || {
        let file = std::fs::File::open(&canonical).map_err(unreadable)?;
        Ok(std::io::BufReader::new(file))
    })
}

/// Read a grid file through a factory, or share one this factory already read.
fn load_through(factory: &RemoteSourceFactory, path: &str) -> Result<Arc<Ntv2Grid>> {
    let key = CacheKey::Factory(factory.id(), path.to_owned());
    cached(key, path, || {
        let source = factory.open(path).map_err(|e| {
            error(format!(
                "NTv2 grid file '{path}' could not be opened through the raster's file system: \
                 {e} (grid files are not searched for or downloaded)"
            ))
        })?;
        let block = source.block_size();
        Ok(std::io::BufReader::with_capacity(
            block,
            SourceReader { source, offset: 0 },
        ))
    })
}

/// The cached grid for key, or the grid `open` reads, cached under key.
fn cached<R: std::io::Read>(
    key: CacheKey,
    name: &str,
    open: impl FnOnce() -> Result<R>,
) -> Result<Arc<Ntv2Grid>> {
    if let Some(grid) = cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .and_then(Weak::upgrade)
    {
        return Ok(grid);
    }
    let grid = Ntv2Grid::read(open()?, MAX_GRID_NODES)
        .map_err(|e| error(format!("'{name}' is not a usable NTv2 (.gsb) grid: {e}")))?;
    let grid = Arc::new(grid);
    let mut cache = cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.retain(|_, weak| weak.strong_count() > 0);
    cache.insert(key, Arc::downgrade(&grid));
    Ok(grid)
}

/// Sequential reads over a factory's byte source, through its block cache.
struct SourceReader {
    source: Arc<RemoteHttpSource>,
    offset: u64,
}

impl std::io::Read for SourceReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // Stay within one block so each read is one cached block fetch.
        let block = self.source.block_size() as u64;
        let room = (block - self.offset % block) as usize;
        let len = buf.len().min(room);
        let n = self
            .source
            .read_range_into(self.offset, &mut buf[..len])
            .map_err(std::io::Error::other)?;
        self.offset += n as u64;
        Ok(n)
    }
}

/// The semi-axes of a definition's ellipsoid, measured through proj4rs: the
/// geocentric X of (0, 0) and Z of the north pole.
fn definition_axes(definition: &str) -> Result<(f64, f64)> {
    let tokens: Vec<&str> = definition
        .split_whitespace()
        .filter(|t| {
            let key = t.trim_start_matches('+').split('=').next().unwrap_or("");
            ["ellps", "a", "b", "rf", "f", "r", "es", "e"]
                .iter()
                .any(|k| key.eq_ignore_ascii_case(k))
        })
        .collect();
    let ellipsoid = tokens.join(" ");
    let parse = |s: String| {
        Proj::from_proj_string(&s)
            .map_err(|e| error(format!("invalid ellipsoid in '{definition}': {e:?}")))
    };
    let geographic = parse(format!("+proj=longlat {ellipsoid} +no_defs"))?;
    let geocentric = parse(format!("+proj=geocent {ellipsoid} +units=m +no_defs"))?;
    let mut equator = (0.0, 0.0, 0.0);
    let mut pole = (0.0, std::f64::consts::FRAC_PI_2, 0.0);
    for point in [&mut equator, &mut pole] {
        proj4rs::transform::transform(&geographic, &geocentric, point)
            .map_err(|e| error(format!("invalid ellipsoid in '{definition}': {e:?}")))?;
    }
    Ok((equator.0, pole.2))
}

fn axes_match(a: (f64, f64), b: (f64, f64)) -> bool {
    (a.0 - b.0).abs() <= AXIS_TOLERANCE_M && (a.1 - b.1).abs() <= AXIS_TOLERANCE_M
}

/// The grid must start on the definition's ellipsoid and end on WGS84's.
fn check_ellipsoids(grid: &Ntv2Grid, definition: &str) -> Result<()> {
    let source = definition_axes(definition)?;
    if !axes_match(source, grid.source_axes) {
        return Err(error(format!(
            "the NTv2 grid's source datum {} (a={}, b={}) does not match the ellipsoid of \
             '{definition}' (a={}, b={}); give the grid's source ellipsoid with +ellps",
            grid.source, grid.source_axes.0, grid.source_axes.1, source.0, source.1
        )));
    }
    if !axes_match(grid.target_axes, WGS84_AXES) {
        return Err(error(format!(
            "the NTv2 grid's target datum {} (a={}, b={}) is not on the WGS84/GRS80 ellipsoid; \
             only grids to WGS84-compatible datums (WGS84, NAD83, ETRS89, GDA94, GDA2020, ...) \
             are supported",
            grid.target, grid.target_axes.0, grid.target_axes.1
        )));
    }
    Ok(())
}
