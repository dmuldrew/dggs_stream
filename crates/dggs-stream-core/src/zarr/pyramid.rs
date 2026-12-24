//! HEALPix Zarr pyramids: one `level_<n>.zarr` group per level, each variable an array
//! over `(time, cell)` with every cell of the level in nested order.

use std::fs;
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use serde_json::{json, Map, Value};
use tempfile::TempDir;
use zarrs::array::{Array, ArrayBytes, ArrayMetadata, ArrayToBytesCodecTraits, CodecOptions};
use zarrs::storage::store::MemoryStore;

use super::metadata::{TimeAxis, ZarrCubeMetadata, ZarrOpenOptions};
use super::scan::{Rollup, ZarrBatchReader, ZarrScanConfig};
use crate::columnar::{ColumnArray, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::grid::{healpix_decode, healpix_encode, GridKind};
use crate::transfer::{OverlapCache, TransferMode, DEFAULT_OVERLAP_CACHE_BYTES};

/// Finest level written: its coordinates alone are 201 million cells.
const MAX_LEVEL: u8 = 12;
/// Values in one chunk, at most.
const CHUNK_VALUES: usize = 1 << 21;
/// Values of one level and variable held in memory until their time chunk is complete.
const BUFFER_VALUES: usize = 1 << 24;
/// Cells a chunk covers before it is shortened in time to hold more of them.
const MIN_CELL_CHUNK: usize = 1 << 12;
/// Integers beyond this are not all exact in an `f64`.
const EXACT_INT: f64 = 9_007_199_254_740_992.0;

/// Time between saves of a pyramid that can be resumed: the most a killed process loses.
const SAVE_EVERY: Duration = Duration::from_secs(60);
/// What an unfinished pyramid holds beside its levels: where it stopped, the lock of the
/// process writing it, and files being written.
const STATE: &str = "resume.json";
const LOCK: &str = "resume.lock";
const STAGING: &str = "resume.tmp";

const CELL: &str = "cell";
const TIME: &str = "time";
const CRS: &str = "crs";
const LATITUDE: &str = "latitude";
const LONGITUDE: &str = "longitude";

/// Number type of the variables in a pyramid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PyramidDtype {
    #[default]
    Float32,
    Float64,
}

impl PyramidDtype {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "float32" | "f4" => Ok(Self::Float32),
            "float64" | "f8" => Ok(Self::Float64),
            _ => Err(invalid(format!(
                "Invalid dtype '{s}': expected 'float32' or 'float64'"
            ))),
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::Float32 => "<f4",
            Self::Float64 => "<f8",
        }
    }

    /// `n` missing values.
    fn missing(self, n: usize) -> Vec<u8> {
        match self {
            Self::Float32 => f32::NAN.to_le_bytes().repeat(n),
            Self::Float64 => f64::NAN.to_le_bytes().repeat(n),
        }
    }

    fn put(self, chunk: &mut [u8], at: usize, value: f64) {
        match self {
            Self::Float32 => chunk[4 * at..][..4].copy_from_slice(&(value as f32).to_le_bytes()),
            Self::Float64 => chunk[8 * at..][..8].copy_from_slice(&value.to_le_bytes()),
        }
    }
}

/// What a [`ZarrPyramidWriter`] writes.
#[derive(Clone)]
pub struct ZarrPyramidConfig {
    /// Variables to write; empty takes the store's only one.
    pub variables: Vec<String>,
    pub min_level: u8,
    pub max_level: u8,
    pub dtype: PyramidDtype,
    /// Time steps and cells per chunk, for every level. `None` picks them by level.
    pub chunks: Option<(usize, usize)>,
    /// Keep an unfinished pyramid in `<output>.partial`, and continue the one there.
    pub resume: bool,
    /// How to scan each variable. Its grid and resolutions are ignored, `statistics`
    /// defaults to the mean and `transfer: Auto` means weighted overlay.
    pub scan: ZarrScanConfig,
}

impl ZarrPyramidConfig {
    /// Levels `0..=max_level` of the area mean.
    pub fn new(max_level: u8) -> Self {
        Self {
            variables: Vec::new(),
            min_level: 0,
            max_level,
            dtype: PyramidDtype::default(),
            chunks: None,
            resume: false,
            scan: ZarrScanConfig {
                rollup: Rollup::EqualArea,
                ..Default::default()
            },
        }
    }
}

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

/// Time steps and cells per chunk of a level with `cells` cells and `steps` steps.
fn default_chunks(steps: usize, cells: usize) -> (usize, usize) {
    let time = (BUFFER_VALUES / cells)
        .min(CHUNK_VALUES / cells.min(MIN_CELL_CHUNK))
        .clamp(1, steps);
    let mut cell = cells;
    if time * cell > CHUNK_VALUES {
        // A power of 4: the chunk's cells are the descendants of one coarser cell.
        cell = 1 << ((CHUNK_VALUES / time).ilog2() / 2 * 2);
    }
    (time, cell)
}

/// Writes the chunks of one array.
struct ArrayWriter {
    dir: PathBuf,
    array: Array<MemoryStore>,
    chunk: Vec<NonZeroU64>,
    /// Directory where each chunk is written before it replaces the one there. `None`
    /// writes in place.
    staging: Option<PathBuf>,
}

/// Write `bytes` to `path` so that a process killed meanwhile leaves the old file or the
/// new one, whole.
fn replace_file(staging: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let staged = staging.join(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
    let mut file = fs::File::create(&staged)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&staged, path)?;
    Ok(())
}

impl ArrayWriter {
    /// Write the metadata of array `name` in `group`, recording it in `consolidated`.
    fn create(
        group: &Path,
        consolidated: &mut Map<String, Value>,
        name: &str,
        dtype: &str,
        shape: &[usize],
        chunks: &[usize],
        attrs: Map<String, Value>,
    ) -> Result<Self> {
        let fill = if dtype.contains('f') {
            json!("NaN")
        } else {
            // Readers would take any value here for a missing one.
            Value::Null
        };
        let meta = json!({
            "zarr_format": 2, "shape": shape, "chunks": chunks, "dtype": dtype,
            "compressor": {"id": "blosc", "cname": "lz4", "clevel": 5, "shuffle": 1, "blocksize": 0},
            "fill_value": fill, "filters": null, "order": "C", "dimension_separator": "/",
        });
        let dir = group.join(name);
        fs::create_dir_all(&dir)?;
        fs::write(dir.join(".zarray"), meta.to_string())?;
        fs::write(dir.join(".zattrs"), Value::from(attrs.clone()).to_string())?;
        consolidated.insert(format!("{name}/.zarray"), meta.clone());
        consolidated.insert(format!("{name}/.zattrs"), attrs.into());
        let meta: ArrayMetadata = serde_json::from_value(meta).map_err(encode_error)?;
        let array = Array::new_with_metadata(Arc::new(MemoryStore::new()), "/", meta)
            .map_err(encode_error)?;
        let chunk = chunks
            .iter()
            .map(|&n| NonZeroU64::new(n as u64).ok_or_else(|| invalid("chunks must be positive")))
            .collect::<Result<_>>()?;
        Ok(Self {
            dir,
            array,
            chunk,
            staging: None,
        })
    }

    fn chunk_path(&self, index: &[usize]) -> PathBuf {
        let mut path = self.dir.clone();
        if index.is_empty() {
            path.push("0");
        }
        path.extend(index.iter().map(usize::to_string));
        path
    }

    /// The bytes given to [`write`](Self::write) for the chunk at `index`, if it is there.
    fn read(&self, index: &[usize]) -> Result<Option<Vec<u8>>> {
        let encoded = match fs::read(self.chunk_path(index)) {
            Ok(encoded) => encoded,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let decode_error = |err: &dyn std::fmt::Display| {
            DggsStreamError::StreamFailed(format!("cannot decode Zarr chunk: {err}"))
        };
        let bytes = self
            .array
            .codecs()
            .decode(
                encoded.into(),
                &self.chunk,
                self.array.data_type(),
                self.array.fill_value(),
                &CodecOptions::default(),
            )
            .map_err(|err| decode_error(&err))?
            .into_fixed()
            .map_err(|err| decode_error(&err))?;
        Ok(Some(bytes.into_owned()))
    }

    /// Compress and write the chunk at `index`, whose `bytes` include any padding.
    fn write(&self, index: &[usize], bytes: Vec<u8>) -> Result<()> {
        let encoded = self
            .array
            .codecs()
            .encode(
                ArrayBytes::new_flen(bytes),
                &self.chunk,
                self.array.data_type(),
                self.array.fill_value(),
                &CodecOptions::default(),
            )
            .map_err(encode_error)?;
        let path = self.chunk_path(index);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        if let Some(staging) = &self.staging {
            return replace_file(staging, &path, &encoded);
        }
        let mut file = fs::File::create(path)?;
        file.write_all(&encoded)?;
        Ok(())
    }

    /// Write a whole one-dimensional array, its value at `i` given by `bytes(i)`.
    fn write_1d<const N: usize>(
        &self,
        len: usize,
        bytes: impl Fn(usize) -> [u8; N] + Sync,
    ) -> Result<()> {
        let size = self.chunk[0].get() as usize;
        debug_assert_eq!(
            len % size,
            0,
            "1D coordinate chunk size must divide array length"
        );
        (0..len.div_ceil(size)).into_par_iter().try_for_each(|k| {
            let mut chunk = Vec::with_capacity(size * N);
            for i in k * size..((k + 1) * size).min(len) {
                chunk.extend_from_slice(&bytes(i));
            }
            chunk.resize(size * N, 0);
            self.write(&[k], chunk)
        })
    }

    /// Write paired 1D coordinate arrays (latitude and longitude) in a single parallel pass.
    fn write_lat_lon_1d(
        lat: &Self,
        lon: &Self,
        len: usize,
        center: impl Fn(usize) -> (f64, f64) + Sync,
    ) -> Result<()> {
        let size = lat.chunk[0].get() as usize;
        debug_assert_eq!(size, lon.chunk[0].get() as usize);
        debug_assert_eq!(
            len % size,
            0,
            "1D coordinate chunk size must divide array length"
        );
        (0..len.div_ceil(size)).into_par_iter().try_for_each(|k| {
            let mut lat_chunk = Vec::with_capacity(size * 8);
            let mut lon_chunk = Vec::with_capacity(size * 8);
            for i in k * size..((k + 1) * size).min(len) {
                let (la, lo) = center(i);
                lat_chunk.extend_from_slice(&la.to_le_bytes());
                lon_chunk.extend_from_slice(&lo.to_le_bytes());
            }
            lat_chunk.resize(size * 8, 0);
            lon_chunk.resize(size * 8, 0);
            lat.write(&[k], lat_chunk)?;
            lon.write(&[k], lon_chunk)
        })
    }
}

fn encode_error(err: impl std::fmt::Display) -> DggsStreamError {
    DggsStreamError::StreamFailed(format!("cannot encode Zarr chunk: {err}"))
}

/// One level of the pyramid, and its values of the current time chunk.
struct Level {
    depth: u8,
    dir: PathBuf,
    time_chunk: usize,
    cell_chunk: usize,
    consolidated: Map<String, Value>,
    /// One array per statistic of the current variable.
    arrays: Vec<ArrayWriter>,
    /// Time chunk held in `buffers`.
    current: usize,
    /// Per statistic, the chunks of `current` by cell chunk, made when a value arrives.
    buffers: Vec<Vec<Option<Vec<u8>>>>,
}

impl Level {
    fn cells(&self) -> usize {
        12 << (2 * u32::from(self.depth))
    }

    /// Write the current time chunk. Chunks without values stay absent.
    fn flush(&mut self) -> Result<()> {
        let current = self.current;
        let arrays = &self.arrays;
        self.buffers
            .par_iter_mut()
            .enumerate()
            .flat_map(|(stat, chunks)| {
                chunks
                    .par_iter_mut()
                    .enumerate()
                    .filter_map(move |(cell, chunk)| Some((stat, cell, chunk.take()?)))
            })
            .try_for_each(|(stat, cell, chunk)| arrays[stat].write(&[current, cell], chunk))
    }

    /// Write the current time chunk as far as it is filled, and keep it.
    fn save(&self) -> Result<()> {
        self.buffers
            .par_iter()
            .zip(&self.arrays)
            .flat_map(|(chunks, array)| {
                chunks
                    .par_iter()
                    .enumerate()
                    .filter_map(move |(cell, chunk)| Some((array, cell, chunk.as_ref()?)))
            })
            .try_for_each(|(array, cell, chunk)| array.write(&[self.current, cell], chunk.clone()))
    }

    /// Continue at `step`, reading back the part of its time chunk before it.
    fn restore(&mut self, step: usize) -> Result<()> {
        self.current = step / self.time_chunk;
        if step.is_multiple_of(self.time_chunk) {
            return Ok(());
        }
        let current = self.current;
        self.buffers
            .par_iter_mut()
            .zip(&self.arrays)
            .flat_map(|(chunks, array)| {
                chunks
                    .par_iter_mut()
                    .enumerate()
                    .map(move |(cell, chunk)| (array, cell, chunk))
            })
            .try_for_each(|(array, cell, chunk)| {
                *chunk = array.read(&[current, cell])?;
                Ok(())
            })
    }
}

/// Where a pyramid is built before it gets its name.
enum Partial {
    /// Removed when dropped.
    Temporary(TempDir),
    /// Stays until the pyramid is complete, locked by the process writing it.
    Resumable { dir: PathBuf, lock: fs::File },
}

impl Partial {
    fn path(&self) -> &Path {
        match self {
            Self::Temporary(dir) => dir.path(),
            Self::Resumable { dir, .. } => dir,
        }
    }

    /// Lock `dir`, which must hold an unfinished pyramid or nothing.
    fn resumable(dir: PathBuf) -> Result<Self> {
        for entry in fs::read_dir(&dir)? {
            let name = entry?.file_name();
            if !dir.join(STATE).exists() && name != LOCK && name != STAGING {
                return Err(invalid(format!(
                    "'{}' exists but is no unfinished pyramid; remove it or choose another output",
                    dir.display()
                )));
            }
        }
        let lock = fs::File::create(dir.join(LOCK))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(invalid(format!(
                    "another process is writing '{}'",
                    dir.display()
                )))
            }
            // Some network file systems have no locks.
            Err(fs::TryLockError::Error(err)) if err.kind() == std::io::ErrorKind::Unsupported => {}
            Err(fs::TryLockError::Error(err)) => return Err(err.into()),
        }
        let staging = dir.join(STAGING);
        if staging.exists() {
            fs::remove_dir_all(&staging)?;
        }
        fs::create_dir(&staging)?;
        Ok(Self::Resumable { dir, lock })
    }

    /// The variable and step an unfinished pyramid stopped at; none if it had not begun.
    /// Refuses one begun by another `request`.
    fn stopped_at(&self, request: &Map<String, Value>) -> Result<Option<(usize, usize)>> {
        let dir = self.path();
        let state = match fs::read(dir.join(STATE)) {
            Ok(state) => state,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let state: Value = serde_json::from_slice(&state).unwrap_or_default();
        let position = |key: &str| state[key].as_u64().map(|n| n as usize);
        let (Some(variable), Some(step), Some(begun)) = (
            position("variable"),
            position("step"),
            state["request"].as_object(),
        ) else {
            return Err(invalid(format!(
                "cannot read '{}'; remove the directory to start again",
                dir.join(STATE).display()
            )));
        };
        let mut changed: Vec<&str> = request
            .iter()
            .filter(|(key, value)| begun.get(*key) != Some(value))
            .map(|(key, _)| key.as_str())
            .collect();
        changed.extend(
            begun
                .keys()
                .map(String::as_str)
                .filter(|key| !request.contains_key(*key)),
        );
        if !changed.is_empty() {
            return Err(invalid(format!(
                "cannot resume '{}': it was begun with another {}; remove it to start again",
                dir.display(),
                changed.join(", ")
            )));
        }
        Ok(Some((variable, step)))
    }
}

/// Regrids variables of a Zarr cube to HEALPix and writes a pyramid of Zarr v2 stores.
///
/// Call [`advance`](Self::advance) until it returns true. The output appears under its
/// final name only then; dropping the writer earlier removes what it wrote, or with
/// [`resume`](ZarrPyramidConfig::resume) saves it for the next writer to continue.
pub struct ZarrPyramidWriter {
    source: String,
    output: PathBuf,
    open_opts: ZarrOpenOptions,
    cfg: ZarrPyramidConfig,
    statistics: Vec<String>,
    /// First selected step and their number.
    first_step: usize,
    steps: usize,
    time: TimeAxis,
    /// Variables with their opened cubes, in output order.
    variables: Vec<(String, ZarrCubeMetadata)>,
    /// Overlaps shared by variables of one raster geometry, named by it.
    overlaps: Option<(String, Arc<OverlapCache>)>,
    levels: Vec<Level>,
    /// Variables begun, the step the current one's scan began at and the steps of it seen.
    begun: usize,
    resumed_at: usize,
    steps_seen: usize,
    /// `None` between variables, and after an error.
    scan: Option<ZarrBatchReader>,
    /// `None` once the pyramid has its final name.
    partial: Option<Partial>,
    /// What a pyramid must have been begun with to be resumed.
    request: Map<String, Value>,
    save_every: Duration,
    last_save: Instant,
}

impl ZarrPyramidWriter {
    /// Check the request and create the levels. `output` must not exist, or be empty.
    pub fn create(
        source: &str,
        output: &Path,
        open_opts: &ZarrOpenOptions,
        config: &ZarrPyramidConfig,
    ) -> Result<Self> {
        if output.to_string_lossy().contains("://") {
            return Err(invalid(
                "a pyramid is written to a local directory; copy it to remote storage afterwards",
            ));
        }
        if config.min_level > config.max_level || config.max_level > MAX_LEVEL {
            return Err(invalid(format!(
                "Invalid levels {}..={}: expected 0 <= min_level <= max_level <= {MAX_LEVEL}",
                config.min_level, config.max_level
            )));
        }
        if config.chunks.is_some_and(|(t, c)| t == 0 || c == 0) {
            return Err(invalid("chunks must be positive"));
        }
        if config.scan.time_agg.is_fold() || config.scan.ground_area {
            return Err(invalid(
                "a pyramid keeps every time step: time_agg and ground_area do not apply",
            ));
        }
        if config.scan.kind == crate::kind::KindSpec::Categorical {
            return Err(invalid(
                "a pyramid holds continuous statistics, not categorical classes",
            ));
        }
        refuse_existing(output)?;

        let names: Vec<Option<String>> = if config.variables.is_empty() {
            vec![open_opts.variable.clone()]
        } else {
            config.variables.iter().cloned().map(Some).collect()
        };
        let statistics = match &config.scan.statistics {
            Some(names) if !names.is_empty() => names.clone(),
            _ => vec!["mean".to_string()],
        };
        let mut variables: Vec<(String, ZarrCubeMetadata)> = Vec::with_capacity(names.len());
        let mut written = vec![TIME, CELL, CRS, LATITUDE, LONGITUDE]
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        for variable in names {
            let opts = ZarrOpenOptions {
                variable,
                ..open_opts.clone()
            };
            let cube = ZarrCubeMetadata::open(source, &opts)?;
            let path = cube.variable_name.trim_matches('/');
            let name = path.rsplit('/').next().unwrap_or(path).to_string();
            for stat in &statistics {
                let array = array_name(&name, stat);
                if written.contains(&array) {
                    return Err(invalid(format!("two arrays would be named '{array}'")));
                }
                written.push(array);
            }
            let Some(time) = &cube.time else {
                return Err(invalid(format!("variable '{name}' has no time dimension")));
            };
            if let Some((first, other)) = variables.first() {
                let other = other.time.as_ref().expect("checked above");
                if (&time.raw_values, &time.units, &time.calendar)
                    != (&other.raw_values, &other.units, &other.calendar)
                {
                    return Err(invalid(format!(
                        "variables '{first}' and '{name}' have different time axes"
                    )));
                }
            }
            variables.push((name, cube));
        }
        let time = variables[0].1.time.clone().expect("checked above");
        let total = time.raw_values.len();
        let (start, end) = config.scan.time_range.unwrap_or((0, total));
        if start >= end || end > total {
            return Err(invalid(format!(
                "Invalid time_slice [{start}, {end}) for time dimension of length {total}"
            )));
        }

        let parent = match output.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        let mut writer = Self {
            source: source.to_string(),
            output: output.to_path_buf(),
            open_opts: open_opts.clone(),
            cfg: config.clone(),
            statistics,
            first_step: start,
            steps: end - start,
            time,
            variables,
            overlaps: None,
            levels: Vec::new(),
            begun: 0,
            resumed_at: 0,
            steps_seen: 0,
            scan: None,
            partial: None,
            request: Map::new(),
            save_every: SAVE_EVERY,
            last_save: Instant::now(),
        };
        let mut start = (0, 0);
        let mut kept = None;
        if config.resume {
            let Some(name) = output.file_name() else {
                return Err(invalid(format!(
                    "output '{}' has no name",
                    output.display()
                )));
            };
            let mut name = name.to_os_string();
            name.push(".partial");
            let dir = parent.join(name);
            writer.request = writer.describe_request();
            if dir.exists() {
                let partial = Partial::resumable(dir.clone())?;
                start = partial.stopped_at(&writer.request)?.unwrap_or_default();
                if start.0 >= writer.variables.len() || start.1 >= writer.steps {
                    return Err(invalid(format!(
                        "cannot read '{}'; remove the directory to start again",
                        dir.join(STATE).display()
                    )));
                }
                writer.partial = Some(partial);
            }
            kept = Some(dir);
        }
        // Opening the first scan checks the rest of the request before anything is written.
        writer.begun = start.0;
        writer.open_scan(start.1)?;
        if writer.partial.is_none() {
            fs::create_dir_all(parent)?;
            writer.partial = Some(match kept {
                Some(dir) => {
                    fs::create_dir_all(&dir)?;
                    Partial::resumable(dir)?
                }
                None => Partial::Temporary(
                    tempfile::Builder::new()
                        .prefix(".dggs-stream-pyramid-")
                        .tempdir_in(parent)?,
                ),
            });
            writer.save_state(start.0, start.1)?;
        }
        for depth in config.min_level..=config.max_level {
            let level = writer.create_level(depth)?;
            writer.levels.push(level);
        }
        // Earlier variables are complete; this lists them in the metadata again.
        for variable in 0..start.0 {
            writer.create_arrays(variable)?;
        }
        writer.begin_arrays()?;
        Ok(writer)
    }

    /// Directory the pyramid is written to.
    pub fn output(&self) -> &Path {
        &self.output
    }

    /// Time steps written so far and in total, over all variables.
    pub fn progress(&self) -> (usize, usize) {
        let total = self.steps * self.variables.len();
        if self.partial.is_none() {
            return (total, total);
        }
        (
            self.begun.saturating_sub(1) * self.steps + self.complete_steps(),
            total,
        )
    }

    /// Steps of the current variable whose rows are all here.
    fn complete_steps(&self) -> usize {
        // Rows of the last step seen may still follow.
        self.steps_seen.saturating_sub(1).max(self.resumed_at)
    }

    /// What decides the values and layout of the pyramid, as text by topic.
    fn describe_request(&self) -> Map<String, Value> {
        let (scan, raster) = (&self.cfg.scan, &self.cfg.scan.raster);
        let source = match url::Url::parse(&self.source) {
            Ok(url) if url.has_host() => self.source_label(),
            _ => fs::canonicalize(&self.source).map_or_else(
                |_| self.source.clone(),
                |path| path.to_string_lossy().into_owned(),
            ),
        };
        let steps = &self.time.raw_values[self.first_step..][..self.steps];
        // FNV-1a.
        let times = steps.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, t| {
            (hash ^ t.to_bits()).wrapping_mul(0x0100_0000_01b3)
        });
        let cubes: Vec<_> = self
            .variables
            .iter()
            .map(|(name, cube)| {
                let (array, time_axis) = (&cube.array, cube.axes.time_axis);
                // More time steps may have been added since.
                let shape: Vec<_> = (0..array.shape.len())
                    .filter(|&axis| Some(axis) != time_axis)
                    .map(|axis| array.shape[axis])
                    .collect();
                format!(
                    "{name} {shape:?} {:?} {:?} {:?} {:?} {:?} {}",
                    array.scalar,
                    cube.geotransform,
                    cube.crs_label,
                    cube.nodata,
                    array.fill_value,
                    Value::from(array.attrs.clone()),
                )
            })
            .collect();
        let names: Vec<_> = self.variables.iter().map(|(name, _)| name).collect();
        attributes(json!({
            "version of dggs_stream": env!("CARGO_PKG_VERSION"),
            "source": source,
            "variables": names,
            "source metadata": cubes,
            "time_slice": format!(
                "{}..{} {times:x} {:?} {:?}",
                self.first_step, self.first_step + self.steps, self.time.units, self.time.calendar
            ),
            "min_level": self.cfg.min_level,
            "max_level": self.cfg.max_level,
            "statistics": self.statistics,
            "rollup": format!("{:?}", scan.rollup),
            "dtype": self.cfg.dtype.code(),
            "chunks": self.cfg.chunks,
            "sel": self.open_opts.sel,
            "bbox": raster.bbox.map(|bbox| format!("{bbox:?}")),
            "other options": format!(
                "{:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?}",
                self.open_opts.scale_offset, self.open_opts.nodata, raster.transfer,
                raster.sampling, raster.custom_nodata, raster.apply_scale_offset,
                raster.min_count, raster.min_mean, raster.max_mean
            ),
        }))
    }

    /// Record that the pyramid holds everything before `step` of `variable`.
    fn save_state(&mut self, variable: usize, step: usize) -> Result<()> {
        if let Some(Partial::Resumable { dir, .. }) = &self.partial {
            let state = json!({"variable": variable, "step": step, "request": self.request});
            replace_file(
                &dir.join(STAGING),
                &dir.join(STATE),
                state.to_string().as_bytes(),
            )?;
        }
        self.last_save = Instant::now();
        Ok(())
    }

    /// Save the first `step` steps of the current variable, all of whose rows are here.
    fn save(&mut self, step: usize) -> Result<()> {
        if matches!(self.partial, Some(Partial::Resumable { .. })) {
            // The state last: it must not promise chunks that are not there.
            self.levels.iter().try_for_each(Level::save)?;
            self.save_state(self.begun - 1, step)?;
        }
        Ok(())
    }

    /// Regrid and write some more; true once the pyramid is complete.
    pub fn advance(&mut self) -> Result<bool> {
        if self.partial.is_none() {
            return Ok(true);
        }
        let Some(scan) = &mut self.scan else {
            return Err(DggsStreamError::StreamFailed(
                "the pyramid stopped at an earlier error".into(),
            ));
        };
        let batch = scan.next().transpose();
        match batch {
            Ok(Some(batch)) => {
                if let Err(err) = self.store(&batch) {
                    self.scan = None;
                    return Err(err);
                }
                Ok(false)
            }
            Ok(None) => {
                self.scan = None;
                for level in &mut self.levels {
                    level.flush()?;
                }
                if self.begun < self.variables.len() {
                    self.save_state(self.begun, 0)?;
                    self.open_scan(0)?;
                    self.begin_arrays()?;
                    return Ok(false);
                }
                self.finish()?;
                Ok(true)
            }
            Err(err) => {
                // The error matters more than one saving what came before it.
                let _ = self.save(self.complete_steps());
                self.scan = None;
                Err(err)
            }
        }
    }

    /// Open the next variable's scan from `step` on, whose rows come step by step with
    /// their step index as time.
    fn open_scan(&mut self, step: usize) -> Result<()> {
        let (name, cube) = &self.variables[self.begun];
        let mut cube = cube.clone();
        let steps = self.time.raw_values.len();
        cube.time = Some(TimeAxis {
            values: Some((0..steps as i64).collect()),
            is_utc_timestamp: false,
            units: None,
            calendar: None,
            raw_values: self.time.raw_values.clone(),
        });
        let geometry = format!(
            "{} {} {} {:?} {:?} {:?} {:?}",
            cube.width,
            cube.height,
            cube.flip_y,
            cube.geotransform,
            cube.epsg,
            cube.proj_string,
            [cube.axes.y_axis, cube.axes.x_axis].map(|axis| cube.array.chunks[axis]),
        );
        let mut cfg = self.cfg.scan.clone();
        cfg.kind = crate::kind::KindSpec::Continuous;
        cfg.statistics = Some(self.statistics.clone());
        cfg.res_spec = None;
        cfg.time_range = Some((self.first_step + step, self.first_step + self.steps));
        cfg.raster.grid = GridKind::Healpix;
        cfg.raster.resolutions = (self.cfg.min_level..=self.cfg.max_level).collect();
        if cfg.raster.transfer == TransferMode::Auto {
            cfg.raster.transfer = TransferMode::OVERLAY;
        }
        if self.steps > 1 || self.variables.len() > 1 {
            let shared = match self.overlaps.take() {
                Some((held, cache)) if held == geometry => cache,
                _ => Arc::new(OverlapCache::new(DEFAULT_OVERLAP_CACHE_BYTES)),
            };
            cfg.raster.overlap_cache = Some(Arc::clone(&shared));
            self.overlaps = Some((geometry, shared));
        }
        let reader = ZarrBatchReader::open_step_by_step(cube, &self.open_opts, &cfg).map_err(
            |err| match err {
                DggsStreamError::InvalidParameter(msg) => invalid(format!("{name}: {msg}")),
                err => err,
            },
        )?;
        self.scan = Some(reader);
        self.begun += 1;
        self.resumed_at = step;
        self.steps_seen = step;
        Ok(())
    }

    /// The directory of a level and everything in it but its variables.
    fn create_level(&self, depth: u8) -> Result<Level> {
        let cells = 12usize << (2 * u32::from(depth));
        let (time_chunk, cell_chunk) = match self.cfg.chunks {
            // A chunk is stored whole, so none reaches past the array.
            Some((time, cell)) => (time.min(self.steps), cell.min(cells)),
            None => default_chunks(self.steps, cells),
        };
        let root = self.partial.as_ref().expect("unfinished pyramid").path();
        let dir = root.join(format!("level_{depth}.zarr"));
        fs::create_dir_all(&dir)?;
        let mut meta = Map::new();
        let nside = 1u64 << depth;
        write_group(
            &dir,
            &mut meta,
            json!({"healpix_nside": nside, "healpix_level": depth, "healpix_order": "nested",
                   "source": self.source_label()}),
        )?;

        let steps = &self.time.raw_values[self.first_step..][..self.steps];
        let mut attrs = attributes(json!({"_ARRAY_DIMENSIONS": [TIME], "standard_name": "time"}));
        if let Some(units) = &self.time.units {
            attrs.insert("units".into(), units.as_str().into());
        }
        if let Some(calendar) = &self.time.calendar {
            attrs.insert("calendar".into(), calendar.as_str().into());
        }
        let exact = |t: &f64| t.fract() == 0.0 && t.abs() <= EXACT_INT;
        let ticks: Option<Vec<i64>> = match &self.time.values {
            _ if steps.iter().all(exact) => Some(steps.iter().map(|&t| t as i64).collect()),
            // Nanoseconds since 1970, say: `f64` lost their last digits, not microseconds.
            Some(micros) if self.time.is_utc_timestamp => {
                attrs.insert("units".into(), "microseconds since 1970-01-01".into());
                attrs.insert("calendar".into(), "proleptic_gregorian".into());
                Some(micros[self.first_step..][..self.steps].to_vec())
            }
            _ => None,
        };
        let shape = [self.steps];
        match ticks {
            Some(t) => ArrayWriter::create(&dir, &mut meta, TIME, "<i8", &shape, &shape, attrs)?
                .write_1d(self.steps, |i| t[i].to_le_bytes())?,
            None => ArrayWriter::create(&dir, &mut meta, TIME, "<f8", &shape, &shape, attrs)?
                .write_1d(self.steps, |i| steps[i].to_le_bytes())?,
        }

        let (shape, chunk) = ([cells], [cells.min(1 << 20)]);
        let mut coordinate = |name: &str, dtype: &str, attrs: Value| {
            ArrayWriter::create(
                &dir,
                &mut meta,
                name,
                dtype,
                &shape,
                &chunk,
                attributes(attrs),
            )
        };
        // What xdggs reads the grid from. It refuses any other attribute.
        coordinate(
            CELL,
            "<i8",
            json!({"_ARRAY_DIMENSIONS": [CELL], "grid_name": "healpix", "level": depth, "indexing_scheme": "nested"}),
        )?
        .write_1d(cells, |i| (i as i64).to_le_bytes())?;
        let center = |i: usize| {
            GridKind::Healpix
                .center_lat_lng(healpix_encode(depth, i as u64))
                .unwrap_or((f64::NAN, f64::NAN))
        };
        let lat_writer = coordinate(
            LATITUDE,
            "<f8",
            json!({"_ARRAY_DIMENSIONS": [CELL], "standard_name": "latitude", "units": "degrees_north"}),
        )?;
        let lon_writer = coordinate(
            LONGITUDE,
            "<f8",
            json!({"_ARRAY_DIMENSIONS": [CELL], "standard_name": "longitude", "units": "degrees_east"}),
        )?;
        ArrayWriter::write_lat_lon_1d(&lat_writer, &lon_writer, cells, center)?;
        let crs = attributes(json!({
            "_ARRAY_DIMENSIONS": [], "grid_mapping_name": "healpix", "healpix_nside": nside,
            "healpix_level": depth, "healpix_order": "nested",
            "refinement_level": depth, "indexing_scheme": "nested",
        }));
        ArrayWriter::create(&dir, &mut meta, CRS, "<i4", &[], &[], crs)?
            .write(&[], 0i32.to_le_bytes().to_vec())?;

        Ok(Level {
            depth,
            dir,
            time_chunk,
            cell_chunk,
            consolidated: meta,
            arrays: Vec::new(),
            current: 0,
            buffers: Vec::new(),
        })
    }

    /// The source without any credentials or query of a URL.
    fn source_label(&self) -> String {
        match url::Url::parse(&self.source) {
            Ok(mut url) if url.has_host() => {
                let _ = url.set_username("");
                let _ = url.set_password(None);
                url.set_query(None);
                url.set_fragment(None);
                url.to_string()
            }
            _ => Path::new(&self.source)
                .file_name()
                .map_or_else(String::new, |name| name.to_string_lossy().into_owned()),
        }
    }

    /// Create the arrays of `variable` in every level.
    fn create_arrays(&mut self, variable: usize) -> Result<()> {
        let staging = match &self.partial {
            Some(Partial::Resumable { dir, .. }) => Some(dir.join(STAGING)),
            _ => None,
        };
        let (name, cube) = &self.variables[variable];
        for level in &mut self.levels {
            let cells = level.cells();
            level.arrays.clear();
            for stat in &self.statistics {
                let mut array = ArrayWriter::create(
                    &level.dir,
                    &mut level.consolidated,
                    &array_name(name, stat),
                    self.cfg.dtype.code(),
                    &[self.steps, cells],
                    &[level.time_chunk, level.cell_chunk],
                    variable_attributes(&cube.array.attrs, stat),
                )?;
                array.staging.clone_from(&staging);
                level.arrays.push(array);
            }
        }
        Ok(())
    }

    /// Create the current variable's arrays and the buffers its scan continues with.
    fn begin_arrays(&mut self) -> Result<()> {
        self.create_arrays(self.begun - 1)?;
        for level in &mut self.levels {
            level.buffers =
                vec![vec![None; level.cells().div_ceil(level.cell_chunk)]; self.statistics.len()];
            level.restore(self.resumed_at)?;
        }
        Ok(())
    }

    /// Put a batch's values in their chunks, writing each time chunk that is complete.
    fn store(&mut self, batch: &RecordBatch) -> Result<()> {
        let (
            Some(ColumnArray::UInt64 { values: cells, .. }),
            Some(ColumnArray::Int64 { values: times, .. }),
        ) = (batch.columns.first(), batch.columns.get(2))
        else {
            return Err(DggsStreamError::StreamFailed(
                "unexpected columns in a pyramid scan".into(),
            ));
        };
        let dtype = self.cfg.dtype;
        let values: Vec<_> = batch.columns[3..][..self.statistics.len()]
            .iter()
            .map(|column| match column {
                ColumnArray::Float64 { values, validity } => Ok((values, validity.as_ref())),
                _ => Err(DggsStreamError::StreamFailed(
                    "unexpected statistic in a pyramid scan".into(),
                )),
            })
            .collect::<Result<_>>()?;
        for (row, (&id, &time)) in cells.iter().zip(times).enumerate() {
            let step = time as usize - self.first_step;
            if step >= self.steps_seen {
                // Rows come step by step: those of every step before this one are here.
                if self.last_save.elapsed() >= self.save_every {
                    self.save(step)?;
                }
                self.steps_seen = step + 1;
            }
            let Some((depth, pixel)) = healpix_decode(id) else {
                return Err(DggsStreamError::StreamFailed(format!(
                    "'{id}' is not a HEALPix cell"
                )));
            };
            let level = &mut self.levels[usize::from(depth - self.cfg.min_level)];
            let chunk = step / level.time_chunk;
            if chunk != level.current {
                // Steps come in order, so no more rows belong to the chunk held.
                debug_assert!(chunk > level.current);
                level.flush()?;
                level.current = chunk;
            }
            let pixel = pixel as usize;
            let (cell_chunk, offset) = (pixel / level.cell_chunk, pixel % level.cell_chunk);
            let at = step % level.time_chunk * level.cell_chunk + offset;
            let size = level.time_chunk * level.cell_chunk;
            for (buffers, (values, validity)) in level.buffers.iter_mut().zip(&values) {
                if validity.is_none_or(|valid| valid[row]) {
                    let chunk = buffers[cell_chunk].get_or_insert_with(|| dtype.missing(size));
                    dtype.put(chunk, at, values[row]);
                }
            }
        }
        Ok(())
    }

    /// Write the consolidated metadata and give the pyramid its name.
    fn finish(&mut self) -> Result<()> {
        for level in &mut self.levels {
            let doc = json!({
                "zarr_consolidated_format": 1, "metadata": std::mem::take(&mut level.consolidated),
            });
            fs::write(level.dir.join(".zmetadata"), doc.to_string())?;
        }
        refuse_existing(&self.output)?;
        if self.output.exists() {
            fs::remove_dir(&self.output)?; // Empty, or this fails.
        }
        match self.partial.take().expect("unfinished pyramid") {
            Partial::Temporary(dir) => {
                make_listable(dir.path())?;
                fs::rename(dir.path(), &self.output)?;
                // Moved away: nothing is left to remove.
                let _ = dir.keep();
            }
            Partial::Resumable { dir, lock } => {
                drop(lock); // Windows moves no directory with an open file.
                fs::rename(&dir, &self.output)?;
                // The pyramid is whole with or without these.
                let _ = fs::remove_file(self.output.join(STATE));
                let _ = fs::remove_file(self.output.join(LOCK));
                let _ = fs::remove_dir_all(self.output.join(STAGING));
            }
        }
        Ok(())
    }
}

impl Drop for ZarrPyramidWriter {
    /// Save an interrupted pyramid that can be resumed. After an error there is no scan.
    fn drop(&mut self) {
        if self.scan.is_some() && self.partial.is_some() && !std::thread::panicking() {
            let _ = self.save(self.complete_steps());
        }
    }
}

/// Temporary directories are private to the user; the pyramid gets the usual mode, which
/// that of a directory made inside it shows.
fn make_listable(dir: &Path) -> Result<()> {
    if let Some(level) = fs::read_dir(dir)?.next().transpose()? {
        fs::set_permissions(dir, fs::metadata(level.path())?.permissions())?;
    }
    Ok(())
}

fn refuse_existing(output: &Path) -> Result<()> {
    let taken = match fs::read_dir(output) {
        Ok(mut entries) => entries.next().is_some(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) if err.kind() == std::io::ErrorKind::NotADirectory => true,
        Err(err) => return Err(err.into()),
    };
    if taken {
        return Err(invalid(format!(
            "output '{}' already exists; remove it or choose another path",
            output.display()
        )));
    }
    Ok(())
}

fn attributes(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

fn write_group(dir: &Path, consolidated: &mut Map<String, Value>, attrs: Value) -> Result<()> {
    let group = json!({"zarr_format": 2});
    fs::write(dir.join(".zgroup"), group.to_string())?;
    fs::write(dir.join(".zattrs"), attrs.to_string())?;
    consolidated.insert(".zgroup".into(), group);
    consolidated.insert(".zattrs".into(), attrs);
    Ok(())
}

/// The mean keeps the variable's name; other statistics are added to it.
fn array_name(variable: &str, statistic: &str) -> String {
    if statistic == "mean" {
        variable.to_string()
    } else {
        format!("{variable}_{statistic}")
    }
}

/// The source's attributes that still hold for `statistic` over cells.
fn variable_attributes(source: &Map<String, Value>, statistic: &str) -> Map<String, Value> {
    // How the source stores its values and grid, which the pyramid does its own way.
    const STORAGE: &[&str] = &[
        "_ARRAY_DIMENSIONS",
        "_FillValue",
        "missing_value",
        "scale_factor",
        "add_offset",
        "_Unsigned",
        "valid_min",
        "valid_max",
        "valid_range",
        "actual_range",
        "coordinates",
        "grid_mapping",
        "cell_measures",
        "ancillary_variables",
        "bounds",
        "dtype",
    ];
    let mut attrs = source.clone();
    attrs.retain(|key, _| !STORAGE.contains(&key.as_str()) && !key.starts_with("GRIB_grid"));
    match statistic {
        "count" | "coverage" => {
            attrs.remove("standard_name");
            attrs.insert("units".into(), "1".into());
        }
        // Squared units.
        "variance" => {
            attrs.remove("standard_name");
            attrs.remove("units");
        }
        _ => {}
    }
    let method = match statistic {
        "mean" => Some("mean"),
        "min" => Some("minimum"),
        "max" => Some("maximum"),
        "sum" => Some("sum"),
        "stddev" => Some("standard_deviation"),
        "variance" => Some("variance"),
        "median" => Some("median"),
        "rms" => Some("root_mean_square"),
        _ => None,
    };
    if let Some(method) = method {
        let area = format!("area: {method}");
        let methods = match source.get("cell_methods").and_then(Value::as_str) {
            Some(before) => format!("{before} {area}"),
            None => area,
        };
        attrs.insert("cell_methods".into(), methods.into());
    }
    attrs.insert("_ARRAY_DIMENSIONS".into(), json!([TIME, CELL]));
    attrs.insert("grid_mapping".into(), CRS.into());
    attrs.insert(
        "coordinates".into(),
        format!("{CRS} {LATITUDE} {LONGITUDE}").into(),
    );
    attrs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zarr::scan_zarr;
    use std::collections::HashMap;

    fn array(dir: &Path, name: &str, dtype: &str, shape: &[usize], chunks: &[usize], attrs: Value) {
        fs::create_dir_all(dir.join(name)).unwrap();
        let meta = json!({"zarr_format": 2, "shape": shape, "chunks": chunks, "dtype": dtype,
            "compressor": null, "fill_value": null, "filters": null, "order": "C"});
        fs::write(dir.join(name).join(".zarray"), meta.to_string()).unwrap();
        fs::write(dir.join(name).join(".zattrs"), attrs.to_string()).unwrap();
    }

    /// A cube of `steps` hours with variables `a` and `b`, two steps to a chunk.
    fn cube(dir: &Path, steps: usize) {
        fs::write(dir.join(".zgroup"), r#"{"zarr_format":2}"#).unwrap();
        let (ny, nx) = (7, 9);
        let bytes = |v: Vec<f64>| v.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<_>>();
        let axis = |name: &str, units: &str, values: Vec<f64>| {
            let n = values.len();
            array(
                dir,
                name,
                "<f8",
                &[n],
                &[n],
                json!({"_ARRAY_DIMENSIONS": [name], "units": units}),
            );
            fs::write(dir.join(name).join("0"), bytes(values)).unwrap();
        };
        axis(
            "time",
            "hours since 2025-01-01",
            (0..steps).map(|t| t as f64).collect(),
        );
        axis(
            "lat",
            "degrees_north",
            (0..ny).map(|i| 50.0 - 2.0 * i as f64).collect(),
        );
        axis(
            "lon",
            "degrees_east",
            (0..nx).map(|i| 2.0 * i as f64).collect(),
        );
        for (v, name) in ["a", "b"].into_iter().enumerate() {
            array(
                dir,
                name,
                "<f8",
                &[steps, ny, nx],
                &[2, ny, nx],
                json!({
                "_ARRAY_DIMENSIONS": ["time", "lat", "lon"], "units": "K", "scale_factor": 2.0,
                "cell_methods": "time: mean"}),
            );
            for t in 0..steps.div_ceil(2) {
                let chunk = (0..2 * ny * nx)
                    .map(|i| match (i + t) % 13 {
                        0 => f64::NAN,
                        k => (k * (v + 1) + 3 * t) as f64,
                    })
                    .collect();
                fs::write(dir.join(name).join(format!("{t}.0.0")), bytes(chunk)).unwrap();
            }
        }
    }

    fn write(source: &Path, output: &Path, cfg: &ZarrPyramidConfig) -> Result<()> {
        let source = source.to_str().unwrap();
        let mut writer = ZarrPyramidWriter::create(source, output, &ZarrOpenOptions::new(), cfg)?;
        assert!(!output.exists() || fs::read_dir(output)?.next().is_none());
        let mut last = 0;
        while !writer.advance()? {
            let (done, total) = writer.progress();
            assert!(last <= done && done <= total);
            last = done;
        }
        let (done, total) = writer.progress();
        assert_eq!(done, total);
        Ok(())
    }

    /// Every value of array `name`, missing where a chunk is absent.
    fn read(output: &Path, level: u8, name: &str) -> (Vec<usize>, Vec<f64>) {
        let dir = output.join(format!("level_{level}.zarr")).join(name);
        let meta: Value = serde_json::from_slice(&fs::read(dir.join(".zarray")).unwrap()).unwrap();
        let sizes =
            |key: &str| -> Vec<usize> { serde_json::from_value(meta[key].clone()).unwrap() };
        let (shape, chunks, f4) = (sizes("shape"), sizes("chunks"), meta["dtype"] == "<f4");
        let array: ArrayMetadata = serde_json::from_value(meta).unwrap();
        let array = Array::new_with_metadata(Arc::new(MemoryStore::new()), "/", array).unwrap();
        let chunk: Vec<_> = chunks
            .iter()
            .map(|&n| NonZeroU64::new(n as u64).unwrap())
            .collect();
        let mut out = vec![f64::NAN; shape[0] * shape[1]];
        for t in 0..shape[0].div_ceil(chunks[0]) {
            for c in 0..shape[1].div_ceil(chunks[1]) {
                let Ok(bytes) = fs::read(dir.join(t.to_string()).join(c.to_string())) else {
                    continue;
                };
                let decoded = array
                    .codecs()
                    .decode(
                        bytes.into(),
                        &chunk,
                        array.data_type(),
                        array.fill_value(),
                        &CodecOptions::default(),
                    )
                    .unwrap()
                    .into_fixed()
                    .unwrap();
                for i in 0..chunks[0] * chunks[1] {
                    let (step, cell) =
                        (t * chunks[0] + i / chunks[1], c * chunks[1] + i % chunks[1]);
                    let value = if f4 {
                        f64::from(f32::from_le_bytes(
                            decoded[4 * i..][..4].try_into().unwrap(),
                        ))
                    } else {
                        f64::from_le_bytes(decoded[8 * i..][..8].try_into().unwrap())
                    };
                    if step < shape[0] && cell < shape[1] {
                        out[step * shape[1] + cell] = value;
                    } else {
                        assert!(value.is_nan(), "padding");
                    }
                }
            }
        }
        (shape, out)
    }

    #[test]
    fn pyramid_holds_the_values_of_a_scan() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("cube.zarr");
        fs::create_dir(&source).unwrap();
        cube(&source, 7);
        for (i, (dtype, chunks, rollup)) in [
            (PyramidDtype::Float64, None, Rollup::EqualArea),
            (PyramidDtype::Float32, Some((3, 100)), Rollup::Pixels),
            (PyramidDtype::Float64, Some((50, 16)), Rollup::Off),
        ]
        .into_iter()
        .enumerate()
        {
            let mut cfg = ZarrPyramidConfig::new(5);
            cfg.min_level = 2;
            cfg.variables = vec!["a".into(), "b".into()];
            cfg.dtype = dtype;
            cfg.chunks = chunks;
            cfg.scan.rollup = rollup;
            cfg.scan.statistics = Some(vec!["mean".into(), "max".into()]);
            cfg.scan.time_range = Some((1, 6));
            cfg.scan.batch_size = 97;
            let output = dir.path().join(format!("out/{i}"));
            write(&source, &output, &cfg).unwrap();

            for variable in ["a", "b"] {
                let mut scan = cfg.scan.clone();
                scan.res_spec = None;
                scan.raster.grid = GridKind::Healpix;
                scan.raster.resolutions = vec![2, 3, 4, 5];
                scan.raster.transfer = TransferMode::OVERLAY;
                let opts = ZarrOpenOptions {
                    variable: Some(variable.into()),
                    ..ZarrOpenOptions::new()
                };
                let mut expected = HashMap::new();
                for batch in scan_zarr(source.to_str().unwrap(), &opts, &scan).unwrap() {
                    let batch = batch.unwrap();
                    let (
                        ColumnArray::UInt64 { values: cells, .. },
                        ColumnArray::Int64 { values: times, .. },
                        ColumnArray::Float64 { values: mean, .. },
                        ColumnArray::Float64 { values: max, .. },
                    ) = (
                        &batch.columns[0],
                        &batch.columns[2],
                        &batch.columns[3],
                        &batch.columns[4],
                    )
                    else {
                        panic!("columns");
                    };
                    let origin = 1_735_689_600_000_000i64;
                    for r in 0..batch.num_rows {
                        let (level, pixel) = healpix_decode(cells[r]).unwrap();
                        let step = ((times[r] - origin) / 3_600_000_000) as usize - 1;
                        expected.insert((level, step, pixel as usize), [mean[r], max[r]]);
                    }
                }
                assert!(!expected.is_empty());
                let mut found = 0;
                for level in 2..=5 {
                    for (stat, name) in [variable.to_string(), format!("{variable}_max")]
                        .iter()
                        .enumerate()
                    {
                        let (shape, values) = read(&output, level, name);
                        assert_eq!(shape, [5, 12 << (2 * level)]);
                        for (at, got) in values.iter().enumerate() {
                            let key = (level, at / shape[1], at % shape[1]);
                            match expected.get(&key) {
                                Some(want) => {
                                    let want = if dtype == PyramidDtype::Float32 {
                                        f64::from(want[stat] as f32)
                                    } else {
                                        want[stat]
                                    };
                                    assert!(
                                        (got - want).abs() < 1e-12,
                                        "{i} {name} {key:?}: {got} {want}"
                                    );
                                    found += 1;
                                }
                                None => assert!(got.is_nan(), "{name} {key:?}"),
                            }
                        }
                    }
                }
                assert_eq!(found, 2 * expected.len());
            }
            let attrs = fs::read(output.join("level_4.zarr/a_max/.zattrs")).unwrap();
            let attrs: Value = serde_json::from_slice(&attrs).unwrap();
            assert_eq!(attrs["units"], "K");
            assert_eq!(attrs["cell_methods"], "time: mean area: maximum");
            assert!(attrs.get("scale_factor").is_none());
            // Consolidated metadata lists what is there.
            let meta = fs::read(output.join("level_4.zarr/.zmetadata")).unwrap();
            let meta: Value = serde_json::from_slice(&meta).unwrap();
            assert_eq!(meta["metadata"]["a_max/.zattrs"], attrs);
            assert_eq!(meta["metadata"].as_object().unwrap().len(), 2 + 2 * 9);
        }
    }

    #[test]
    fn an_unfinished_or_refused_pyramid_leaves_nothing() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("cube.zarr");
        fs::create_dir(&source).unwrap();
        cube(&source, 4);
        let entries = || fs::read_dir(dir.path()).unwrap().count();
        let output = dir.path().join("out");
        let mut cfg = ZarrPyramidConfig::new(3);
        cfg.variables = vec!["a".into()];
        let path = source.to_str().unwrap();
        let mut writer =
            ZarrPyramidWriter::create(path, &output, &ZarrOpenOptions::new(), &cfg).unwrap();
        writer.advance().unwrap();
        assert_eq!(entries(), 2);
        drop(writer);
        assert_eq!(entries(), 1);

        let refused = |change: &dyn Fn(&mut ZarrPyramidConfig), why: &str| {
            let mut cfg = cfg.clone();
            change(&mut cfg);
            let err = write(&source, &output, &cfg).unwrap_err().to_string();
            assert!(err.contains(why), "{err}");
            assert_eq!(entries(), 1);
        };
        refused(&|cfg| cfg.variables.clear(), "multiple data variables");
        refused(&|cfg| cfg.variables.push("a".into()), "two arrays");
        refused(&|cfg| cfg.max_level = 13, "Invalid levels");
        refused(&|cfg| cfg.min_level = 4, "Invalid levels");
        refused(&|cfg| cfg.chunks = Some((0, 1)), "chunks");
        refused(&|cfg| cfg.scan.time_range = Some((2, 9)), "time_slice");
        refused(
            &|cfg| cfg.scan.statistics = Some(vec!["sum".into()]),
            "rollup requires",
        );

        // A step that cannot be read fails the whole pyramid.
        fs::write(source.join("a/1.0.0"), b"short").unwrap();
        assert!(write(&source, &output, &cfg).is_err());
        assert_eq!(entries(), 1);

        fs::create_dir(&output).unwrap();
        cfg.scan.time_range = Some((0, 2));
        write(&source, &output, &cfg).unwrap();
        let err = write(&source, &output, &cfg).unwrap_err().to_string();
        assert!(err.contains("already exists"), "{err}");
    }

    /// Every file under `dir` with its bytes.
    fn files(dir: &Path) -> HashMap<PathBuf, Vec<u8>> {
        let (mut found, mut dirs) = (HashMap::new(), vec![dir.to_path_buf()]);
        while let Some(next) = dirs.pop() {
            for entry in fs::read_dir(next).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                } else {
                    let name = path.strip_prefix(dir).unwrap().to_path_buf();
                    // Always empty, and Windows refuses to read it while a writer holds it.
                    let bytes = if name == Path::new(LOCK) {
                        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
                        Vec::new()
                    } else {
                        fs::read(&path).unwrap()
                    };
                    found.insert(name, bytes);
                }
            }
        }
        found
    }

    #[test]
    fn a_resumed_pyramid_equals_one_written_at_once() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("cube.zarr");
        fs::create_dir(&source).unwrap();
        cube(&source, 9);
        let path = source.to_str().unwrap();
        let mut cfg = ZarrPyramidConfig::new(4);
        cfg.min_level = 2;
        cfg.variables = vec!["a".into(), "b".into()];
        cfg.scan.statistics = Some(vec!["mean".into(), "max".into()]);
        cfg.scan.time_range = Some((1, 9));
        cfg.scan.batch_size = 11;
        // The second keeps every step of a variable in one chunk.
        for (i, chunks) in [(3, 50), (50, 16)].into_iter().enumerate() {
            cfg.chunks = Some(chunks);
            cfg.resume = false;
            let whole = dir.path().join(format!("whole{i}"));
            write(&source, &whole, &cfg).unwrap();
            let whole = files(&whole);

            cfg.resume = true;
            let output = dir.path().join(format!("resumed{i}"));
            let killed = dir.path().join(format!("killed{i}"));
            let partial = |output: &Path| output.with_extension("partial");
            let (mut runs, mut last, mut kills) = (0, 0, 0);
            loop {
                let mut writer =
                    ZarrPyramidWriter::create(path, &output, &ZarrOpenOptions::new(), &cfg)
                        .unwrap();
                assert_eq!(writer.progress().0, last, "nothing is done twice");
                // Every other run saves at each step, the others only when dropped.
                if runs % 2 == 0 {
                    writer.save_every = Duration::ZERO;
                }
                let mut complete = false;
                for _ in 0..7 {
                    complete = writer.advance().unwrap();
                    if complete {
                        break;
                    }
                }
                if !complete && runs % 2 == 0 {
                    // A killed process saves nothing at its end: finish what it leaves.
                    for (name, bytes) in files(&partial(&output)) {
                        let to = partial(&killed).join(name);
                        fs::create_dir_all(to.parent().unwrap()).unwrap();
                        fs::write(to, bytes).unwrap();
                    }
                    fs::create_dir_all(partial(&killed).join(STAGING)).unwrap();
                    fs::write(partial(&killed).join(STAGING).join("7"), b"torn").unwrap();
                    write(&source, &killed, &cfg).unwrap();
                    assert!(files(&killed) == whole, "killed in run {runs}");
                    fs::remove_dir_all(&killed).unwrap();
                    kills += 1;
                }
                last = writer.progress().0;
                drop(writer);
                runs += 1;
                assert_eq!(output.exists(), complete);
                assert_eq!(partial(&output).exists(), !complete);
                if complete {
                    break;
                }
            }
            assert!(runs > 4 && kills > 2, "{runs} runs, {kills} kills");
            assert!(files(&output) == whole);
            assert!(!output.join(STAGING).exists());
        }
    }

    #[test]
    fn resume_continues_after_a_failed_read_and_refuses_another_request() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("cube.zarr");
        fs::create_dir(&source).unwrap();
        cube(&source, 8);
        let path = source.to_str().unwrap();
        let (whole, output) = (dir.path().join("whole"), dir.path().join("out"));
        let partial = dir.path().join("out.partial");
        let mut cfg = ZarrPyramidConfig::new(3);
        cfg.variables = vec!["a".into()];
        cfg.scan.raster.aggregation_workers = Some(1);
        write(&source, &whole, &cfg).unwrap();
        cfg.resume = true;

        // A refused request makes no directory.
        let mut bad = cfg.clone();
        bad.scan.statistics = Some(vec!["sum".into()]);
        assert!(write(&source, &output, &bad).is_err());
        assert!(!partial.exists());

        let chunk = source.join("a/2.0.0");
        let good = fs::read(&chunk).unwrap();
        fs::write(&chunk, b"short").unwrap();
        cfg.scan.batch_size = 5;
        assert!(write(&source, &output, &cfg).is_err());
        assert!(!output.exists());
        fs::write(&chunk, good).unwrap();

        let refused = |change: &dyn Fn(&mut ZarrPyramidConfig), why: &str| {
            let mut cfg = cfg.clone();
            change(&mut cfg);
            let err = write(&source, &output, &cfg).unwrap_err().to_string();
            assert!(err.contains("cannot resume") && err.contains(why), "{err}");
        };
        refused(&|cfg| cfg.dtype = PyramidDtype::Float64, "dtype");
        refused(&|cfg| cfg.max_level = 4, "max_level");
        refused(&|cfg| cfg.scan.rollup = Rollup::Off, "rollup");
        refused(&|cfg| cfg.scan.time_range = Some((0, 7)), "time_slice");
        refused(&|cfg| cfg.variables.push("b".into()), "variables");

        let opts = ZarrOpenOptions::new();
        let writer = ZarrPyramidWriter::create(path, &output, &opts, &cfg).unwrap();
        assert!(
            writer.progress().0 > 0,
            "steps before the bad chunk are kept"
        );
        let err = write(&source, &output, &cfg).unwrap_err().to_string();
        assert!(err.contains("another process"), "{err}");
        drop(writer);

        cfg.scan.raster.aggregation_workers = Some(2);
        write(&source, &output, &cfg).unwrap();
        assert!(files(&output) == files(&whole));
        assert!(!partial.exists());

        // Someone's own directory of that name is left alone.
        fs::remove_dir_all(&output).unwrap();
        fs::create_dir(&partial).unwrap();
        fs::write(partial.join("notes.txt"), b"mine").unwrap();
        let err = write(&source, &output, &cfg).unwrap_err().to_string();
        assert!(err.contains("no unfinished pyramid"), "{err}");
        assert_eq!(files(&partial).len(), 1);
    }

    #[test]
    fn default_chunks_stay_within_their_size() {
        for depth in 0..=MAX_LEVEL {
            for steps in [1, 48, 760_392] {
                let cells = 12usize << (2 * u32::from(depth));
                let (time, cell) = default_chunks(steps, cells);
                assert!(time >= 1 && time <= steps && cell >= 1 && cell <= cells);
                assert!(time * cell <= CHUNK_VALUES);
                assert!(time == 1 || time * cells <= BUFFER_VALUES);
                assert!(cell == cells || cell.ilog2() % 2 == 0 && cell.is_power_of_two());
            }
        }
        assert_eq!(default_chunks(760_392, 196_608), (85, 16_384));
    }

    #[test]
    fn pyramid_accepts_unscaled_int16_and_refuses_categorical() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("int_cube.zarr");
        fs::create_dir(&source).unwrap();
        fs::write(source.join(".zgroup"), r#"{"zarr_format":2}"#).unwrap();
        let (steps, ny, nx) = (4usize, 4usize, 4usize);
        let f64_bytes = |v: Vec<f64>| v.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<_>>();
        let axis = |name: &str, units: &str, vals: Vec<f64>| {
            let n = vals.len();
            array(
                &source,
                name,
                "<f8",
                &[n],
                &[n],
                json!({"_ARRAY_DIMENSIONS": [name], "units": units}),
            );
            fs::write(source.join(name).join("0"), f64_bytes(vals)).unwrap();
        };
        axis("time", "hours since 2025-01-01", vec![0.0, 1.0, 2.0, 3.0]);
        axis("lat", "degrees_north", vec![52.0, 51.0, 50.0, 49.0]);
        axis("lon", "degrees_east", vec![0.0, 1.0, 2.0, 3.0]);
        array(
            &source,
            "dem",
            "<i2",
            &[steps, ny, nx],
            &[2, ny, nx],
            json!({"_ARRAY_DIMENSIONS": ["time", "lat", "lon"], "units": "m"}),
        );
        for tc in 0..2 {
            let bytes: Vec<u8> = (0..2 * ny * nx)
                .flat_map(|i| ((tc * 100 + i) as i16).to_le_bytes())
                .collect();
            fs::write(source.join("dem").join(format!("{tc}.0.0")), bytes).unwrap();
        }

        let mut cfg = ZarrPyramidConfig::new(4);
        cfg.min_level = 3;
        cfg.variables = vec!["dem".into()];
        cfg.scan.kind = crate::kind::KindSpec::Categorical;
        let out_cat = dir.path().join("cat");
        let err = write(&source, &out_cat, &cfg).unwrap_err().to_string();
        assert!(err.contains("categorical"), "{err}");

        cfg.scan.kind = crate::kind::KindSpec::Auto;
        cfg.scan.raster.aggregation_workers = Some(1);
        let out_seq = dir.path().join("seq");
        write(&source, &out_seq, &cfg).unwrap();

        cfg.scan.raster.aggregation_workers = Some(2);
        let out_par = dir.path().join("par");
        write(&source, &out_par, &cfg).unwrap();

        for level in 3..=4 {
            let (s1, v1) = read(&out_seq, level, "dem");
            let (s2, v2) = read(&out_par, level, "dem");
            assert_eq!(s1, s2);
            for (a, b) in v1.iter().zip(&v2) {
                assert!(
                    (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits(),
                    "level {level}: {a} vs {b}"
                );
            }
            assert!(v1.iter().any(|x| x.is_finite()));
        }
    }
}
