//! Inputs read as an ordered list of chunks, each with a certified bound, so that cells
//! finish (and leave memory) before the input ends.
//!
//! This is the source abstraction described under "Future Directions" in the
//! repository `README.md`. A [`ChunkSource`] supplies three things:
//!
//! * its chunks, in order ([`ChunkSource::next_chunk`]);
//! * a bound on the samples of every chunk not yet returned
//!   ([`ChunkSource::unread_bound`]), in the space its [`EvictionKey`] names;
//! * the samples of each chunk (the chunk type itself).
//!
//! A consumer keys each cell in the same space. A cell whose key exceeds the unread bound
//! can receive no more samples, so it is complete. With [`EvictionKey::Latitude`] the key
//! is a lower bound of the cell's latitudes ([`compute_cell_south_lat_for`]), the rule
//! the raster engine uses for north-up rasters
//! ([`EvictionSpace::Latitude`](crate::aggregator::multi_horizon::eviction_space::EvictionSpace::Latitude)).
//!
//! [`PointBatches`] reads point batches; [`PointAggregator::run`] consumes them.
//! [`RasterChunks`] reads a raster mosaic's decoded chunks
//! in batches; the raster controller
//! ([`MultiHorizonStreamer`](crate::aggregator::multi_horizon::MultiHorizonStreamer))
//! consumes it, keying cells in the mosaic's eviction space.
//! [`TransferBlocks`] reads the planned pixel blocks of the
//! `interpolate` and `overlay` transfer modes with their windows;
//! [`TransferStream`](crate::transfer::TransferStream) consumes it.
//! [`EventTimeBatches`] reads the point batches of a live
//! feed in arrival order and assigns each point a tumbling event-time window;
//! [`WindowedPointAggregator`](crate::points::WindowedPointAggregator) consumes it,
//! completing each window's cells once the watermark passes the window's end.
//!
//! [`compute_cell_south_lat_for`]: crate::aggregator::horizon_streamer::compute_cell_south_lat_for
//! [`PointAggregator::run`]: crate::points::PointAggregator::run

use crate::columnar::{ArrowDataType, ColumnField, ColumnSchema};
use crate::columnar::{ColumnArray, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::points::{LAT_COLUMN, PARTITION_COLUMN, TIME_COLUMN, WINDOW_COLUMN};
use rustc_hash::FxHashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub use crate::aggregator::multi_horizon::raster_source::RasterChunks;
pub use crate::transfer::{TransferBlocks, TransferChunk};

/// The ordered space a source's bounds and its consumer's cell keys are measured in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionKey {
    /// The source has no order: no cell is complete before the input ends.
    None,
    /// Latitude, from north to south. A bound is an upper bound of the latitudes of the
    /// samples still to come; a cell's key is a lower bound of its latitudes.
    Latitude,
    /// Negated rows of a reference grid in an Albers projection shared by every raster
    /// tile ([`EvictionSpace::Rows`](crate::aggregator::multi_horizon::eviction_space::EvictionSpace::Rows)).
    /// Only the raster reader's own consumer can key cells in it.
    RasterRows,
    /// Column bands of a wide north-up raster, each read north to south
    /// ([`EvictionSpace::ColumnBands`](crate::aggregator::multi_horizon::eviction_space::EvictionSpace::ColumnBands)).
    /// Only the raster reader's own consumer can key cells in it.
    ColumnBands,
    /// Negated event time, in integer ticks of the time column's unit: a bound is the
    /// negated watermark, and a (cell, window) key is the negated last tick of its window
    /// ([`EventTimeWindows::key_of`]), so a window completes once the watermark reaches its
    /// end. Only [`EventTimeBatches`] supplies it.
    EventTime,
    /// Negated scanline block index for satellite swath granules whose orbits turn across
    /// poles and cannot be evicted monotonically by latitude. A cell's key is
    /// `-(last_possible_block as f64)` and the source's unread bound is
    /// `-(next_unread_block as f64)`. Only `SwathBatchReader` consumes it.
    Scanline,
}

/// An input read as ordered chunks with certified bounds.
pub trait ChunkSource {
    type Chunk;

    /// The space [`Self::unread_bound`] is measured in.
    fn eviction_key(&self) -> EvictionKey;

    /// The next chunk, or `None` once the input has ended.
    fn next_chunk(&mut self) -> Result<Option<Self::Chunk>>;

    /// A bound on every sample of the chunks not yet returned: no such sample has a key
    /// above it. It never increases. `f64::INFINITY` when nothing is known, and
    /// `f64::NEG_INFINITY` once the input has ended.
    fn unread_bound(&self) -> f64;
}

/// The order a stream of point batches is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PointOrder {
    /// Any order: cells are complete only at the end.
    #[default]
    Unordered,
    /// Sorted by latitude, north to south (descending), across batches and within them.
    /// Checked as the batches are read.
    NorthToSouth,
}

impl PointOrder {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "unordered" => Some(Self::Unordered),
            "north_to_south" | "lat_desc" => Some(Self::NorthToSouth),
            _ => None,
        }
    }
}

/// Point batches (see [`crate::points::PointAggregator::push_batch`]) as a
/// [`ChunkSource`]. With [`PointOrder::NorthToSouth`], the bound after each batch is the
/// southernmost latitude read so far, and a batch with a point north of that bound is an
/// error: its cells may already have been emitted.
pub struct PointBatches<I> {
    batches: I,
    order: PointOrder,
    bound: f64,
    done: bool,
}

impl<I: Iterator<Item = Result<RecordBatch>>> PointBatches<I> {
    pub fn new(batches: I, order: PointOrder) -> Self {
        Self {
            batches,
            order,
            bound: f64::INFINITY,
            done: false,
        }
    }
}

impl<I: Iterator<Item = Result<RecordBatch>>> ChunkSource for PointBatches<I> {
    type Chunk = RecordBatch;

    fn eviction_key(&self) -> EvictionKey {
        match self.order {
            PointOrder::Unordered => EvictionKey::None,
            PointOrder::NorthToSouth => EvictionKey::Latitude,
        }
    }

    fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(batch) = self.batches.next().transpose()? else {
            self.bound = f64::NEG_INFINITY;
            self.done = true;
            return Ok(None);
        };
        if self.order == PointOrder::NorthToSouth {
            let Some(ColumnArray::Float64 { values, validity }) = batch.column_by_name(LAT_COLUMN)
            else {
                // `push_batch` reports the missing or mistyped column.
                return Ok(Some(batch));
            };
            // Points the aggregator skips (null or outside -90..=90) do not count.
            // Track a local bound and commit only once the entire batch validates.
            let mut bound = self.bound;
            for (i, &lat) in values.iter().enumerate() {
                if !(-90.0..=90.0).contains(&lat) || validity.as_ref().is_some_and(|v| !v[i]) {
                    continue;
                }
                if lat > bound {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "points are not sorted north to south: latitude {lat} follows {bound}"
                    )));
                }
                bound = lat;
            }
            self.bound = bound;
        }
        Ok(Some(batch))
    }

    fn unread_bound(&self) -> f64 {
        // Unordered batches leave the bound at infinity until the end.
        self.bound
    }
}

/// Geometry or point batches paired with a caller-supplied monotone north-to-south
/// `unread_bound` (for instance from GeoParquet 1.1 row-group `bbox.ymax` statistics).
///
/// Each item yields `(batch, next_unread_bound)` where `next_unread_bound` upper-bounds
/// the northernmost latitude of all batches remaining *after* `batch`. Monotonicity
/// (`next_unread_bound <= previous_bound`) is enforced while reading.
pub struct BoundedBatches<I> {
    batches: I,
    bound: f64,
    done: bool,
}

impl<I: Iterator<Item = Result<(RecordBatch, f64)>>> BoundedBatches<I> {
    pub fn new(batches: I) -> Self {
        Self {
            batches,
            bound: f64::INFINITY,
            done: false,
        }
    }
}

impl<I: Iterator<Item = Result<(RecordBatch, f64)>>> ChunkSource for BoundedBatches<I> {
    type Chunk = RecordBatch;

    fn eviction_key(&self) -> EvictionKey {
        EvictionKey::Latitude
    }

    fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some((batch, next_bound)) = self.batches.next().transpose()? else {
            self.bound = f64::NEG_INFINITY;
            self.done = true;
            return Ok(None);
        };
        if next_bound.is_nan() {
            return Err(DggsStreamError::InvalidParameter(
                "unread_bound must not be NaN".into(),
            ));
        }
        if next_bound > self.bound {
            return Err(DggsStreamError::InvalidParameter(format!(
                "unread_bound is not monotone north to south: {next_bound} follows {}",
                self.bound
            )));
        }
        self.bound = next_bound;
        Ok(Some(batch))
    }

    fn unread_bound(&self) -> f64 {
        self.bound
    }
}

/// Most windows a sliding window can put one point in: `size / slide`, rounded up.
pub const MAX_WINDOWS_PER_POINT: i64 = 1024;

/// The shape of [`EventTimeWindows`], in ticks of the time column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowKind {
    /// Windows `[k * size, (k + 1) * size)`: each point lies in one.
    Tumbling { size: i64 },
    /// Windows `[k * slide, k * slide + size)`, overlapping when `slide < size`: each point
    /// lies in `size / slide` of them (rounded up or down), and is aggregated in each.
    Sliding { size: i64, slide: i64 },
    /// Session windows per cell: a cell's session is a run of its points in which each
    /// follows the one before by less than `gap`, from its first point to its last plus
    /// `gap`. A point a gap or more after the cell's last point starts a new session, and a
    /// point between two sessions closer than `gap` to both joins them into one.
    Session { gap: i64 },
}

/// An `allowed_lateness` that never closes a window before the input ends: for input in no
/// time order, such as a historical file, every window stays open (the open windows share
/// the budget, past which the largest spill to disk) and no point is late.
pub const UNBOUNDED_LATENESS: i64 = i64::MAX;

/// The default of [`EventTimeBatches::with_max_late_fraction`]: a run in which more than half of
/// the timed points were late fails rather than return the rest.
pub const DEFAULT_MAX_LATE_FRACTION: f64 = 0.5;

/// Event-time windows over a stream of point batches: tumbling, sliding, or sessions per
/// cell ([`WindowKind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventTimeWindows {
    pub kind: WindowKind,
    /// How far the watermark trails the latest time read, in ticks: points out of order by
    /// up to this much are never late. [`UNBOUNDED_LATENESS`] keeps every window open until
    /// the input ends.
    pub allowed_lateness: i64,
}

impl EventTimeWindows {
    /// Tumbling windows of `size` ticks.
    pub fn new(size: i64, allowed_lateness: i64) -> Result<Self> {
        Self::checked(WindowKind::Tumbling { size }, allowed_lateness)
    }

    /// Sliding windows of `size` ticks starting every `slide` ticks; `slide` must be at
    /// most `size`, and equal to it gives tumbling windows.
    pub fn sliding(size: i64, slide: i64, allowed_lateness: i64) -> Result<Self> {
        let kind = if slide == size {
            WindowKind::Tumbling { size }
        } else {
            WindowKind::Sliding { size, slide }
        };
        Self::checked(kind, allowed_lateness)
    }

    /// Session windows per cell, closed by `gap` ticks without a point.
    pub fn session(gap: i64, allowed_lateness: i64) -> Result<Self> {
        Self::checked(WindowKind::Session { gap }, allowed_lateness)
    }

    fn checked(kind: WindowKind, allowed_lateness: i64) -> Result<Self> {
        let positive = |name: &str, v: i64| {
            if v <= 0 {
                Err(DggsStreamError::InvalidParameter(format!(
                    "{name} must be a positive number of time units, got {v}"
                )))
            } else {
                Ok(())
            }
        };
        match kind {
            WindowKind::Tumbling { size } => positive("window", size)?,
            WindowKind::Sliding { size, slide } => {
                positive("window", size)?;
                positive("slide", slide)?;
                if slide > size {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "slide ({slide}) must not exceed the window ({size}): points between \
                         windows would belong to none"
                    )));
                }
                let per_point = (size - 1) / slide + 1;
                if per_point > MAX_WINDOWS_PER_POINT {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "a window of {size} sliding by {slide} puts each point in {per_point} \
                         windows; at most {MAX_WINDOWS_PER_POINT} are allowed"
                    )));
                }
            }
            WindowKind::Session { gap } => positive("session gap", gap)?,
        }
        if allowed_lateness < 0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "allowed_lateness must not be negative, got {allowed_lateness}"
            )));
        }
        Ok(Self {
            kind,
            allowed_lateness,
        })
    }

    /// Whether these are session windows, whose bounds depend on each cell's points.
    pub fn is_session(&self) -> bool {
        matches!(self.kind, WindowKind::Session { .. })
    }

    /// The length and spacing of the windows; for sessions, those of a lone point's
    /// session `[t, t + gap)`, one starting at every tick.
    pub(crate) fn span(&self) -> (i64, i64) {
        match self.kind {
            WindowKind::Tumbling { size } => (size, size),
            WindowKind::Sliding { size, slide } => (size, slide),
            WindowKind::Session { gap } => (gap, 1),
        }
    }

    /// The start of the latest window holding time `t`; for sessions, `t`.
    pub fn start_of(&self, t: i64) -> i64 {
        let slide = self.span().1;
        t.div_euclid(slide).saturating_mul(slide)
    }

    /// The starts of every window holding time `t`, earliest first; for sessions, `t`.
    pub fn starts_of(&self, t: i64) -> impl Iterator<Item = i64> {
        self.exact_starts(t)
            .map(|start| start.max(i128::from(i64::MIN)) as i64)
    }

    // Keep starts distinct below the first Int64 tick until lateness is decided.
    fn exact_starts(&self, t: i64) -> impl Iterator<Item = i128> {
        let (size, slide) = self.span();
        let offset = t.rem_euclid(slide);
        let last = i128::from(t) - i128::from(offset);
        let count = if self.is_session() {
            1
        } else {
            (size - 1 - offset) / slide + 1
        };
        (0..count).rev().map(move |k| last - i128::from(k * slide))
    }

    /// The end (exclusive) of the window starting at `start`; for sessions, the end of a
    /// session whose last point is at `start`.
    pub fn end_of(&self, start: i64) -> i64 {
        self.exclusive_end(start).min(i128::from(i64::MAX)) as i64
    }

    pub(crate) fn exclusive_end(&self, start: i64) -> i128 {
        let (size, slide) = self.span();
        // A clipped first window still ends on the original grid.
        let aligned = if start == i64::MIN {
            i128::from(start) - i128::from(start.rem_euclid(slide))
        } else {
            i128::from(start)
        };
        aligned + i128::from(size)
    }

    /// The [`EvictionKey::EventTime`] key of the window starting at `start` (for sessions,
    /// of a session whose last point is at `start`): its negated last tick.
    pub fn key_of(&self, start: i64) -> f64 {
        -((self.exclusive_end(start) - 1) as f64)
    }

    /// The most windows open at once: those ending after the watermark and starting at or
    /// before the latest time read. Sessions are open per cell, so this is 1 for them.
    pub fn max_open(&self) -> usize {
        if self.is_session() {
            return 1;
        }
        let (size, slide) = self.span();
        let open = (self.allowed_lateness.saturating_add(size) / slide).saturating_add(1);
        usize::try_from(open).unwrap_or(usize::MAX)
    }
}

/// Most points [`EventTimeBatches`] returns in one chunk, each counted once per window it
/// goes to (sessions: once): a larger input batch is returned in several chunks, so the
/// windows a chunk opens before the windows it closes are drained stay bounded. A point
/// going to more windows than this is a chunk of its own.
pub const MAX_CHUNK_ROWS: usize = 1 << 20;

/// How a feed read from several partitions (of a Kafka topic, say) keeps its watermark: see
/// [`EventTimeBatches::with_partitions`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PartitionWatermarks {
    /// How many partitions the feed has. No window closes until each has sent a point or
    /// been idle for `idle_timeout`. `None`: only the partitions seen so far count, so
    /// points of one first seen after others have moved on may be late.
    pub expected: Option<usize>,
    /// Leave a partition out of the watermark while it has sent nothing for this long
    /// (wall clock), so a quiet one does not keep every window open. `None`: wait for it.
    pub idle_timeout: Option<Duration>,
}

/// The latest time of each partition, and the watermark they allow.
#[derive(Debug)]
struct PartitionClocks {
    options: PartitionWatermarks,
    /// Each partition's latest time and when it last sent a point.
    seen: FxHashMap<i64, (i64, Instant)>,
    started: Instant,
    /// The least of the partitions' latest times; never moves back.
    low: Option<i64>,
    /// Added to the wall clock.
    #[cfg(test)]
    skipped: Duration,
}

impl PartitionClocks {
    fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        let now = now + self.skipped;
        now
    }

    /// Bring `low` up to date with the partitions heard from by `now`.
    fn update(&mut self, now: Instant) {
        let PartitionWatermarks {
            expected,
            idle_timeout,
        } = self.options;
        let idle = |since: Instant| idle_timeout.is_some_and(|d| now.duration_since(since) >= d);
        if self.seen.len() < expected.unwrap_or(0) && !idle(self.started) {
            return;
        }
        let active = self.seen.values().filter(|(_, at)| !idle(*at));
        self.low = self.low.max(active.map(|(latest, _)| *latest).min());
    }

    /// Record a point of `partition` at time `t`, read at `now`.
    fn observe(&mut self, partition: i64, t: i64, now: Instant) {
        let known = self.seen.len();
        let clock = self.seen.entry(partition).or_insert((t, now));
        let before = clock.0;
        *clock = (before.max(t), now);
        // The least latest time only changes with the partition that holds it, or with the
        // set of partitions.
        if self.seen.len() != known || (t > before && self.low.is_none_or(|low| before <= low)) {
            self.update(now);
        }
    }
}

/// The point batches of a live feed (see [`crate::points::PointAggregator::push_batch`]),
/// in arrival order, as a [`ChunkSource`] in event time. Each batch carries an Int64
/// `time` column, in ticks of any unit (epoch milliseconds, say).
///
/// The watermark is the latest time read minus [`EventTimeWindows::allowed_lateness`].
/// Points are judged one by one in input order, so the result does not depend on how the
/// input is batched:
///
/// * Tumbling and sliding windows: a window has closed once the watermark reaches its end.
///   A point goes to each of its windows still open: those from the start in its added
///   Int64 `window_start` column, the earliest still open, to the latest holding its
///   `time` ([`EventTimeWindows::start_of`]), one every slide. Open windows are always the
///   latest of a point's windows, since later windows end later. A point whose windows
///   have all closed is late.
/// * Sessions: a point earlier than the watermark is late, since the session it would have
///   joined may have closed.
///
/// Each point kept is one row, with its `time`.
///
/// Late points are dropped and counted ([`Self::late`]), and so are points with a null
/// time ([`Self::untimed`]). The bound after a batch is the negated watermark: every point
/// still to come lies in a window, or extends a session to a last point, whose key
/// ([`EventTimeWindows::key_of`]) is at or below it.
pub struct EventTimeBatches<I> {
    batches: I,
    windows: EventTimeWindows,
    /// An input batch only partly returned, and the first row not yet judged.
    pending: Option<(RecordBatch, usize)>,
    /// Points per chunk, each counted once per window it goes to ([`MAX_CHUNK_ROWS`]).
    chunk_rows: usize,
    drain_on_advance: bool,
    /// The latest time read; `None` before any.
    latest: Option<i64>,
    ended: bool,
    late: u64,
    untimed: u64,
    /// Points with a time judged so far, late ones included.
    timed: u64,
    max_late_fraction: f64,
    partitions: Option<PartitionClocks>,
}

impl<I: Iterator<Item = Result<RecordBatch>>> EventTimeBatches<I> {
    pub fn new(batches: I, windows: EventTimeWindows) -> Self {
        Self {
            batches,
            windows,
            pending: None,
            chunk_rows: MAX_CHUNK_ROWS,
            drain_on_advance: false,
            latest: None,
            ended: false,
            late: 0,
            untimed: 0,
            timed: 0,
            max_late_fraction: DEFAULT_MAX_LATE_FRACTION,
            partitions: None,
        }
    }

    /// Keep a watermark per partition of the feed, named by the batches' Int64 `partition`
    /// column, and follow the slowest: the watermark is the least of the partitions' latest
    /// times, minus the allowed lateness. Reading one partition faster than another (a
    /// consumer catching up on a backlog) then makes no point late. Partitions idle for
    /// [`PartitionWatermarks::idle_timeout`] are left out until they send a point again;
    /// the watermark never moves back, so that point may be late. While every partition is
    /// idle the watermark stays where it is.
    ///
    /// Idleness is noticed when a batch arrives: a feed that has nothing to send can pass
    /// on an empty batch now and then, so windows close without waiting for a point.
    pub fn with_partitions(mut self, options: PartitionWatermarks) -> Result<Self> {
        if options.expected == Some(0) || options.idle_timeout == Some(Duration::ZERO) {
            return Err(DggsStreamError::InvalidParameter(
                "the number of partitions and the idle timeout must be positive".into(),
            ));
        }
        self.partitions = Some(PartitionClocks {
            options,
            seen: FxHashMap::default(),
            started: Instant::now(),
            low: None,
            #[cfg(test)]
            skipped: Duration::ZERO,
        });
        Ok(self)
    }

    /// Let `by` pass on the clock that decides which partitions are idle.
    #[cfg(test)]
    pub(crate) fn skip_time(&mut self, by: Duration) {
        if let Some(partitions) = &mut self.partitions {
            partitions.skipped += by;
        }
    }

    /// Fail at the end of the input if more than `fraction` of the timed points were late
    /// (default [`DEFAULT_MAX_LATE_FRACTION`]). So many late points mean the input is far
    /// from time order, and the windows emitted would miss most of it. `1` accepts any
    /// number of late points.
    pub fn with_max_late_fraction(mut self, fraction: f64) -> Result<Self> {
        if !(0.0..=1.0).contains(&fraction) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "max_late_fraction must be between 0 and 1, got {fraction}"
            )));
        }
        self.max_late_fraction = fraction;
        Ok(self)
    }

    /// The error for a run whose late points exceed [`Self::with_max_late_fraction`].
    fn check_late(&self) -> Result<()> {
        if self.late == 0 || self.late as f64 <= self.max_late_fraction * self.timed as f64 {
            return Ok(());
        }
        Err(DggsStreamError::InvalidParameter(format!(
            "{} of {} timed points ({:.1}%) arrived after their windows had closed and were \
             dropped, more than max_late_fraction ({}) allows: the input is far from time \
             order. Sort it by time, raise allowed_lateness to cover how far out of order it \
             is, or make allowed_lateness unbounded to keep every window open until the input \
             ends (for historical data). Set max_late_fraction to 1 to accept the drops.",
            self.late,
            self.timed,
            100.0 * self.late as f64 / self.timed as f64,
            self.max_late_fraction
        )))
    }

    pub fn windows(&self) -> EventTimeWindows {
        self.windows
    }

    /// The latest time read (with [`Self::with_partitions`], by the slowest partition)
    /// minus the allowed lateness; `None` before any point, and
    /// always with [`UNBOUNDED_LATENESS`]: no window then closes before the input ends,
    /// however far apart the times are (`latest - i64::MAX` would still be a finite time,
    /// some 292 years back at nanosecond ticks).
    pub fn watermark(&self) -> Option<i64> {
        if self.windows.allowed_lateness == UNBOUNDED_LATENESS {
            return None;
        }
        let latest = match &self.partitions {
            Some(partitions) => partitions.low,
            None => self.latest,
        };
        latest.map(|t| t.saturating_sub(self.windows.allowed_lateness))
    }

    /// Whether the input has ended: every point has been returned.
    pub fn ended(&self) -> bool {
        self.ended
    }

    /// Return at most `rows` points per chunk, and end a chunk where the latest window
    /// advances, so the consumer can drain the windows that close. With
    /// [`UNBOUNDED_LATENESS`] no window closes before the input ends, so chunks are not
    /// cut at each new window: that would only multiply the chunks.
    pub(crate) fn limit_window_chunks(&mut self, rows: usize) {
        self.chunk_rows = self.chunk_rows.min(rows.max(1));
        self.drain_on_advance = self.windows.allowed_lateness != UNBOUNDED_LATENESS;
    }

    #[cfg(test)]
    pub(crate) fn set_chunk_rows(&mut self, rows: usize) {
        self.chunk_rows = rows;
    }

    /// Points dropped because their window had closed before they arrived.
    pub fn late(&self) -> u64 {
        self.late
    }

    /// Points dropped because their time was null.
    pub fn untimed(&self) -> u64 {
        self.untimed
    }
}

impl<I: Iterator<Item = Result<RecordBatch>>> ChunkSource for EventTimeBatches<I> {
    type Chunk = RecordBatch;

    fn eviction_key(&self) -> EvictionKey {
        EvictionKey::EventTime
    }

    fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        let (batch, from) = match self.pending.take() {
            Some(pending) => pending,
            None => match self.batches.next().transpose()? {
                Some(batch) => (batch, 0),
                None => {
                    self.ended = true;
                    self.check_late()?;
                    return Ok(None);
                }
            },
        };
        let Some(time_index) = batch.schema.index_of(TIME_COLUMN) else {
            return Err(DggsStreamError::InvalidParameter(format!(
                "windowed point batches need an Int64 '{TIME_COLUMN}' column"
            )));
        };
        let ColumnArray::Int64 { values, validity } = &batch.columns[time_index] else {
            return Err(DggsStreamError::InvalidParameter(format!(
                "point column '{TIME_COLUMN}' must be Int64, got {:?}",
                batch.columns[time_index].data_type()
            )));
        };
        let partition = match &self.partitions {
            None => None,
            Some(_) => match batch.column_by_name(PARTITION_COLUMN) {
                Some(ColumnArray::Int64 {
                    values,
                    validity: None,
                }) => Some(values),
                _ => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "watermarks per partition need an Int64 '{PARTITION_COLUMN}' column \
                         without nulls"
                    )))
                }
            },
        };
        let now = self.partitions.as_mut().map(|p| {
            let now = p.now();
            p.update(now);
            now
        });
        let session = self.windows.is_session();
        let rows = values.len();
        let capacity = (rows - from).min(self.chunk_rows);
        let mut keep = Vec::with_capacity(capacity);
        let mut starts = Vec::with_capacity(if session { 0 } else { capacity });
        // The points kept, counted once per window they go to.
        let mut held = 0usize;
        // The first row left for the next chunk.
        let mut next = rows;
        for (i, &t) in values.iter().enumerate().skip(from) {
            if held >= self.chunk_rows {
                // The rest waits for the next call: the bound, the watermark of the points
                // judged so far, already holds for every point not yet judged.
                next = i;
                break;
            }
            if validity.as_ref().is_some_and(|v| !v[i]) {
                self.untimed += 1;
                continue;
            }
            let watermark = self.watermark();
            let before = keep.len();
            if session {
                if watermark.is_none_or(|w| t >= w) {
                    keep.push(i);
                    held += 1;
                }
            } else {
                // Let the consumer drain on each advance of the latest window.
                // Keep the advancing row pending until this chunk has been applied.
                if self.drain_on_advance
                    && held > 0
                    && self.latest.is_some_and(|latest| {
                        self.windows.start_of(t) > self.windows.start_of(latest)
                    })
                {
                    next = i;
                    break;
                }
                let (size, slide) = self.windows.span();
                // The earliest open window determines whether any required start
                // is unrepresentable. Closed windows never need an output key.
                let open = self.windows.exact_starts(t).find(|&start| {
                    watermark.is_none_or(|w| start + i128::from(size) > i128::from(w))
                });
                if let Some(start) = open {
                    if slide < size && start < i128::from(i64::MIN) {
                        return Err(DggsStreamError::InvalidParameter(
                            "sliding window start precedes the minimum Int64 tick".into(),
                        ));
                    }
                    let start = start.max(i128::from(i64::MIN)) as i64;
                    let windows = usize::try_from((self.windows.start_of(t) - start) / slide)
                        .map_or(usize::MAX, |n| n.saturating_add(1));
                    if held > 0 && held.saturating_add(windows) > self.chunk_rows {
                        // This point waits for the next chunk, unjudged.
                        next = i;
                        break;
                    }
                    keep.push(i);
                    starts.push(start);
                    held = held.saturating_add(windows);
                }
            }
            // Judged now: a point deferred to the next chunk above is counted there.
            self.timed += 1;
            if let (Some(clocks), Some(partition), Some(now)) =
                (&mut self.partitions, partition, now)
            {
                clocks.observe(partition[i], t, now);
            }
            if keep.len() == before {
                self.late += 1;
                continue;
            }
            self.latest = Some(self.latest.map_or(t, |l| l.max(t)));
        }
        // A partition heard from after a silence no longer leaves every partition idle.
        if let (Some(clocks), Some(now)) = (&mut self.partitions, now) {
            clocks.update(now);
        }
        let every_row = keep.len() == rows && keep.iter().enumerate().all(|(j, &i)| i == j);
        let mut fields = Vec::with_capacity(batch.schema.fields.len());
        let mut columns = Vec::with_capacity(batch.columns.len());
        for (index, (field, column)) in batch.schema.fields.iter().zip(&batch.columns).enumerate() {
            let replaced = field.name == WINDOW_COLUMN || field.name == PARTITION_COLUMN;
            if index != time_index && replaced {
                continue;
            }
            fields.push(field.clone());
            columns.push(if every_row {
                column.clone()
            } else {
                column.take(&keep)
            });
        }
        if !session {
            fields.push(ColumnField::new(WINDOW_COLUMN, ArrowDataType::Int64, false));
            columns.push(ColumnArray::Int64 {
                values: starts,
                validity: None,
            });
        }
        let chunk = RecordBatch::try_new(Arc::new(ColumnSchema::new(fields)), columns)?;
        if next < rows {
            self.pending = Some((batch, next));
        }
        Ok(Some(chunk))
    }

    fn unread_bound(&self) -> f64 {
        if self.ended {
            return f64::NEG_INFINITY;
        }
        // Consumers that need exactness (a nanosecond watermark has more digits than an
        // f64) compare `watermark()` and `ended()` instead. Every point still to come lies in a window ending after the watermark, whose
        // last tick is at or after it; or, for sessions, is at or after the watermark.
        self.watermark().map_or(f64::INFINITY, |w| -(w as f64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::points::input_schema;

    fn batch(lats: &[f64]) -> Result<RecordBatch> {
        RecordBatch::try_new(
            input_schema(false, false, false),
            vec![
                ColumnArray::Float64 {
                    values: vec![0.0; lats.len()],
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: lats.to_vec(),
                    validity: None,
                },
            ],
        )
    }

    #[test]
    fn north_to_south_bounds_follow_the_southernmost_point() {
        let mut source = PointBatches::new(
            vec![batch(&[50.0, 49.0]), batch(&[49.0, f64::NAN, 45.0])].into_iter(),
            PointOrder::NorthToSouth,
        );
        assert_eq!(source.eviction_key(), EvictionKey::Latitude);
        assert_eq!(source.unread_bound(), f64::INFINITY);
        source.next_chunk().unwrap().unwrap();
        assert_eq!(source.unread_bound(), 49.0);
        source.next_chunk().unwrap().unwrap();
        assert_eq!(source.unread_bound(), 45.0);
        assert!(source.next_chunk().unwrap().is_none());
        assert_eq!(source.unread_bound(), f64::NEG_INFINITY);
    }

    #[test]
    fn unsorted_points_are_rejected() {
        let mut source = PointBatches::new(
            vec![batch(&[50.0, 40.0]), batch(&[41.0])].into_iter(),
            PointOrder::NorthToSouth,
        );
        source.next_chunk().unwrap();
        let err = source.next_chunk().unwrap_err().to_string();
        assert!(err.contains("not sorted north to south"), "{err}");
        let mut within = PointBatches::new(
            vec![batch(&[40.0, 41.0])].into_iter(),
            PointOrder::NorthToSouth,
        );
        assert!(within.next_chunk().is_err());

        // Mid-batch failure leaves `unread_bound()` intact, and EOF latches `done`.
        let mut mid = PointBatches::new(
            vec![batch(&[50.0, 40.0, 45.0])].into_iter(),
            PointOrder::NorthToSouth,
        );
        assert!(mid.next_chunk().is_err());
        assert_eq!(mid.unread_bound(), f64::INFINITY);

        struct PulseThenValue(u8);
        impl Iterator for PulseThenValue {
            type Item = Result<RecordBatch>;
            fn next(&mut self) -> Option<Self::Item> {
                self.0 += 1;
                match self.0 {
                    1 => Some(batch(&[50.0])),
                    2 => None,
                    3 => Some(batch(&[40.0])),
                    _ => None,
                }
            }
        }
        let mut non_fused = PointBatches::new(PulseThenValue(0), PointOrder::NorthToSouth);
        assert!(non_fused.next_chunk().unwrap().is_some());
        assert!(non_fused.next_chunk().unwrap().is_none());
        assert!(non_fused.next_chunk().unwrap().is_none());
    }

    #[test]
    fn unordered_points_bound_nothing_until_the_end() {
        let mut source = PointBatches::new(vec![batch(&[10.0])].into_iter(), PointOrder::Unordered);
        assert_eq!(source.eviction_key(), EvictionKey::None);
        source.next_chunk().unwrap();
        assert_eq!(source.unread_bound(), f64::INFINITY);
        source.next_chunk().unwrap();
        assert_eq!(source.unread_bound(), f64::NEG_INFINITY);
    }

    /// Points of `(partition, time)` as one batch.
    fn feed(rows: &[(i64, i64)]) -> RecordBatch {
        let schema = ColumnSchema::new(vec![
            ColumnField::new(TIME_COLUMN, ArrowDataType::Int64, false),
            ColumnField::new(PARTITION_COLUMN, ArrowDataType::Int64, false),
        ]);
        let column = |f: fn(&(i64, i64)) -> i64| ColumnArray::Int64 {
            values: rows.iter().map(f).collect(),
            validity: None,
        };
        RecordBatch::try_new(Arc::new(schema), vec![column(|r| r.1), column(|r| r.0)]).unwrap()
    }

    #[test]
    fn the_slowest_partition_holds_the_watermark() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        // Partition 0 is read far ahead of partition 1, as when catching up on a backlog.
        let rows = [(0, 5), (0, 95), (1, 3), (1, 12), (0, 97), (1, 40)];
        let drain = |options: Option<PartitionWatermarks>, size: usize| {
            let batches: Vec<_> = rows.chunks(size).map(|r| Ok(feed(r))).collect();
            let mut source = EventTimeBatches::new(batches.into_iter(), windows)
                .with_max_late_fraction(1.0)
                .unwrap();
            if let Some(options) = options {
                source = source.with_partitions(options).unwrap();
            }
            let mut last = None;
            while let Some(chunk) = source.next_chunk().unwrap() {
                assert!(chunk.schema.index_of(PARTITION_COLUMN).is_none() || options.is_none());
                last = source.watermark();
            }
            (source.late(), last)
        };
        let expected = |n| {
            Some(PartitionWatermarks {
                expected: Some(n),
                idle_timeout: None,
            })
        };
        for size in 1..=rows.len() {
            assert_eq!(drain(None, size), (3, Some(97)));
            assert_eq!(drain(expected(2), size), (0, Some(40)));
            // A third partition that never sends holds every window open.
            assert_eq!(drain(expected(3), size), (0, None));
            // Not told of partition 1, partition 0 alone moves the watermark first.
            assert_eq!(drain(Some(PartitionWatermarks::default()), size).0, 3);
        }
    }

    #[test]
    fn an_idle_partition_is_left_out_until_it_sends_again() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let batches = vec![
            feed(&[(0, 50), (1, 20)]),
            feed(&[(0, 60)]),
            feed(&[]),
            feed(&[(1, 70), (0, 65)]),
            feed(&[]),
            feed(&[(0, 80)]),
        ];
        let options = PartitionWatermarks {
            expected: Some(3),
            idle_timeout: Some(Duration::from_secs(30)),
        };
        let mut source = EventTimeBatches::new(batches.into_iter().map(Ok), windows)
            .with_partitions(options)
            .unwrap();
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), None, "partition 2 may still send");
        source.skip_time(Duration::from_secs(20));
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), None);
        source.skip_time(Duration::from_secs(15));
        // An empty batch is enough to notice that 1 and 2 have gone quiet.
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), Some(60));
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), Some(65), "partition 1 counts again");
        source.skip_time(Duration::from_secs(100));
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), Some(65), "all idle: it stays");
        // The first to send again moves it on at once: the others are still idle.
        source.next_chunk().unwrap();
        assert_eq!(source.watermark(), Some(80));
        assert_eq!(source.late(), 0);
    }

    #[test]
    fn partition_watermarks_need_their_column_and_positive_options() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let source = || EventTimeBatches::new(vec![batch(&[1.0])].into_iter(), windows);
        for options in [
            PartitionWatermarks {
                expected: Some(0),
                idle_timeout: None,
            },
            PartitionWatermarks {
                expected: None,
                idle_timeout: Some(Duration::ZERO),
            },
        ] {
            assert!(source().with_partitions(options).is_err());
        }
        let bare = ColumnSchema::new(vec![ColumnField::new(
            TIME_COLUMN,
            ArrowDataType::Int64,
            false,
        )]);
        let times = ColumnArray::Int64 {
            values: vec![1],
            validity: None,
        };
        let batch = RecordBatch::try_new(Arc::new(bare), vec![times]).unwrap();
        let mut source = EventTimeBatches::new(std::iter::once(Ok(batch)), windows)
            .with_partitions(PartitionWatermarks::default())
            .unwrap();
        let err = source.next_chunk().unwrap_err().to_string();
        assert!(err.contains("'partition' column"), "{err}");
    }

    #[test]
    fn the_watermark_is_the_slowest_partition_heard_from() {
        let clocks = |expected, idle_timeout| PartitionClocks {
            options: PartitionWatermarks {
                expected,
                idle_timeout,
            },
            seen: FxHashMap::default(),
            started: Instant::now(),
            low: None,
            skipped: Duration::ZERO,
        };
        let mut c = clocks(Some(2), None);
        let start = c.started;
        c.observe(0, 50, start);
        assert_eq!(c.low, None, "a partition is still to be heard from");
        // The partition that completes the set decides, though it is not later than itself.
        c.observe(1, 20, start);
        assert_eq!(c.low, Some(20));
        c.observe(0, 90, start);
        assert_eq!(c.low, Some(20), "the other partition did not move");
        c.observe(1, 10, start);
        assert_eq!(c.low, Some(20), "an earlier point moves nothing");
        c.observe(1, 60, start);
        assert_eq!(c.low, Some(60));

        // A partition is idle once it has sent nothing for exactly the timeout.
        let timeout = Duration::from_secs(10);
        let mut c = clocks(None, Some(timeout));
        c.observe(0, 50, start);
        c.observe(1, 20, start);
        assert_eq!(
            c.low,
            Some(50),
            "without a number, each new partition may be behind"
        );
        c.observe(0, 90, start + timeout - Duration::from_nanos(1));
        c.update(start + timeout - Duration::from_nanos(1));
        assert_eq!(c.low, Some(50));
        c.update(start + timeout);
        assert_eq!(c.low, Some(90));
        // With every partition idle the watermark stays.
        c.update(start + 3 * timeout);
        assert_eq!(c.low, Some(90));
        // A silent partition is waited for only until the timeout.
        let mut c = clocks(Some(2), Some(timeout));
        let start = c.started;
        c.observe(0, 50, start + timeout / 2);
        assert_eq!(c.low, None);
        c.observe(0, 70, start + timeout);
        assert_eq!(c.low, Some(70));
    }
}
