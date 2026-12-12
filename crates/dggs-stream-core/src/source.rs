//! Inputs read as an ordered list of chunks, each with a certified bound, so that cells
//! finish (and leave memory) before the input ends.
//!
//! This is the source abstraction described under "Future Directions" in the
//! repository `README.md`. A [`ChunkSource`](crate::source::ChunkSource) supplies three things:
//!
//! * its chunks, in order ([`ChunkSource::next_chunk`](crate::source::ChunkSource::next_chunk));
//! * a bound on the samples of every chunk not yet returned
//!   ([`ChunkSource::unread_bound`](crate::source::ChunkSource::unread_bound)), in the space its [`EvictionKey`](crate::source::EvictionKey) names;
//! * the samples of each chunk (the chunk type itself).
//!
//! A consumer keys each cell in the same space. A cell whose key exceeds the unread bound
//! can receive no more samples, so it is complete. With [`EvictionKey::Latitude`](crate::source::EvictionKey::Latitude) the key
//! is a lower bound of the cell's latitudes ([`compute_cell_south_lat_for`]), the rule
//! the raster engine uses for north-up rasters
//! ([`EvictionSpace::Latitude`](crate::aggregator::multi_horizon::eviction_space::EvictionSpace::Latitude)).
//!
//! [`PointBatches`](crate::source::PointBatches) reads point batches; [`PointAggregator::run`] consumes them.
//! [`RasterChunks`](crate::source::RasterChunks) reads a raster mosaic's decoded chunks
//! in batches; the raster controller
//! ([`MultiHorizonStreamer`](crate::aggregator::multi_horizon::MultiHorizonStreamer))
//! consumes it, keying cells in the mosaic's eviction space.
//! [`TransferBlocks`](crate::source::TransferBlocks) reads the planned pixel blocks of the
//! `interpolate` and `overlay` transfer modes with their windows;
//! [`TransferStream`](crate::transfer::TransferStream) consumes it.
//! [`EventTimeBatches`](crate::source::EventTimeBatches) reads the point batches of a live
//! feed in arrival order and assigns each point a tumbling event-time window;
//! [`WindowedPointAggregator`](crate::points::WindowedPointAggregator) consumes it,
//! completing each window's cells once the watermark passes the window's end.
//!
//! [`compute_cell_south_lat_for`]: crate::aggregator::horizon_streamer::compute_cell_south_lat_for
//! [`PointAggregator::run`]: crate::points::PointAggregator::run

use crate::columnar::{ArrowDataType, ColumnField, ColumnSchema};
use crate::columnar::{ColumnArray, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::points::{LAT_COLUMN, TIME_COLUMN, WINDOW_COLUMN};
use std::sync::Arc;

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
}

impl<I: Iterator<Item = Result<RecordBatch>>> PointBatches<I> {
    pub fn new(batches: I, order: PointOrder) -> Self {
        Self {
            batches,
            order,
            bound: f64::INFINITY,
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
        let Some(batch) = self.batches.next().transpose()? else {
            self.bound = f64::NEG_INFINITY;
            return Ok(None);
        };
        if self.order == PointOrder::NorthToSouth {
            let Some(ColumnArray::Float64 { values, validity }) = batch.column_by_name(LAT_COLUMN)
            else {
                // `push_batch` reports the missing or mistyped column.
                return Ok(Some(batch));
            };
            // Points the aggregator skips (null or outside -90..=90) do not count.
            for (i, &lat) in values.iter().enumerate() {
                if !(-90.0..=90.0).contains(&lat) || validity.as_ref().is_some_and(|v| !v[i]) {
                    continue;
                }
                if lat > self.bound {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "points are not sorted north to south: latitude {lat} follows {}",
                        self.bound
                    )));
                }
                self.bound = lat;
            }
        }
        Ok(Some(batch))
    }

    fn unread_bound(&self) -> f64 {
        // Unordered batches leave the bound at infinity until the end.
        self.bound
    }
}

/// Tumbling event-time windows over a stream of point batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventTimeWindows {
    /// Window length in ticks of the time column; windows are `[k * size, (k + 1) * size)`.
    pub size: i64,
    /// How far the watermark trails the latest time read, in ticks: points out of order by
    /// up to this much are never late.
    pub allowed_lateness: i64,
}

impl EventTimeWindows {
    pub fn new(size: i64, allowed_lateness: i64) -> Result<Self> {
        if size <= 0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "window must be a positive number of time units, got {size}"
            )));
        }
        if allowed_lateness < 0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "allowed_lateness must not be negative, got {allowed_lateness}"
            )));
        }
        Ok(Self {
            size,
            allowed_lateness,
        })
    }

    /// The start of the window holding time `t`.
    pub fn start_of(&self, t: i64) -> i64 {
        t.div_euclid(self.size).saturating_mul(self.size)
    }

    /// The end (exclusive) of the window starting at `start`.
    pub fn end_of(&self, start: i64) -> i64 {
        start.saturating_add(self.size)
    }

    /// The [`EvictionKey::EventTime`] key of the window starting at `start`: its negated
    /// last tick.
    pub fn key_of(&self, start: i64) -> f64 {
        -((self.end_of(start) - 1) as f64)
    }

    /// The most windows open at once: those ending after the watermark and starting at or
    /// before the latest time read.
    pub fn max_open(&self) -> usize {
        usize::try_from(self.allowed_lateness / self.size + 2).unwrap_or(usize::MAX)
    }
}

/// The point batches of a live feed (see [`crate::points::PointAggregator::push_batch`]),
/// in arrival order, as a [`ChunkSource`] in event time. Each batch carries an Int64
/// `time` column, in ticks of any unit (epoch milliseconds, say).
///
/// The watermark is the latest time read minus [`EventTimeWindows::allowed_lateness`], and
/// a window has closed once the watermark reaches its end. Each batch returned holds the
/// points whose window was still open when they were read, judged point by point in input
/// order so the result does not depend on how the input is batched, with their window's
/// start in an Int64 `window_start` column in place of `time`. The others are late:
/// dropped and counted ([`Self::late`]). Points with a null time are dropped and counted
/// too ([`Self::untimed`]). The bound after a batch is the negated watermark: every point
/// still to come lies in a window whose key ([`EventTimeWindows::key_of`]) is at or below
/// it.
pub struct EventTimeBatches<I> {
    batches: I,
    windows: EventTimeWindows,
    /// The latest time read; `None` before any.
    latest: Option<i64>,
    ended: bool,
    late: u64,
    untimed: u64,
}

impl<I: Iterator<Item = Result<RecordBatch>>> EventTimeBatches<I> {
    pub fn new(batches: I, windows: EventTimeWindows) -> Self {
        Self {
            batches,
            windows,
            latest: None,
            ended: false,
            late: 0,
            untimed: 0,
        }
    }

    pub fn windows(&self) -> EventTimeWindows {
        self.windows
    }

    /// The latest time read minus the allowed lateness; `None` before any point.
    pub fn watermark(&self) -> Option<i64> {
        self.latest
            .map(|t| t.saturating_sub(self.windows.allowed_lateness))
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
        let Some(batch) = self.batches.next().transpose()? else {
            self.ended = true;
            return Ok(None);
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
        let mut keep = Vec::with_capacity(values.len());
        let mut starts = Vec::with_capacity(values.len());
        for (i, &t) in values.iter().enumerate() {
            if validity.as_ref().is_some_and(|v| !v[i]) {
                self.untimed += 1;
                continue;
            }
            let start = self.windows.start_of(t);
            // Late: its window ended at or before the watermark of the points before it.
            if self
                .watermark()
                .is_some_and(|w| self.windows.end_of(start) <= w)
            {
                self.late += 1;
                continue;
            }
            self.latest = Some(self.latest.map_or(t, |l| l.max(t)));
            keep.push(i);
            starts.push(start);
        }
        let mut fields = Vec::with_capacity(batch.schema.fields.len());
        let mut columns = Vec::with_capacity(batch.columns.len());
        for (index, (field, column)) in batch.schema.fields.iter().zip(&batch.columns).enumerate() {
            if index == time_index || field.name == WINDOW_COLUMN {
                continue;
            }
            fields.push(field.clone());
            columns.push(if keep.len() == column.len() {
                column.clone()
            } else {
                column.take(&keep)
            });
        }
        fields.push(ColumnField::new(WINDOW_COLUMN, ArrowDataType::Int64, false));
        columns.push(ColumnArray::Int64 {
            values: starts,
            validity: None,
        });
        RecordBatch::try_new(Arc::new(ColumnSchema::new(fields)), columns).map(Some)
    }

    fn unread_bound(&self) -> f64 {
        if self.ended {
            return f64::NEG_INFINITY;
        }
        // Every point still to come lies in a window ending after the watermark, whose
        // last tick is at or after it.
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
}
