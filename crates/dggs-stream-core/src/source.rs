//! Inputs read as an ordered list of chunks, each with a certified bound, so that cells
//! finish (and leave memory) before the input ends.
//!
//! This is the source abstraction described under "Beyond Rasters" in
//! `docs/architecture-evolution.md`. A [`ChunkSource`](crate::source::ChunkSource) supplies three things:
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
//! consumes it, keying cells in the mosaic's eviction space. An event-time key (for live
//! feeds, which also needs time windows) is not yet defined.
//!
//! [`compute_cell_south_lat_for`]: crate::aggregator::horizon_streamer::compute_cell_south_lat_for
//! [`PointAggregator::run`]: crate::points::PointAggregator::run

use crate::columnar::{ColumnArray, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::points::LAT_COLUMN;

pub use crate::aggregator::multi_horizon::raster_source::RasterChunks;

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
}
