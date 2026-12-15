//! Aggregation of polygons onto cells by area share (see [`crate::geometries`]).
//!
//! A [`GeometryAggregator`] turns each polygon into its cells' shares and adds them to
//! the same cell store, budget, spilling and output as a [`PointAggregator`]: a polygon is
//! a point whose weight is split over many cells.

use std::borrow::Cow;

use geo_types::MultiPolygon;
use rayon::prelude::*;

use super::{PointAggregator, PointKind, Points, PointsConfig, Share};
use crate::columnar::{ColumnArray, ColumnSchema, RecordBatch};
use crate::encoding::wkb_reader::wkb_to_multipolygon;
use crate::error::{DggsStreamError, Result};
use crate::geometries::{polygon_shares_into, CellShare, Scratch};
use crate::scalar_ops::PolygonToCellsError;
use crate::source::ChunkSource;

/// The WKB column a polygon batch is read from ([`GeometryAggregator::push_batch`]).
pub const GEOMETRY_COLUMN: &str = "geometry";

/// A Float64 column read from a batch (Int64 values converted), with its validity.
type FloatColumn<'a> = (Cow<'a, [f64]>, Option<&'a [bool]>);

/// Most polygons indexed in parallel before their shares are applied. Fewer are taken
/// when they have many cells, so that a window holds about the aggregator's
/// `window_shares` shares (see [`PointAggregator::push_geometries`]).
const WINDOW_GEOMETRIES: usize = 1024;

/// Indexes items `0..n` with `index`, in parallel when `parallel`, and passes their
/// results to `apply` in input order, a run of consecutive items at a time. Returns the
/// most results (summed lengths) held at once.
///
/// Results are held until every earlier item's are ready, so their total is bounded: no
/// item is started once `window_shares` are held, except the first not yet applied, which
/// keeps every window moving. At most `window_shares` plus one item a thread are held,
/// however the items' sizes vary. Items finished out of order wait for the next window
/// rather than being indexed again. Windows are also sized from the last one's mean
/// ([`window_geometries`]), so that the bound rarely stops a window early.
fn index_in_windows<T: Send, S: Default + Send>(
    n: usize,
    window_shares: usize,
    parallel: bool,
    index: impl Fn(&mut S, usize) -> Result<Vec<T>> + Sync,
    mut apply: impl FnMut(&[Vec<T>]) -> Result<()>,
) -> Result<usize> {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let threads = if parallel {
        rayon::current_num_threads()
    } else {
        1
    };
    // Results of items `start..`, in order: `None` until indexed.
    let mut pending: Vec<Option<Vec<T>>> = Vec::new();
    let (mut start, mut held, mut peak) = (0, 0, 0);
    let mut per_item = None;
    while start < n {
        let window = window_geometries(window_shares, per_item, threads);
        let end = (start + window).min(n).max(start + pending.len());
        pending.resize_with(end - start, || None);
        let queued = AtomicUsize::new(held);
        let fill = |scratch: &mut S, (k, slot): (usize, &mut Option<Vec<T>>)| -> Result<()> {
            if slot.is_some() || (k > 0 && queued.load(Relaxed) >= window_shares) {
                return Ok(());
            }
            let result = index(scratch, start + k)?;
            queued.fetch_add(result.len(), Relaxed);
            *slot = Some(result);
            Ok(())
        };
        if parallel {
            pending
                .par_iter_mut()
                .enumerate()
                .try_for_each_init(S::default, fill)?;
        } else {
            let mut scratch = S::default();
            for item in pending.iter_mut().enumerate() {
                fill(&mut scratch, item)?;
            }
        }
        peak = peak.max(queued.into_inner());
        // The first item is always indexed, so at least one is ready.
        let ready = pending.iter().take_while(|r| r.is_some()).count();
        let chunks: Vec<Vec<T>> = pending
            .drain(..ready)
            .map(Option::unwrap_or_default)
            .collect();
        let applied: usize = chunks.iter().map(Vec::len).sum();
        held = pending.iter().flatten().map(Vec::len).sum();
        per_item = Some(applied as f64 / ready as f64);
        apply(&chunks)?;
        start += ready;
    }
    Ok(peak)
}

/// The polygons to index in the next window: enough for about `window_shares` shares at
/// `per_polygon` shares each (the last window's mean; `None` before any), at least one
/// per thread, and at most [`WINDOW_GEOMETRIES`].
fn window_geometries(window_shares: usize, per_polygon: Option<f64>, threads: usize) -> usize {
    let threads = threads.clamp(1, WINDOW_GEOMETRIES);
    match per_polygon {
        // The first window is one polygon a thread: the polygons' size is not yet known.
        None => threads,
        Some(per) => {
            let fit = (window_shares as f64 / per.max(1.0)).floor();
            (fit.min(WINDOW_GEOMETRIES as f64) as usize).max(threads)
        }
    }
}

/// What a polygon adds to each cell it overlaps, as the weight of its value there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GeometryWeight {
    /// The fraction of the polygon's area in the cell. A cell's `sum` is the share of
    /// each polygon's value that falls in it, so values that are totals (population,
    /// emissions) are split over cells and conserved; `count` is the expected number of
    /// polygons.
    #[default]
    Fraction,
    /// The polygon's area in the cell, in square metres. A cell's `mean` is the
    /// area-weighted average of the values over the part of the cell polygons cover,
    /// for values that are densities or rates (temperature, price per m²); `count` is the
    /// covered area.
    Area,
}

impl GeometryWeight {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fraction" => Some(Self::Fraction),
            "area" => Some(Self::Area),
            _ => None,
        }
    }

    fn of(self, share: &CellShare) -> f64 {
        match self {
            Self::Fraction => share.fraction,
            Self::Area => share.area_m2,
        }
    }
}

/// A batch of polygons' values: each `None`, or as long as the polygons.
#[derive(Debug, Clone, Copy, Default)]
pub struct GeometryValues<'a> {
    /// The value aggregated per cell; without it, each polygon counts as 1. A categorical
    /// scan rounds it to a class code unless `classes` is given.
    pub values: Option<&'a [f64]>,
    /// Integer class codes for a categorical scan, used in place of `values`.
    pub classes: Option<&'a [i64]>,
    /// Positive polygon weights, multiplying the [`GeometryWeight`].
    pub weights: Option<&'a [f64]>,
}

/// Streaming aggregation of polygons into cells at one or more resolutions, by area share
/// ([`GeometryWeight`]). Its output has the schema of a [`PointAggregator`]'s.
///
/// Every cell completes when the source ends; within
/// [`PointsConfig::aggregation_budget_bytes`] the open cells spill to disk and are merged
/// back, so memory stays bounded however many cells the polygons reach. The accuracy
/// options of [`PointsConfig`] do not apply.
pub struct GeometryAggregator {
    inner: PointAggregator,
}

impl GeometryAggregator {
    pub fn new(config: PointsConfig, weight: GeometryWeight) -> Result<Self> {
        let mut inner = PointAggregator::new(config)?;
        inner.geometry = Some(weight);
        Ok(Self { inner })
    }

    /// Polygons with at least one cell share, aggregated so far.
    pub fn geometries(&self) -> u64 {
        self.inner.points
    }

    /// Polygons skipped: invalid or empty WKB, no area, a coordinate outside WGS84, a
    /// missing or non-finite value (when values are given), or a weight that is not
    /// positive and finite.
    pub fn skipped(&self) -> u64 {
        self.inner.skipped
    }

    /// Open cells, over all resolutions.
    pub fn cell_count(&self) -> usize {
        self.inner.cell_count()
    }

    /// Sorted runs of cells written to disk past the budget.
    pub fn spill_run_count(&self) -> u64 {
        self.inner.spill_run_count()
    }

    /// Bytes written to spill runs, merges included.
    pub fn spill_bytes_written(&self) -> u64 {
        self.inner.spill_bytes_written()
    }

    /// Add polygons given as WKB `POLYGON` or `MULTIPOLYGON` (WGS84 longitude/latitude
    /// degrees), with `values` per polygon.
    pub fn push_wkb(&mut self, wkb: &[&[u8]], values: GeometryValues<'_>) -> Result<()> {
        self.inner
            .push_geometries(wkb.len(), values, |i| Ok(wkb_to_multipolygon(wkb[i]).ok()))
    }

    /// Add polygons (WGS84 longitude/latitude degrees), with `values` per polygon.
    pub fn push_polygons(
        &mut self,
        polygons: &[MultiPolygon<f64>],
        values: GeometryValues<'_>,
    ) -> Result<()> {
        self.inner
            .push_geometries(polygons.len(), values, |i| Ok(Some(polygons[i].clone())))
    }

    /// Add one batch read by name: [`GEOMETRY_COLUMN`] (Binary WKB), and optionally
    /// `value` (Float64, or Int64 class codes) and `weight` (Float64). A null geometry,
    /// value or weight skips its row.
    pub fn push_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.inner.push_geometry_batch(batch)
    }

    /// The output schema, as [`PointAggregator::schema`].
    pub fn schema(&self) -> ColumnSchema {
        self.inner.schema()
    }

    /// The schema of the emitted batches for `projection`, as
    /// [`PointAggregator::output_schema`].
    pub fn output_schema(&self, projection: Option<&[usize]>) -> Result<ColumnSchema> {
        self.inner.output_schema(projection)
    }

    /// Aggregate every batch of `source` (unordered), passing the cells to `emit`, as
    /// [`PointAggregator::run`].
    pub fn run<S: ChunkSource<Chunk = RecordBatch>>(
        &mut self,
        source: &mut S,
        projection: Option<&[usize]>,
        emit: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.inner.run(source, projection, emit)
    }

    /// The next batch of cells, as [`PointAggregator::next_output`]: every cell completes
    /// when the source ends.
    pub fn next_output<S: ChunkSource<Chunk = RecordBatch>>(
        &mut self,
        source: &mut S,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        self.inner.next_output(source, projection)
    }

    /// Finish into one batch of every cell, as [`PointAggregator::finish`].
    pub fn finish(self, projection: Option<&[usize]>) -> Result<RecordBatch> {
        self.inner.finish(projection)
    }
}

impl PointAggregator {
    /// Add `n` polygons, the `i`th from `polygon(i)` (`None` to skip it), with `values`:
    /// each split into its cells' shares at every resolution, in parallel, and applied in
    /// input order.
    fn push_geometries(
        &mut self,
        n: usize,
        values: GeometryValues<'_>,
        polygon: impl Fn(usize) -> Result<Option<MultiPolygon<f64>>> + Sync,
    ) -> Result<()> {
        let weight_by = self
            .geometry
            .expect("push_geometries is only called on a geometry aggregator");
        // The polygons' values as a point batch: shares refer to their rows, and the
        // accumulators read values and weights from it as from points.
        let origin = vec![0.0; n];
        let points = Points {
            lons: &origin,
            lats: &origin,
            values: values.values,
            classes: values.classes,
            weights: values.weights,
            accuracy: None,
        }
        .checked(self.config.kind)?;
        let valid = |i: usize| points.is_valid(i, f64::INFINITY);
        let (grid, resolutions) = (self.config.grid, self.resolutions.clone());
        let resolutions = &resolutions;
        let parallel = rayon::current_thread_index().is_none() && n > 1;
        let index = |scratch: &mut (Scratch, Vec<CellShare>), i: usize| -> Result<Vec<Share>> {
            let mut shares = Vec::new();
            if !valid(i) {
                return Ok(shares);
            }
            let Some(polygon) = polygon(i)? else {
                return Ok(shares);
            };
            let (scratch, cells) = scratch;
            for (slot, &res) in resolutions.iter().enumerate() {
                match polygon_shares_into(grid, res, &polygon, scratch, cells) {
                    Ok(()) => {}
                    Err(PolygonToCellsError::InvalidGeometry(_)) => return Ok(Vec::new()),
                    Err(err) => {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "polygon {i} at resolution {res}: {err}"
                        )))
                    }
                }
                shares.extend(cells.iter().map(|c| Share {
                    point: i,
                    slot,
                    cell: c.cell,
                    fraction: weight_by.of(c),
                }));
            }
            Ok(shares)
        };
        let mut placed = 0u64;
        index_in_windows(n, self.window_shares, parallel, index, |chunks| {
            placed += super::placed_points(&points, chunks);
            self.apply_shares(&points, chunks.iter().flatten())
        })?;
        self.points += placed;
        self.skipped += n as u64 - placed;
        self.peak_open = self.peak_open.max(self.cell_count());
        Ok(())
    }

    /// [`GeometryAggregator::push_batch`].
    pub(super) fn push_geometry_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let invalid = |message: String| DggsStreamError::InvalidParameter(message);
        let (wkb, wkb_valid) = match batch.column_by_name(GEOMETRY_COLUMN) {
            Some(ColumnArray::Binary { values, validity }) => (values, validity.as_deref()),
            Some(other) => {
                return Err(invalid(format!(
                    "geometry column '{GEOMETRY_COLUMN}' must be Binary (WKB), got {:?}",
                    other.data_type()
                )))
            }
            None => {
                return Err(invalid(format!(
                    "geometry batch has no '{GEOMETRY_COLUMN}' column"
                )))
            }
        };
        let n = wkb.len();
        let float = |name: &str| -> Result<Option<FloatColumn<'_>>> {
            match batch.column_by_name(name) {
                None => Ok(None),
                Some(ColumnArray::Float64 { values, validity }) => Ok(Some((
                    Cow::Borrowed(values.as_slice()),
                    validity.as_deref(),
                ))),
                Some(ColumnArray::Int64 { values, validity }) if name == super::VALUE_COLUMN => {
                    Ok(Some((
                        Cow::Owned(values.iter().map(|&v| v as f64).collect()),
                        validity.as_deref(),
                    )))
                }
                Some(other) => Err(invalid(format!(
                    "geometry column '{name}' must be Float64, got {:?}",
                    other.data_type()
                ))),
            }
        };
        let classes = match (self.config.kind, batch.column_by_name(super::VALUE_COLUMN)) {
            (PointKind::Categorical, Some(ColumnArray::Int64 { values, validity })) => {
                Some((values.as_slice(), validity.as_deref()))
            }
            _ => None,
        };
        let values = if classes.is_some() {
            None
        } else {
            float(super::VALUE_COLUMN)?
        };
        let weights = float(super::WEIGHT_COLUMN)?;
        // A null geometry, value or weight drops its row.
        let is = |validity: Option<&[bool]>, i: usize| validity.is_none_or(|v| v[i]);
        let keep = |i: usize| {
            is(wkb_valid, i)
                && values.as_ref().is_none_or(|(_, v)| is(*v, i))
                && classes.is_none_or(|(_, v)| is(v, i))
                && weights.as_ref().is_none_or(|(_, v)| is(*v, i))
        };
        let rows: Vec<&[u8]> = wkb.iter().map(Vec::as_slice).collect();
        let geometry_values = GeometryValues {
            values: values.as_ref().map(|(v, _)| v.as_ref()),
            classes: classes.map(|(c, _)| c),
            weights: weights.as_ref().map(|(w, _)| w.as_ref()),
        };
        self.push_geometries(n, geometry_values, |i| {
            Ok(if keep(i) {
                wkb_to_multipolygon(rows[i]).ok()
            } else {
                None
            })
        })
        // Dropped rows yield no shares, so they count as skipped.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columnar::{ArrowDataType, ColumnField};
    use crate::grid::GridKind;
    use crate::source::{PointBatches, PointOrder};
    use geo_types::{polygon, Polygon};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn rect(w: f64, s: f64, e: f64, n: f64) -> Polygon<f64> {
        polygon![(x: w, y: s), (x: e, y: s), (x: e, y: n), (x: w, y: n), (x: w, y: s)]
    }

    fn wkb(p: &Polygon<f64>) -> Vec<u8> {
        let ring = &p.exterior().0;
        let mut out = vec![1u8, 3, 0, 0, 0, 1, 0, 0, 0];
        out.extend((ring.len() as u32).to_le_bytes());
        for c in ring {
            out.extend(c.x.to_le_bytes());
            out.extend(c.y.to_le_bytes());
        }
        out
    }

    fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ColumnArray {
        batch.column_by_name(name).unwrap()
    }

    fn f64s(batch: &RecordBatch, name: &str) -> Vec<f64> {
        match column(batch, name) {
            ColumnArray::Float64 { values, .. } => values.clone(),
            other => panic!("{name}: {other:?}"),
        }
    }

    fn u64s(batch: &RecordBatch, name: &str) -> Vec<u64> {
        match column(batch, name) {
            ColumnArray::UInt64 { values, .. } => values.clone(),
            ColumnArray::UInt8 { values, .. } => values.iter().map(|&v| u64::from(v)).collect(),
            other => panic!("{name}: {other:?}"),
        }
    }

    /// Two tracts side by side, and one inside the first.
    fn tracts() -> Vec<MultiPolygon<f64>> {
        vec![
            MultiPolygon(vec![rect(2.0, 48.0, 2.4, 48.3)]),
            MultiPolygon(vec![rect(2.4, 48.0, 2.8, 48.3)]),
            MultiPolygon(vec![rect(2.1, 48.1, 2.2, 48.2)]),
        ]
    }

    #[test]
    fn extensive_values_are_split_and_conserved_at_every_resolution() {
        let mut config = PointsConfig::new(GridKind::H3, vec![6, 8]);
        config.quantiles = Vec::new();
        let mut agg = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
        let population = [1000.0, 250.0, 40.0];
        agg.push_polygons(
            &tracts(),
            GeometryValues {
                values: Some(&population),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!((agg.geometries(), agg.skipped()), (3, 0));
        let out = agg.finish(None).unwrap();
        let res = u64s(&out, "resolution");
        let sums = f64s(&out, "sum");
        let counts = f64s(&out, "count");
        for r in [6, 8] {
            let total: f64 = (0..out.num_rows)
                .filter(|&i| res[i] == r)
                .map(|i| sums[i])
                .sum();
            assert!((total - 1290.0).abs() < 1e-9, "res {r}: {total}");
            let polygons: f64 = (0..out.num_rows)
                .filter(|&i| res[i] == r)
                .map(|i| counts[i])
                .sum();
            assert!((polygons - 3.0).abs() < 1e-12, "res {r}: {polygons}");
        }
    }

    #[test]
    fn windows_are_sized_by_shares_not_polygons() {
        // Before any polygon is indexed, one a thread.
        assert_eq!(window_geometries(1 << 20, None, 4), 4);
        // Small polygons fill a window up to the polygon cap.
        assert_eq!(window_geometries(1 << 20, Some(20.0), 4), WINDOW_GEOMETRIES);
        // 100,000-cell flood footprints: ten to a window of a million shares, not 1,024.
        assert_eq!(window_geometries(1 << 20, Some(100_000.0), 4), 10);
        // Never fewer than one a thread, and never none.
        assert_eq!(window_geometries(1 << 20, Some(1e9), 4), 4);
        assert_eq!(window_geometries(1024, Some(0.0), 0), 1024);
        assert_eq!(window_geometries(1, Some(1e9), 0), 1);
    }

    #[test]
    fn held_shares_are_bounded_however_polygon_sizes_vary() {
        // Small polygons size the windows large; then a run of footprints each holding a
        // fifth of the budget arrives (issue #417). Before the bound, the window sized by
        // the small polygons queued all of them at once.
        let budget = 10_000;
        let mut sizes = vec![2usize; 3000];
        sizes.extend(std::iter::repeat_n(budget / 5, 600));
        sizes.extend(std::iter::repeat_n(3, 500));
        let largest = budget / 5;
        for parallel in [false, true] {
            let threads = if parallel {
                rayon::current_num_threads()
            } else {
                1
            };
            let mut order = Vec::new();
            let peak = index_in_windows(
                sizes.len(),
                budget,
                parallel,
                |_: &mut (), i| Ok(vec![i; sizes[i]]),
                |chunks| {
                    order.extend(chunks.iter().flatten().copied());
                    Ok(())
                },
            )
            .unwrap();
            assert!(
                peak <= budget + threads * largest,
                "parallel {parallel}: held {peak} shares, bound {}",
                budget + threads * largest
            );
            // Every item's results, once each, in input order.
            let want: Vec<usize> = sizes
                .iter()
                .enumerate()
                .flat_map(|(i, &k)| std::iter::repeat_n(i, k))
                .collect();
            assert_eq!(order, want, "parallel {parallel}");
        }
    }

    #[test]
    fn an_item_larger_than_the_budget_still_progresses() {
        let sizes = [50usize, 5, 50, 50, 1];
        let mut applied = 0;
        index_in_windows(
            sizes.len(),
            10,
            false,
            |_: &mut (), i| Ok(vec![0u8; sizes[i]]),
            |chunks| {
                applied += chunks.len();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(applied, sizes.len());
    }

    #[test]
    fn results_do_not_depend_on_the_window_size() {
        let polygons: Vec<MultiPolygon<f64>> = (0..40)
            .map(|i| {
                let (w, s) = (
                    2.0 + f64::from(i % 7) * 0.07,
                    48.0 + f64::from(i % 5) * 0.06,
                );
                MultiPolygon(vec![rect(
                    w,
                    s,
                    w + 0.05 + f64::from(i % 3) * 0.04,
                    s + 0.08,
                )])
            })
            .collect();
        let values: Vec<f64> = (0..40).map(|i| f64::from(i) * 1.5 + 0.25).collect();
        let run = |window_shares: usize| {
            let config = PointsConfig::new(GridKind::H3, vec![7, 8]);
            let mut agg = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
            agg.inner.window_shares = window_shares;
            agg.push_polygons(
                &polygons,
                GeometryValues {
                    values: Some(&values),
                    ..Default::default()
                },
            )
            .unwrap();
            agg.finish(None).unwrap()
        };
        let all = run(super::super::WINDOW_SHARES);
        assert!(all.num_rows > 100);
        assert_eq!(all, run(100));
        assert_eq!(all, run(1));
    }

    #[test]
    fn area_weights_average_densities_over_covered_area() {
        // Two halves of one cell's neighbourhood with different densities: each cell's mean
        // is the area-weighted average of the densities over its covered part.
        let grid = GridKind::H3;
        let config = PointsConfig::new(grid, vec![5]);
        let mut agg = GeometryAggregator::new(config, GeometryWeight::Area).unwrap();
        let halves = vec![
            MultiPolygon(vec![rect(10.0, 50.0, 10.5, 50.5)]),
            MultiPolygon(vec![rect(10.5, 50.0, 11.0, 50.5)]),
        ];
        let density = [10.0, 30.0];
        agg.push_polygons(
            &halves,
            GeometryValues {
                values: Some(&density),
                ..Default::default()
            },
        )
        .unwrap();
        let out = agg.finish(None).unwrap();
        let cells = u64s(&out, "h3_index");
        let (means, counts) = (f64s(&out, "mean"), f64s(&out, "count"));
        let left = crate::geometries::polygon_shares(grid, 5, &halves[0]).unwrap();
        let right = crate::geometries::polygon_shares(grid, 5, &halves[1]).unwrap();
        let area = |shares: &[CellShare], cell: u64| {
            shares
                .iter()
                .find(|s| s.cell == cell)
                .map_or(0.0, |s| s.area_m2)
        };
        let mut straddling = 0;
        for i in 0..out.num_rows {
            let (a, b) = (area(&left, cells[i]), area(&right, cells[i]));
            assert!((counts[i] - (a + b)).abs() <= 1e-6 * (a + b));
            let want = (10.0 * a + 30.0 * b) / (a + b);
            assert!(
                (means[i] - want).abs() < 1e-9,
                "{}: {} vs {want}",
                cells[i],
                means[i]
            );
            straddling += usize::from(a > 0.0 && b > 0.0);
        }
        assert!(straddling > 0);
    }

    #[test]
    fn categorical_area_is_class_coverage() {
        let config = PointsConfig {
            kind: PointKind::Categorical,
            ..PointsConfig::new(GridKind::S2, vec![10])
        };
        let mut agg = GeometryAggregator::new(config, GeometryWeight::Area).unwrap();
        let land_use = [41i64, 82];
        agg.push_polygons(
            &tracts()[..2],
            GeometryValues {
                classes: Some(&land_use),
                ..Default::default()
            },
        )
        .unwrap();
        let out = agg.finish(None).unwrap();
        assert!(out.num_rows > 0);
        assert!(out.schema.fields.iter().any(|f| f.name == "majority_class"));
    }

    fn geometry_batch(rows: &[Option<Vec<u8>>], values: &[Option<f64>]) -> RecordBatch {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new(GEOMETRY_COLUMN, ArrowDataType::Binary, true),
            ColumnField::new(super::super::VALUE_COLUMN, ArrowDataType::Float64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::Binary {
                    values: rows.iter().map(|r| r.clone().unwrap_or_default()).collect(),
                    validity: Some(rows.iter().map(Option::is_some).collect()),
                },
                ColumnArray::Float64 {
                    values: values.iter().map(|v| v.unwrap_or(f64::NAN)).collect(),
                    validity: Some(values.iter().map(Option::is_some).collect()),
                },
            ],
        )
        .unwrap()
    }

    fn cell_sums(batches: &[RecordBatch]) -> BTreeMap<(u64, u64), f64> {
        let mut out = BTreeMap::new();
        for b in batches {
            let (res, cells, sums) = (u64s(b, "resolution"), u64s(b, "h3_index"), f64s(b, "sum"));
            for i in 0..b.num_rows {
                assert!(out.insert((res[i], cells[i]), sums[i]).is_none());
            }
        }
        out
    }

    #[test]
    fn batches_skip_null_and_invalid_rows_and_match_direct_pushes() {
        let t = tracts();
        let rows = vec![
            Some(wkb(&t[0].0[0])),
            None,
            Some(b"junk".to_vec()),
            Some(wkb(&t[1].0[0])),
            Some(wkb(&t[2].0[0])),
        ];
        let values = [Some(1000.0), Some(5.0), Some(5.0), None, Some(40.0)];
        let config = PointsConfig::new(GridKind::H3, vec![7]);
        let mut agg = GeometryAggregator::new(config.clone(), GeometryWeight::Fraction).unwrap();
        let mut source = PointBatches::new(
            vec![Ok(geometry_batch(&rows, &values))].into_iter(),
            PointOrder::Unordered,
        );
        let mut batches = Vec::new();
        agg.run(&mut source, None, |b| {
            batches.push(b);
            Ok(())
        })
        .unwrap();
        // The null geometry, the junk WKB and the null value are skipped.
        assert_eq!((agg.geometries(), agg.skipped()), (2, 3));
        let mut direct = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
        direct
            .push_polygons(
                &[t[0].clone(), t[2].clone()],
                GeometryValues {
                    values: Some(&[1000.0, 40.0]),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            cell_sums(&batches),
            cell_sums(&[direct.finish(None).unwrap()])
        );
    }

    #[test]
    fn spilled_cells_merge_to_the_in_memory_result() {
        let polygons: Vec<MultiPolygon<f64>> = (0..40)
            .map(|k| {
                let x = -120.0 + f64::from(k) * 0.7;
                MultiPolygon(vec![rect(x, 35.0, x + 0.5, 35.4)])
            })
            .collect();
        let values: Vec<f64> = (0..40).map(|k| f64::from(k) + 1.0).collect();
        let run = |budget: usize| {
            let config = PointsConfig {
                aggregation_budget_bytes: budget,
                ..PointsConfig::new(GridKind::H3, vec![7])
            };
            let mut agg = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
            agg.push_polygons(
                &polygons,
                GeometryValues {
                    values: Some(&values),
                    ..Default::default()
                },
            )
            .unwrap();
            let spilled = agg.spill_run_count();
            let mut batches = Vec::new();
            let mut none = PointBatches::new(std::iter::empty(), PointOrder::Unordered);
            agg.run(&mut none, None, |b| {
                batches.push(b);
                Ok(())
            })
            .unwrap();
            (cell_sums(&batches), spilled)
        };
        let (memory, _) = run(64 * 1024 * 1024);
        let (spilled, runs) = run(64 * 1024);
        assert!(runs > 0);
        assert_eq!(memory.len(), spilled.len());
        for (key, a) in &memory {
            let b = spilled[key];
            assert!((a - b).abs() <= 1e-9 * a.abs(), "{key:?}: {a} vs {b}");
        }
    }

    #[test]
    fn ordered_and_event_time_sources_are_refused() {
        let config = PointsConfig::new(GridKind::H3, vec![7]);
        let mut agg = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
        let mut source = PointBatches::new(std::iter::empty(), PointOrder::NorthToSouth);
        assert!(agg.next_output(&mut source, None).is_err());
        assert!(GeometryWeight::parse("AREA") == Some(GeometryWeight::Area));
        assert!(GeometryWeight::parse("length").is_none());
    }

    #[test]
    fn too_many_cells_is_an_error_not_a_skip() {
        let config = PointsConfig::new(GridKind::H3, vec![15]);
        let mut agg = GeometryAggregator::new(config, GeometryWeight::Fraction).unwrap();
        let err = agg
            .push_polygons(
                &[MultiPolygon(vec![rect(0.0, 0.0, 10.0, 10.0)])],
                GeometryValues::default(),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("polygon 0 at resolution 15"),
            "{err}"
        );
    }
}
