//! Point aggregation per tumbling event-time window, for live feeds: the consumer of
//! [`EventTimeBatches`].
//!
//! Each open window has its own [`PointAggregator`]. After each batch the source's bound,
//! the negated watermark, passes the keys of the windows that have ended
//! ([`EventTimeWindows::key_of`]); those windows are finished and their cells emitted, with
//! `window_start` and `window_end` columns, so memory holds only the windows still open.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{PointAggregator, PointsConfig, WINDOW_COLUMN, WINDOW_END_COLUMN};
use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::source::{ChunkSource, EventTimeBatches, EventTimeWindows, EvictionKey};

/// A source that has ended: drains an aggregator fed through `push_batch`.
struct Ended;

impl ChunkSource for Ended {
    type Chunk = RecordBatch;

    fn eviction_key(&self) -> EvictionKey {
        EvictionKey::None
    }

    fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        Ok(None)
    }

    fn unread_bound(&self) -> f64 {
        f64::NEG_INFINITY
    }
}

/// Where each output column comes from.
#[derive(Debug, Clone, Copy)]
enum Pick {
    Start,
    End,
    /// The next column of the window's own output.
    Cells,
}

/// Points aggregated per tumbling event-time window (see the module docs).
pub struct WindowedPointAggregator {
    /// Each window's configuration: the scan's, with the budget shared by the windows
    /// that can be open at once.
    config: PointsConfig,
    windows: EventTimeWindows,
    open: BTreeMap<i64, PointAggregator>,
    /// Every window starting before this has been emitted.
    closed_before: i64,
    /// Counters of the windows already emitted.
    points: u64,
    skipped: u64,
    spill_runs: u64,
    spill_bytes: u64,
    windows_emitted: u64,
    /// Most cells open at once, across windows.
    peak_open: usize,
    input_ended: bool,
    emitted: bool,
    finished: bool,
}

impl WindowedPointAggregator {
    /// Aggregate per window of `windows`. `config.aggregation_budget_bytes` is shared by
    /// the windows that can be open at once ([`EventTimeWindows::max_open`]), each getting
    /// at least the 64 KiB per resolution a point scan needs.
    pub fn new(mut config: PointsConfig, windows: EventTimeWindows) -> Result<Self> {
        config.validate()?;
        let floor = config.resolutions.len() * 64 * 1024;
        config.aggregation_budget_bytes =
            (config.aggregation_budget_bytes / windows.max_open().max(1)).max(floor);
        Ok(Self {
            config,
            windows,
            open: BTreeMap::new(),
            closed_before: i64::MIN,
            points: 0,
            skipped: 0,
            spill_runs: 0,
            spill_bytes: 0,
            windows_emitted: 0,
            peak_open: 0,
            input_ended: false,
            emitted: false,
            finished: false,
        })
    }

    pub fn windows(&self) -> EventTimeWindows {
        self.windows
    }

    /// The output schema: `window_start`, `window_end` (Int64, in the time column's
    /// ticks), then [`PointAggregator::schema`].
    pub fn schema(&self) -> Result<ColumnSchema> {
        let cells = PointAggregator::new(self.config.clone())?.schema();
        let mut fields = window_fields();
        fields.extend(cells.fields);
        Ok(ColumnSchema::new(fields))
    }

    /// The schema of the batches emitted for `projection` (indices into [`Self::schema`]);
    /// with [`PointsConfig::partial`], `partial_state` is appended.
    pub fn output_schema(&self, projection: Option<&[usize]>) -> Result<ColumnSchema> {
        let (picks, inner) = self.split(projection)?;
        let cells = PointAggregator::new(self.config.clone())?.output_schema(inner.as_deref())?;
        let window = window_fields();
        let mut rest = cells.fields.into_iter();
        let mut fields: Vec<ColumnField> = picks
            .iter()
            .map(|pick| match pick {
                Pick::Start => window[0].clone(),
                Pick::End => window[1].clone(),
                Pick::Cells => rest.next().expect("one field per pick"),
            })
            .collect();
        fields.extend(rest);
        Ok(ColumnSchema::new(fields))
    }

    /// Split a projection of [`Self::schema`] into window columns and a projection of the
    /// windows' own output.
    fn split(&self, projection: Option<&[usize]>) -> Result<(Vec<Pick>, Option<Vec<usize>>)> {
        let Some(indices) = projection else {
            return Ok((vec![Pick::Start, Pick::End], None));
        };
        let width = 2 + PointAggregator::new(self.config.clone())?
            .schema()
            .fields
            .len();
        let mut picks = Vec::with_capacity(indices.len());
        let mut inner = Vec::new();
        for &i in indices {
            picks.push(match i {
                0 => Pick::Start,
                1 => Pick::End,
                i if i < width => {
                    inner.push(i - 2);
                    Pick::Cells
                }
                i => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "column index {i} is out of range for {width} columns"
                    )))
                }
            });
        }
        Ok((picks, Some(inner)))
    }

    /// Points aggregated so far.
    pub fn points(&self) -> u64 {
        self.points + self.open.values().map(PointAggregator::points).sum::<u64>()
    }

    /// Points skipped so far for an invalid coordinate, value or weight, or a radius above
    /// `max_accuracy` (late and untimed points are counted by the source).
    pub fn skipped(&self) -> u64 {
        self.skipped
            + self
                .open
                .values()
                .map(PointAggregator::skipped)
                .sum::<u64>()
    }

    /// The most cells open at once across windows.
    pub fn peak_cell_count(&self) -> usize {
        self.peak_open
    }

    /// Sorted runs written to disk so far.
    pub fn spill_run_count(&self) -> u64 {
        self.spill_runs
            + self
                .open
                .values()
                .map(PointAggregator::spill_run_count)
                .sum::<u64>()
    }

    /// Bytes written to spill runs so far.
    pub fn spill_bytes_written(&self) -> u64 {
        self.spill_bytes
            + self
                .open
                .values()
                .map(PointAggregator::spill_bytes_written)
                .sum::<u64>()
    }

    /// Windows emitted so far.
    pub fn windows_emitted(&self) -> u64 {
        self.windows_emitted
    }

    /// Windows open now.
    pub fn open_windows(&self) -> usize {
        self.open.range(self.closed_before..).count()
    }

    /// Aggregate every batch of `source`, passing each closed window's cells to `emit`:
    /// [`Self::next_output`] until it returns `None`.
    pub fn run<I: Iterator<Item = Result<RecordBatch>>>(
        &mut self,
        source: &mut EventTimeBatches<I>,
        projection: Option<&[usize]>,
        mut emit: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        while let Some(batch) = self.next_output(source, projection)? {
            emit(batch)?;
        }
        Ok(())
    }

    /// Read batches of `source` until a window closes, and return a batch of its cells
    /// (of [`Self::schema`], or its `projection`); `None` once the source has ended and
    /// every window has been emitted. Windows come out in time order, each window's cells
    /// sorted by resolution and cell id, in batches of about 8,192 cells. At least one
    /// batch is returned, empty if no window had a cell. Pass the same source, with the
    /// windows this aggregator was made with, and the same projection on every call. After
    /// an error, returns `None`.
    pub fn next_output<I: Iterator<Item = Result<RecordBatch>>>(
        &mut self,
        source: &mut EventTimeBatches<I>,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if self.finished {
            return Ok(None);
        }
        let result = self.step(source, projection);
        if result.is_err() {
            self.finished = true;
        }
        result
    }

    fn step<I: Iterator<Item = Result<RecordBatch>>>(
        &mut self,
        source: &mut EventTimeBatches<I>,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if source.windows() != self.windows {
            return Err(DggsStreamError::InvalidParameter(format!(
                "the source's windows {:?} differ from the aggregator's {:?}",
                source.windows(),
                self.windows
            )));
        }
        let (picks, inner) = self.split(projection)?;
        loop {
            if let Some(batch) =
                self.drain_closed(source.unread_bound(), &picks, inner.as_deref())?
            {
                self.emitted = true;
                return Ok(Some(batch));
            }
            if self.input_ended {
                self.finished = true;
                if !self.emitted {
                    let mut empty = PointAggregator::new(self.config.clone())?;
                    if let Some(cells) = empty.next_output(&mut Ended, inner.as_deref())? {
                        return Ok(Some(with_window(cells, &picks, 0, 0)?));
                    }
                }
                return Ok(None);
            }
            match source.next_chunk()? {
                Some(batch) => self.push(&batch)?,
                None => self.input_ended = true,
            }
        }
    }

    /// Add a batch of [`EventTimeBatches`]: each point goes to its window's aggregator.
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let Some(ColumnArray::Int64 { values: starts, .. }) = batch.column_by_name(WINDOW_COLUMN)
        else {
            return Err(DggsStreamError::InvalidParameter(format!(
                "windowed point batches need an Int64 '{WINDOW_COLUMN}' column"
            )));
        };
        let mut rows: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
        for (i, &start) in starts.iter().enumerate() {
            rows.entry(start).or_default().push(i);
        }
        for (start, rows) in rows {
            if start < self.closed_before && !self.open.contains_key(&start) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "a point of window {start} arrived after the window was emitted: the \
                     source broke its bound"
                )));
            }
            let aggregator = match self.open.entry(start) {
                std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(PointAggregator::new(self.config.clone())?)
                }
            };
            if rows.len() == batch.num_rows {
                aggregator.push_batch(batch)?;
            } else {
                let columns = batch.columns.iter().map(|c| c.take(&rows)).collect();
                aggregator
                    .push_batch(&RecordBatch::try_new(Arc::clone(&batch.schema), columns)?)?;
            }
        }
        let open: usize = self.open.values().map(PointAggregator::cell_count).sum();
        self.peak_open = self.peak_open.max(open);
        Ok(())
    }

    /// Emit the windows whose key is above `bound`, in time order.
    fn drain_closed(
        &mut self,
        bound: f64,
        picks: &[Pick],
        inner: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        while let Some(mut entry) = self.open.first_entry() {
            let start = *entry.key();
            if self.windows.key_of(start) <= bound {
                break;
            }
            let end = self.windows.end_of(start);
            self.closed_before = self.closed_before.max(end);
            while let Some(cells) = entry.get_mut().next_output(&mut Ended, inner)? {
                if cells.num_rows > 0 {
                    return Ok(Some(with_window(cells, picks, start, end)?));
                }
            }
            let aggregator = entry.remove();
            self.points += aggregator.points();
            self.skipped += aggregator.skipped();
            self.spill_runs += aggregator.spill_run_count();
            self.spill_bytes += aggregator.spill_bytes_written();
            self.windows_emitted += 1;
        }
        Ok(None)
    }
}

fn window_fields() -> Vec<ColumnField> {
    vec![
        ColumnField::new(WINDOW_COLUMN, ArrowDataType::Int64, false),
        ColumnField::new(WINDOW_END_COLUMN, ArrowDataType::Int64, false),
    ]
}

/// `cells` with the window's columns placed as `picks` says.
fn with_window(cells: RecordBatch, picks: &[Pick], start: i64, end: i64) -> Result<RecordBatch> {
    let rows = cells.num_rows;
    let window = window_fields();
    let mut fields_in = cells.schema.fields.iter().cloned();
    let mut columns_in = cells.columns.into_iter();
    let mut fields = Vec::with_capacity(picks.len() + 1);
    let mut columns = Vec::with_capacity(picks.len() + 1);
    for pick in picks {
        let (field, column) = match pick {
            Pick::Start => (window[0].clone(), constant(start, rows)),
            Pick::End => (window[1].clone(), constant(end, rows)),
            Pick::Cells => (
                fields_in.next().expect("one field per pick"),
                columns_in.next().expect("one column per pick"),
            ),
        };
        fields.push(field);
        columns.push(column);
    }
    fields.extend(fields_in);
    columns.extend(columns_in);
    RecordBatch::try_new(Arc::new(ColumnSchema::new(fields)), columns)
}

fn constant(value: i64, rows: usize) -> ColumnArray {
    ColumnArray::Int64 {
        values: vec![value; rows],
        validity: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::GridKind;
    use crate::points::{LAT_COLUMN, LON_COLUMN, TIME_COLUMN, VALUE_COLUMN};
    use crate::source::{PointBatches, PointOrder};
    use std::cell::Cell;
    use std::rc::Rc;

    /// `(lon, lat, time, value)` rows as a point batch; a `None` time is null.
    fn batch(rows: &[(f64, f64, Option<i64>, f64)]) -> Result<RecordBatch> {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new(LON_COLUMN, ArrowDataType::Float64, true),
            ColumnField::new(LAT_COLUMN, ArrowDataType::Float64, true),
            ColumnField::new(TIME_COLUMN, ArrowDataType::Int64, true),
            ColumnField::new(VALUE_COLUMN, ArrowDataType::Float64, true),
        ]));
        let nulls = rows.iter().any(|r| r.2.is_none());
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::Float64 {
                    values: rows.iter().map(|r| r.0).collect(),
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: rows.iter().map(|r| r.1).collect(),
                    validity: None,
                },
                ColumnArray::Int64 {
                    values: rows.iter().map(|r| r.2.unwrap_or(0)).collect(),
                    validity: nulls.then(|| rows.iter().map(|r| r.2.is_some()).collect()),
                },
                ColumnArray::Float64 {
                    values: rows.iter().map(|r| r.3).collect(),
                    validity: None,
                },
            ],
        )
    }

    /// Pings scattered over a few cells, out of order by up to `jitter` time units.
    fn pings(n: usize, jitter: i64) -> Vec<(f64, f64, Option<i64>, f64)> {
        (0..n)
            .map(|i| {
                let t = i as i64 * 3 - (i as i64 * 7919 % (jitter + 1));
                let lon = -122.4 + (i % 5) as f64 * 0.01;
                let lat = 37.7 + (i % 3) as f64 * 0.01;
                (lon, lat, Some(t), (i % 11) as f64)
            })
            .collect()
    }

    fn config() -> PointsConfig {
        let mut config = PointsConfig::new(GridKind::H3, vec![7, 9]);
        config.quantiles = Vec::new();
        config
    }

    type Cells = BTreeMap<(i64, i64, u8, u64), (f64, f64)>;

    /// `(window_start, window_end, resolution, cell) -> (count, sum)`.
    fn collect(batches: &[RecordBatch]) -> Cells {
        let mut cells = Cells::new();
        for b in batches {
            let int = |name: &str| match b.column_by_name(name) {
                Some(ColumnArray::Int64 { values, .. }) => values.clone(),
                other => panic!("{name}: {other:?}"),
            };
            let float = |name: &str| match b.column_by_name(name) {
                Some(ColumnArray::Float64 { values, .. }) => values.clone(),
                other => panic!("{name}: {other:?}"),
            };
            let (starts, ends) = (int(WINDOW_COLUMN), int(WINDOW_END_COLUMN));
            let (count, sum) = (float("count"), float("sum"));
            let Some(ColumnArray::UInt64 { values: ids, .. }) = b.column_by_name("h3_index") else {
                panic!("no h3_index");
            };
            let Some(ColumnArray::UInt8 { values: res, .. }) = b.column_by_name("resolution")
            else {
                panic!("no resolution");
            };
            for i in 0..b.num_rows {
                let key = (starts[i], ends[i], res[i], ids[i]);
                assert!(
                    cells.insert(key, (count[i], sum[i])).is_none(),
                    "{key:?} twice"
                );
            }
        }
        cells
    }

    fn run(
        rows: &[(f64, f64, Option<i64>, f64)],
        chunk: usize,
        windows: EventTimeWindows,
    ) -> (Cells, u64, u64) {
        let batches: Vec<_> = rows.chunks(chunk).map(batch).collect();
        let mut source = EventTimeBatches::new(batches.into_iter(), windows);
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        let mut out = Vec::new();
        aggregator
            .run(&mut source, None, |b| {
                out.push(b);
                Ok(())
            })
            .unwrap();
        (collect(&out), source.late(), source.untimed())
    }

    #[test]
    fn each_window_matches_a_scan_of_its_points() {
        let rows = pings(600, 40);
        let windows = EventTimeWindows::new(100, 10).unwrap();
        let (cells, late, _) = run(&rows, 64, windows);
        assert!(
            late > 0,
            "the jitter beyond the lateness makes some points late"
        );
        // The reference: the points not late, scanned window by window.
        let mut latest = i64::MIN;
        let mut by_window: BTreeMap<i64, Vec<_>> = BTreeMap::new();
        let mut dropped = 0;
        for &row in &rows {
            let t = row.2.unwrap();
            let start = windows.start_of(t);
            if latest != i64::MIN && windows.end_of(start) <= latest - 10 {
                dropped += 1;
                continue;
            }
            latest = latest.max(t);
            by_window.entry(start).or_default().push(row);
        }
        assert_eq!(dropped, late);
        let mut expected = Cells::new();
        for (start, rows) in by_window {
            let mut plain = PointAggregator::new(config()).unwrap();
            let mut source =
                PointBatches::new(vec![batch(&rows)].into_iter(), PointOrder::Unordered);
            let mut out = Vec::new();
            plain
                .run(&mut source, None, |b| {
                    out.push(b);
                    Ok(())
                })
                .unwrap();
            for b in &out {
                let n = b.num_rows;
                let windowed = with_window(
                    b.clone(),
                    &[Pick::Start, Pick::End],
                    start,
                    windows.end_of(start),
                )
                .unwrap();
                assert_eq!(windowed.num_rows, n);
                expected.extend(collect(&[windowed]));
            }
        }
        assert_eq!(cells.len(), expected.len());
        for (key, (count, sum)) in &expected {
            let (c, s) = cells[key];
            assert!(
                (c - count).abs() < 1e-9 && (s - sum).abs() < 1e-9,
                "{key:?}"
            );
        }
    }

    #[test]
    fn results_do_not_depend_on_batching() {
        let rows = pings(500, 60);
        let windows = EventTimeWindows::new(90, 20).unwrap();
        let reference = run(&rows, 500, windows);
        for chunk in [1, 7, 64] {
            assert_eq!(run(&rows, chunk, windows), reference, "batches of {chunk}");
        }
    }

    #[test]
    fn late_and_untimed_points_are_dropped_and_counted() {
        let at = |t: Option<i64>| (-122.4, 37.7, t, 1.0);
        // Windows of 10, no lateness: 12 closes [0, 10), so 3 is late; 25 closes [10, 20).
        let rows = [
            at(Some(0)),
            at(Some(5)),
            at(Some(12)),
            at(Some(3)),
            at(None),
            at(Some(25)),
        ];
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let (cells, late, untimed) = run(&rows, 2, windows);
        assert_eq!((late, untimed), (1, 1));
        let counts: Vec<_> = cells
            .iter()
            .filter(|(k, _)| k.2 == 7)
            .map(|(k, v)| (k.0, k.1, v.0))
            .collect();
        assert_eq!(counts, vec![(0, 10, 2.0), (10, 20, 1.0), (20, 30, 1.0)]);
        // Allowing 10 units of lateness keeps the point at 3.
        let (_, late, _) = run(&rows, 2, EventTimeWindows::new(10, 10).unwrap());
        assert_eq!(late, 0);
        // Negative times fall in windows that start below zero.
        let (cells, _, _) = run(&[at(Some(-1))], 1, windows);
        assert!(cells.keys().all(|k| (k.0, k.1) == (-10, 0)));
    }

    #[test]
    fn spilled_window_drains_one_batch_at_a_time() {
        let rows: Vec<_> = (0..20_000)
            .map(|i| (-120.0 + f64::from(i) * 0.001, 40.0, Some(0), 1.0))
            .collect();
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let mut source = EventTimeBatches::new(std::iter::once(batch(&rows)), windows);
        let mut cfg = PointsConfig::new(GridKind::H3, vec![14]);
        cfg.aggregation_budget_bytes = 64 * 1024;
        let mut agg = WindowedPointAggregator::new(cfg, windows).unwrap();
        let first = agg.next_output(&mut source, None).unwrap().unwrap();
        assert!(agg.spill_run_count() > 0);
        assert!(agg.open.contains_key(&0));
        assert!(first.num_rows < rows.len());
        let mut total = first.num_rows;
        while let Some(batch) = agg.next_output(&mut source, None).unwrap() {
            total += batch.num_rows;
        }
        assert_eq!(total, rows.len());
        assert_eq!(agg.windows_emitted(), 1);
    }

    #[test]
    fn windows_leave_once_the_watermark_passes_them() {
        let read = Rc::new(Cell::new(0usize));
        let counter = Rc::clone(&read);
        let batches = (0..10).map(move |k| {
            counter.set(counter.get() + 1);
            batch(&[(-122.4, 37.7, Some(k * 10), 1.0)])
        });
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let mut source = EventTimeBatches::new(batches, windows);
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        let first = aggregator.next_output(&mut source, None).unwrap().unwrap();
        // Window [0, 10) closes when time 10 is read, the second batch.
        assert_eq!(read.get(), 2);
        assert_eq!(collect(&[first]).keys().next().unwrap().0, 0);
        assert_eq!(aggregator.open_windows(), 1);
        assert_eq!(source.unread_bound(), -10.0);
        let mut windows_seen = 1;
        while let Some(b) = aggregator.next_output(&mut source, None).unwrap() {
            windows_seen += usize::from(b.num_rows > 0);
            assert!(aggregator.open_windows() <= 1);
        }
        assert_eq!(windows_seen, 10);
        assert_eq!(aggregator.windows_emitted(), 10);
        assert_eq!(aggregator.points(), 10);
        assert_eq!(source.unread_bound(), f64::NEG_INFINITY);
    }

    #[test]
    fn projections_place_window_columns_and_keep_partial_states() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let mut config = config();
        config.partial = true;
        let aggregator = WindowedPointAggregator::new(config.clone(), windows).unwrap();
        let full = aggregator.schema().unwrap();
        let pick = |names: &[&str]| -> Vec<usize> {
            names.iter().map(|n| full.index_of(n).unwrap()).collect()
        };
        let projection = pick(&["h3_index", "window_end", "resolution", "count"]);
        let schema = aggregator.output_schema(Some(&projection)).unwrap();
        let names: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "h3_index",
                "window_end",
                "resolution",
                "count",
                "partial_state"
            ]
        );
        let rows = [(-122.4, 37.7, Some(1), 2.0), (-122.4, 37.7, Some(15), 3.0)];
        let mut source = EventTimeBatches::new(vec![batch(&rows)].into_iter(), windows);
        let mut aggregator = WindowedPointAggregator::new(config, windows).unwrap();
        let mut out = Vec::new();
        aggregator
            .run(&mut source, Some(&projection), |b| {
                out.push(b);
                Ok(())
            })
            .unwrap();
        for b in &out {
            assert_eq!(b.schema.as_ref(), &schema);
        }
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 4);
    }

    #[test]
    fn empty_input_yields_one_empty_batch() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let mut source = EventTimeBatches::new(std::iter::empty(), windows);
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        let only = aggregator.next_output(&mut source, None).unwrap().unwrap();
        assert_eq!(only.num_rows, 0);
        assert_eq!(only.schema.as_ref(), &aggregator.schema().unwrap());
        assert!(aggregator.next_output(&mut source, None).unwrap().is_none());
    }

    #[test]
    fn mismatched_sources_and_consumers_fail() {
        let windows = EventTimeWindows::new(10, 0).unwrap();
        let rows = [(-122.4, 37.7, Some(1), 2.0)];
        // A plain aggregator cannot key cells by window.
        let mut plain = PointAggregator::new(config()).unwrap();
        let mut source = EventTimeBatches::new(vec![batch(&rows)].into_iter(), windows);
        let err = plain
            .next_output(&mut source, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("WindowedPointAggregator"), "{err}");
        // A source with other windows.
        let mut source = EventTimeBatches::new(
            vec![batch(&rows)].into_iter(),
            EventTimeWindows::new(20, 0).unwrap(),
        );
        let mut windowed = WindowedPointAggregator::new(config(), windows).unwrap();
        assert!(windowed.next_output(&mut source, None).is_err());
        // Batches without a time column.
        let mut source = EventTimeBatches::new(
            vec![RecordBatch::try_new(
                crate::points::input_schema(false, false, false),
                vec![
                    ColumnArray::Float64 {
                        values: vec![0.0],
                        validity: None,
                    },
                    ColumnArray::Float64 {
                        values: vec![0.0],
                        validity: None,
                    },
                ],
            )]
            .into_iter(),
            windows,
        );
        let err = source.next_chunk().unwrap_err().to_string();
        assert!(err.contains("'time'"), "{err}");
        assert!(EventTimeWindows::new(0, 0).is_err());
        assert!(EventTimeWindows::new(10, -1).is_err());
    }
}
