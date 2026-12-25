//! Point aggregation per event-time window, for live feeds: the consumer of
//! [`EventTimeBatches`].
//!
//! With tumbling or sliding windows, one [`PointAggregator`] holds every open window: its
//! cell store keys cells by (window start, resolution), so all windows share one memory
//! budget and the largest window's cells spill first. After each batch the source's bound,
//! the negated watermark, passes the keys of the windows that have ended
//! ([`EventTimeWindows::key_of`]); those windows are read out of the store and their cells
//! emitted, with `window_start` and `window_end` columns, so memory holds only the windows
//! still open. With session windows each cell keeps its own open sessions
//! (see the `session` module), which close and are emitted the same way.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use super::session::{new_store, SessionStore};
use super::{
    placed_points, read_batch, AccuracyModel, Indexer, PointAggregator, Points, PointsConfig,
    Share, EMIT_ROWS, TIME_COLUMN, WINDOW_COLUMN, WINDOW_END_COLUMN, WINDOW_SHARES,
};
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

/// Points aggregated per event-time window: tumbling, sliding, or sessions per cell (see
/// the module docs).
pub struct WindowedPointAggregator {
    /// The scan's configuration.
    config: PointsConfig,
    /// The configuration's resolutions sorted and deduplicated, and its spread pattern, as
    /// [`PointAggregator`] indexes them: shares are indexed here once for all windows.
    resolutions: Vec<u8>,
    pattern: Vec<(f64, f64)>,
    windows: EventTimeWindows,
    /// The cells of every open window, binned by window start.
    cells: Box<PointAggregator>,
    /// Every window starting before this has been emitted (or is being emitted).
    closed_before: i64,
    /// With session windows, every cell's sessions; `cells` is then unused.
    sessions: Option<Box<dyn SessionStore>>,
    /// Batches of closed windows or sessions not yet returned.
    queued: VecDeque<RecordBatch>,
    points: u64,
    skipped: u64,
    windows_emitted: u64,
    /// Most cells open at once, across windows.
    peak_open: usize,
    input_ended: bool,
    emitted: bool,
    finished: bool,
}

impl WindowedPointAggregator {
    /// Aggregate per window of `windows`. `config.aggregation_budget_bytes` is shared by
    /// the open windows: past it, the largest window's cells of one resolution are
    /// spilled to disk and merged back when the window closes. A sliding window aggregates
    /// each point once per window holding it. Sessions are held in memory, without
    /// spilling: one accumulator per open session of each cell.
    pub fn new(config: PointsConfig, windows: EventTimeWindows) -> Result<Self> {
        config.validate()?;
        if config.compact.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "compact does not apply to event-time windows".into(),
            ));
        }
        let sessions = if windows.is_session() {
            Some(new_store(&config, windows)?)
        } else {
            None
        };
        let mut cells = Box::new(PointAggregator::new(config.clone())?);
        cells.enable_windows();
        let mut resolutions = config.resolutions.clone();
        resolutions.sort_unstable();
        resolutions.dedup();
        let pattern = config.accuracy.pattern();
        Ok(Self {
            resolutions,
            pattern,
            config,
            windows,
            cells,
            closed_before: i64::MIN,
            sessions,
            queued: VecDeque::new(),
            points: 0,
            skipped: 0,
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
        if let Some(sessions) = &self.sessions {
            return sessions.points();
        }
        self.points
    }

    /// Points skipped so far for an invalid coordinate, value or weight, or a radius above
    /// `max_accuracy` (late and untimed points are counted by the source).
    pub fn skipped(&self) -> u64 {
        if let Some(sessions) = &self.sessions {
            return sessions.skipped();
        }
        self.skipped
    }

    /// The most cells open at once across windows (with sessions, the most sessions).
    pub fn peak_cell_count(&self) -> usize {
        self.sessions
            .as_ref()
            .map_or(self.peak_open, |s| s.peak_open())
    }

    /// Sorted runs written to disk so far.
    pub fn spill_run_count(&self) -> u64 {
        self.cells.spill_run_count()
    }

    /// Bytes written to spill runs so far.
    pub fn spill_bytes_written(&self) -> u64 {
        self.cells.spill_bytes_written()
    }

    /// Windows emitted so far; with sessions, sessions closed (including those
    /// `min_count` then drops).
    pub fn windows_emitted(&self) -> u64 {
        self.sessions
            .as_ref()
            .map_or(self.windows_emitted, |s| s.closed())
    }

    /// Windows open now; with sessions, sessions open over all cells.
    pub fn open_windows(&self) -> usize {
        match &self.sessions {
            Some(sessions) => sessions.open(),
            None => self.cells.open_bins(),
        }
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
    /// sorted by resolution and cell id, in batches of about 8,192 cells. With sessions,
    /// each batch holds sessions closed by the same source batch, sorted by start,
    /// resolution and cell id; a session's `window_start` is its first point's time and
    /// its `window_end` its last point's time plus the gap. At least one batch is returned,
    /// empty if no window had a cell. Pass the same source, with the windows this
    /// aggregator was made with, and the same projection on every call. After an error,
    /// returns `None`.
    pub fn next_output<I: Iterator<Item = Result<RecordBatch>>>(
        &mut self,
        source: &mut EventTimeBatches<I>,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.queued.pop_front() {
            // Done once the input has ended and nothing is left: no batch queued and, for
            // tumbling or sliding windows, no window still in the store.
            self.finished =
                self.input_ended && self.queued.is_empty() && self.cells.open_bins() == 0;
            return Ok(Some(batch));
        }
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
        if self.sessions.is_some() {
            return self.step_sessions(source, &picks, inner.as_deref());
        }
        source.limit_window_chunks((self.config.aggregation_budget_bytes / 128).max(1024));
        loop {
            if let Some(batch) = self.drain_closed(close_limit(source), &picks, inner.as_deref())? {
                self.emitted = true;
                return Ok(Some(batch));
            }
            if self.input_ended {
                self.finished = true;
                if !self.emitted {
                    let mut empty = PointAggregator::new(self.config.clone())?;
                    if let Some(cells) = empty.next_output(&mut Ended, inner.as_deref())? {
                        return Ok(Some(with_window(cells, &picks, &[], &[])?));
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

    /// [`Self::step`] for session windows: read batches until sessions close.
    fn step_sessions<I: Iterator<Item = Result<RecordBatch>>>(
        &mut self,
        source: &mut EventTimeBatches<I>,
        picks: &[Pick],
        inner: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        let sessions = self.sessions.as_mut().expect("session windows");
        loop {
            match source.next_chunk()? {
                Some(batch) => sessions.push(&batch)?,
                None => self.input_ended = true,
            }
            sessions.close(close_limit(source));
            for (cells, starts, ends) in sessions.take_closed(inner)? {
                self.queued
                    .push_back(with_window(cells, picks, &starts, &ends)?);
            }
            if let Some(batch) = self.queued.pop_front() {
                self.emitted = true;
                if self.input_ended && self.queued.is_empty() {
                    self.finished = true;
                }
                return Ok(Some(batch));
            }
            if self.input_ended {
                self.finished = true;
                if !self.emitted {
                    self.emitted = true;
                    let mut empty = PointAggregator::new(self.config.clone())?;
                    if let Some(cells) = empty.next_output(&mut Ended, inner)? {
                        return Ok(Some(with_window(cells, picks, &[], &[])?));
                    }
                }
                return Ok(None);
            }
        }
    }

    /// Add a batch of [`EventTimeBatches`]: each point goes to its windows' cells.
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let int = |name: &str| match batch.column_by_name(name) {
            Some(ColumnArray::Int64 { values, .. }) => Ok(values.as_slice()),
            _ => Err(DggsStreamError::InvalidParameter(format!(
                "windowed point batches need an Int64 '{name}' column"
            ))),
        };
        let (firsts, times) = (int(WINDOW_COLUMN)?, int(TIME_COLUMN)?);
        let kind = self.config.kind;
        let ((), dropped) = read_batch(batch, kind, |points, rows| {
            self.add(points, rows, firsts, times)
        })?;
        self.skipped += dropped;
        self.peak_open = self.peak_open.max(self.cells.cell_count());
        Ok(())
    }

    /// Index `points` once and add each point's shares to every window it goes to: from
    /// its first open window (`firsts`) to the latest holding its time (`times`), indexed
    /// by its batch row (`rows`, when null rows were dropped).
    fn add(
        &mut self,
        points: Points<'_>,
        rows: Option<&[usize]>,
        firsts: &[i64],
        times: &[i64],
    ) -> Result<()> {
        let points = points.checked(self.config.kind)?;
        let max_accuracy = self.config.max_accuracy.unwrap_or(f64::INFINITY);
        let valid = |i: usize| points.is_valid(i, max_accuracy);
        let (size, slide) = self.windows.span();
        // Shares are held once per window they go to, so index fewer points at a time.
        let fan = usize::try_from((size - 1) / slide + 1).unwrap_or(usize::MAX);
        let parallel = rayon::current_thread_index().is_none();
        let n = points.lons.len();
        let mut start = 0;
        while start < n {
            let indexer = self.indexer();
            let budget = (WINDOW_SHARES / fan).max(1);
            let end = indexer.window_end(start, n, points.accuracy, budget, &valid);
            let chunks = indexer.shares_in(
                points.lons,
                points.lats,
                points.accuracy,
                start..end,
                &valid,
                parallel,
            )?;
            let placed = placed_points(&points, &chunks);
            self.points += placed;
            self.skipped += (end - start) as u64 - placed;
            // Each window's shares, in point order. Points close in time go to the same
            // windows, so the windows of the last point are reused while they last.
            let mut groups: Vec<(i64, Vec<&Share>)> = Vec::new();
            let mut group_of: HashMap<i64, usize> = HashMap::new();
            let mut span: Option<(i64, i64)> = None;
            let mut targets: Vec<usize> = Vec::new();
            for share in chunks.iter().flatten() {
                let row = rows.map_or(share.point, |r| r[share.point]);
                let windows = (firsts[row], self.windows.start_of(times[row]));
                if span != Some(windows) {
                    span = Some(windows);
                    targets.clear();
                    let mut window_start = windows.0;
                    while window_start <= windows.1 {
                        targets.push(*group_of.entry(window_start).or_insert_with(|| {
                            groups.push((window_start, Vec::new()));
                            groups.len() - 1
                        }));
                        // The latest window may start at the last tick, past which none can.
                        match window_start.checked_add(slide) {
                            Some(start) => window_start = start,
                            None => break,
                        }
                    }
                }
                for &k in &targets {
                    groups[k].1.push(share);
                }
            }
            for (window_start, shares) in groups {
                if window_start < self.closed_before {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "a point of window {window_start} arrived after the window was \
                         emitted: the source broke its bound"
                    )));
                }
                self.cells.apply_shares_in(window_start, &points, shares)?;
            }
            start = end;
        }
        Ok(())
    }

    fn indexer(&self) -> Indexer<'_> {
        Indexer {
            grid: self.config.grid,
            resolutions: &self.resolutions,
            pattern: &self.pattern,
            exact: self.config.accuracy.model == AccuracyModel::Exact,
        }
    }

    /// Emit the windows ending at or before `limit` ([`close_limit`]), in time order: a
    /// batch of their cells, queueing the rest, or `None` once every such window has been
    /// emitted.
    fn drain_closed(
        &mut self,
        limit: i128,
        picks: &[Pick],
        inner: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        let windows = self.windows;
        loop {
            if let Some(batch) = self.queued.pop_front() {
                return Ok(Some(batch));
            }
            let open = self.cells.open_bins();
            let (_, last) = self
                .cells
                .close_while(|start| windows.exclusive_end(start) <= limit, EMIT_ROWS)?;
            let Some(last) = last else { return Ok(None) };
            self.closed_before = self.closed_before.max(last.saturating_add(1));
            self.windows_emitted += (open - self.cells.open_bins()) as u64;
            for (start, batches) in self.cells.take_completed_bins(inner)? {
                let end = windows.end_of(start);
                for cells in batches {
                    let rows = cells.num_rows;
                    if rows > 0 {
                        let batch =
                            with_window(cells, picks, &vec![start; rows], &vec![end; rows])?;
                        self.queued.push_back(batch);
                    }
                }
            }
        }
    }
}

/// EOF also closes windows whose exclusive end lies beyond the last tick.
fn close_limit<I: Iterator<Item = Result<RecordBatch>>>(source: &EventTimeBatches<I>) -> i128 {
    if source.ended() {
        i128::MAX
    } else {
        i128::from(source.watermark().unwrap_or(i64::MIN))
    }
}

fn window_fields() -> Vec<ColumnField> {
    vec![
        ColumnField::new(WINDOW_COLUMN, ArrowDataType::Int64, false),
        ColumnField::new(WINDOW_END_COLUMN, ArrowDataType::Int64, false),
    ]
}

/// `cells` with each row's window `starts` and `ends` placed as `picks` says.
fn with_window(
    cells: RecordBatch,
    picks: &[Pick],
    starts: &[i64],
    ends: &[i64],
) -> Result<RecordBatch> {
    let window = window_fields();
    let mut fields_in = cells.schema.fields.iter().cloned();
    let mut columns_in = cells.columns.into_iter();
    let mut fields = Vec::with_capacity(picks.len() + 1);
    let mut columns = Vec::with_capacity(picks.len() + 1);
    for pick in picks {
        let (field, column) = match pick {
            Pick::Start => (window[0].clone(), int64(starts)),
            Pick::End => (window[1].clone(), int64(ends)),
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

fn int64(values: &[i64]) -> ColumnArray {
    ColumnArray::Int64 {
        values: values.to_vec(),
        validity: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::GridKind;
    use crate::points::{LAT_COLUMN, LON_COLUMN, TIME_COLUMN, VALUE_COLUMN};
    use crate::source::UNBOUNDED_LATENESS;
    use crate::source::{PointBatches, PointOrder};
    use std::cell::Cell;
    use std::collections::BTreeMap;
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
        // These compare the drops with a reference, so they accept any number of them.
        let mut source = EventTimeBatches::new(batches.into_iter(), windows)
            .with_max_late_fraction(1.0)
            .unwrap();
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

    /// The cells of `rows` per window, scanning each window's points with a plain
    /// aggregator: a point goes to each of its windows still open when it arrives.
    fn fixed_reference(
        rows: &[(f64, f64, Option<i64>, f64)],
        windows: EventTimeWindows,
    ) -> (Cells, u64) {
        let mut latest: Option<i64> = None;
        let mut by_window: BTreeMap<i64, Vec<_>> = BTreeMap::new();
        let mut dropped = 0;
        for &row in rows {
            let t = row.2.unwrap();
            let watermark = latest.map(|l| l.saturating_sub(windows.allowed_lateness));
            let open: Vec<i64> = windows
                .starts_of(t)
                .filter(|&s| watermark.is_none_or(|w| windows.end_of(s) > w))
                .collect();
            if open.is_empty() {
                dropped += 1;
                continue;
            }
            latest = Some(latest.map_or(t, |l| l.max(t)));
            for start in open {
                by_window.entry(start).or_default().push(row);
            }
        }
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
                    &vec![start; n],
                    &vec![windows.end_of(start); n],
                )
                .unwrap();
                assert_eq!(windowed.num_rows, n);
                expected.extend(collect(&[windowed]));
            }
        }
        (expected, dropped)
    }

    fn assert_close(cells: &Cells, expected: &Cells) {
        assert_eq!(
            cells.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (key, (count, sum)) in expected {
            let (c, s) = cells[key];
            assert!(
                (c - count).abs() < 1e-9 && (s - sum).abs() < 1e-9,
                "{key:?}: {c} {s} vs {count} {sum}"
            );
        }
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
        let (expected, dropped) = fixed_reference(&rows, windows);
        assert_eq!(dropped, late);
        assert_close(&cells, &expected);
    }

    #[test]
    fn sliding_windows_match_a_scan_of_each_window() {
        let rows = pings(600, 40);
        for (size, slide, lateness) in [(100, 25, 10), (90, 40, 0), (60, 7, 30)] {
            let windows = EventTimeWindows::sliding(size, slide, lateness).unwrap();
            let (cells, late, _) = run(&rows, 64, windows);
            let (expected, dropped) = fixed_reference(&rows, windows);
            assert_eq!(dropped, late, "{windows:?}");
            assert_close(&cells, &expected);
            // Every window is `size` long and starts on a multiple of `slide`.
            assert!(cells
                .keys()
                .all(|k| k.1 - k.0 == size && k.0.rem_euclid(slide) == 0));
        }
    }

    #[test]
    fn sliding_points_go_to_each_open_window() {
        let windows = EventTimeWindows::sliding(10, 5, 0).unwrap();
        assert_eq!(windows.starts_of(7).collect::<Vec<_>>(), [0, 5]);
        assert_eq!(windows.starts_of(-1).collect::<Vec<_>>(), [-10, -5]);
        assert_eq!(windows.starts_of(10).collect::<Vec<_>>(), [5, 10]);
        let uneven = EventTimeWindows::sliding(10, 4, 0).unwrap();
        assert_eq!(uneven.starts_of(9).collect::<Vec<_>>(), [0, 4, 8]);
        assert_eq!(uneven.starts_of(10).collect::<Vec<_>>(), [4, 8]);
        // After 12, window [0, 10) has closed: 8 goes to [5, 15) only, and 3, whose
        // windows [-5, 5) and [0, 10) have both closed, is late.
        let at = |t: i64| (-122.4, 37.7, Some(t), 1.0);
        let (cells, late, _) = run(&[at(12), at(8), at(3)], 1, windows);
        assert_eq!(late, 1);
        let counts: Vec<_> = cells
            .iter()
            .filter(|(k, _)| k.2 == 7)
            .map(|(k, v)| (k.0, v.0))
            .collect();
        assert_eq!(counts, vec![(5, 2.0), (10, 1.0)]);
        assert_eq!(windows.max_open(), 3);
    }

    /// Bursts of pings, 200 time units apart, out of order by up to `jitter`.
    fn bursts(n: usize, jitter: i64) -> Vec<(f64, f64, Option<i64>, f64)> {
        pings(n, jitter)
            .into_iter()
            .enumerate()
            .map(|(i, mut row)| {
                row.2 = row.2.map(|t| t + (i as i64 / 50) * 200);
                row
            })
            .collect()
    }

    /// The sessions of `rows` per cell, found by sorting each cell's points by time and
    /// splitting at gaps of `gap` or more: a point earlier than the watermark is late.
    fn session_reference(
        rows: &[(f64, f64, Option<i64>, f64)],
        gap: i64,
        lateness: i64,
    ) -> (Cells, u64) {
        let mut latest: Option<i64> = None;
        let mut late = 0;
        let mut per_cell: BTreeMap<(u8, u64), Vec<(i64, f64)>> = BTreeMap::new();
        for &(lon, lat, t, value) in rows {
            let t = t.unwrap();
            if latest.is_some_and(|l| t < l - lateness) {
                late += 1;
                continue;
            }
            latest = Some(latest.map_or(t, |l| l.max(t)));
            for res in [7, 9] {
                let cell = GridKind::H3.cell_at(lat, lon, res).unwrap();
                per_cell.entry((res, cell)).or_default().push((t, value));
            }
        }
        let mut cells = Cells::new();
        for ((res, cell), mut points) in per_cell {
            points.sort_by_key(|p| p.0);
            let mut first = 0;
            for i in 1..=points.len() {
                if i == points.len() || points[i].0 - points[i - 1].0 >= gap {
                    let session = &points[first..i];
                    let sum = session.iter().map(|p| p.1).sum();
                    let key = (session[0].0, points[i - 1].0 + gap, res, cell);
                    cells.insert(key, (session.len() as f64, sum));
                    first = i;
                }
            }
        }
        (cells, late)
    }

    #[test]
    fn sessions_match_a_split_of_each_cells_points() {
        let rows = bursts(600, 40);
        for (gap, lateness) in [(60, 40), (60, 0), (100, 20), (5, 10)] {
            let windows = EventTimeWindows::session(gap, lateness).unwrap();
            let (cells, late, _) = run(&rows, 64, windows);
            let (expected, dropped) = session_reference(&rows, gap, lateness);
            assert_eq!(dropped, late, "gap {gap}, lateness {lateness}");
            assert_close(&cells, &expected);
        }
    }

    #[test]
    fn a_late_point_between_two_sessions_joins_them() {
        let at = |t: i64| (-122.4, 37.7, Some(t), f64::from(t as i32));
        let windows = EventTimeWindows::session(15, 20).unwrap();
        // 0 and 20 are a gap apart, so two sessions, until 10 joins them.
        let (cells, late, _) = run(&[at(0), at(20), at(10), at(100)], 1, windows);
        assert_eq!(late, 0);
        let sessions: Vec<_> = cells
            .iter()
            .filter(|(k, _)| k.2 == 9)
            .map(|(k, v)| (k.0, k.1, v.0, v.1))
            .collect();
        assert_eq!(sessions, vec![(0, 35, 3.0, 30.0), (100, 115, 1.0, 100.0)]);
        // Without 10 they stay apart.
        let (cells, _, _) = run(&[at(0), at(20), at(100)], 1, windows);
        assert_eq!(cells.keys().filter(|k| k.2 == 9).count(), 3);
    }

    #[test]
    fn sessions_close_once_the_watermark_passes_their_gap() {
        let read = Rc::new(Cell::new(0usize));
        let counter = Rc::clone(&read);
        let times = [0, 5, 14, 30, 31, 60];
        let batches = times.into_iter().map(move |t| {
            counter.set(counter.get() + 1);
            batch(&[(-122.4, 37.7, Some(t), 1.0)])
        });
        let windows = EventTimeWindows::session(10, 0).unwrap();
        let mut source = EventTimeBatches::new(batches, windows);
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        let first = aggregator.next_output(&mut source, None).unwrap().unwrap();
        // The session 0..14 ends at 24, which time 30 passes: the fourth batch.
        assert_eq!(read.get(), 4);
        let cells = collect(&[first]);
        assert!(cells.iter().all(|(k, v)| (k.0, k.1, v.0) == (0, 24, 3.0)));
        assert_eq!(aggregator.open_windows(), 2, "one session per resolution");
        let rest: Vec<_> =
            std::iter::from_fn(|| aggregator.next_output(&mut source, None).unwrap()).collect();
        let spans: std::collections::BTreeSet<_> =
            collect(&rest).keys().map(|k| (k.0, k.1)).collect();
        assert_eq!(spans, [(30, 41), (60, 70)].into());
        assert_eq!(aggregator.windows_emitted(), 6);
        assert_eq!(aggregator.points(), 6);
        // A new session opens before the old one closes: two per resolution.
        assert_eq!(aggregator.peak_cell_count(), 4);
        // With no lateness, a point before the latest is late.
        let at = |t: i64| (-122.4, 37.7, Some(t), 1.0);
        let (_, late, _) = run(&[at(0), at(30), at(29), at(30)], 1, windows);
        assert_eq!(late, 1);
    }

    #[test]
    fn sessions_keep_categories_partials_and_projections() {
        let windows = EventTimeWindows::session(10, 0).unwrap();
        let mut config = config();
        config.kind = crate::points::PointKind::Categorical;
        config.partial = true;
        let aggregator = WindowedPointAggregator::new(config.clone(), windows).unwrap();
        let full = aggregator.schema().unwrap();
        let projection: Vec<usize> = ["window_end", "h3_index", "resolution", "total_count"]
            .iter()
            .map(|n| full.index_of(n).unwrap())
            .collect();
        let schema = aggregator.output_schema(Some(&projection)).unwrap();
        let rows = [
            (-122.4, 37.7, Some(0), 2.0),
            (-122.4, 37.7, Some(3), 2.0),
            (-122.4, 37.7, Some(50), 3.0),
        ];
        let mut source = EventTimeBatches::new(vec![batch(&rows)].into_iter(), windows);
        let mut aggregator = WindowedPointAggregator::new(config, windows).unwrap();
        let mut out = Vec::new();
        aggregator
            .run(&mut source, Some(&projection), |b| {
                out.push(b);
                Ok(())
            })
            .unwrap();
        let mut totals = Vec::new();
        for b in &out {
            assert_eq!(b.schema.as_ref(), &schema);
            let Some(ColumnArray::Int64 { values: ends, .. }) = b.column_by_name("window_end")
            else {
                panic!("no window_end");
            };
            let Some(ColumnArray::Float64 { values: counts, .. }) = b.column_by_name("total_count")
            else {
                panic!("no total_count");
            };
            totals.extend(ends.iter().copied().zip(counts.iter().copied()));
        }
        totals.sort_by_key(|t| t.0);
        assert_eq!(totals, [(13, 2.0), (13, 2.0), (60, 1.0), (60, 1.0)]);
    }

    #[test]
    fn wide_sliding_fan_out_is_returned_in_bounded_chunks() {
        // 600 points in 3 bursts far apart, each point in 10 windows, in one batch: one row
        // each, in chunks of at most 50 window memberships, so 5 points.
        let rows: Vec<_> = (0..600)
            .map(|i| {
                (
                    -122.4 + f64::from(i % 7) * 0.01,
                    37.7,
                    Some(i64::from(i / 200) * 1_000_000 + i64::from(i % 200)),
                    1.0,
                )
            })
            .collect();
        let windows = EventTimeWindows::sliding(10, 1, 0).unwrap();
        let mut source = EventTimeBatches::new(std::iter::once(batch(&rows)), windows);
        source.set_chunk_rows(50);
        let mut total = 0;
        let mut chunks = 0;
        while let Some(chunk) = source.next_chunk().unwrap() {
            assert_eq!(chunk.num_rows, 5);
            total += chunk.num_rows;
            chunks += 1;
        }
        assert_eq!((total, chunks), (600, 120));
        // A point in more windows than the cap is a chunk of its own.
        let wide = EventTimeWindows::sliding(512, 1, 0).unwrap();
        let mut source = EventTimeBatches::new(std::iter::once(batch(&rows[..20])), wide);
        source.set_chunk_rows(50);
        let mut sizes = Vec::new();
        while let Some(chunk) = source.next_chunk().unwrap() {
            sizes.push(chunk.num_rows);
        }
        assert_eq!(sizes, vec![1; 20]);
        // The cells match an uncapped run.
        let run_capped = |cap: usize| {
            let mut source = EventTimeBatches::new(std::iter::once(batch(&rows)), windows);
            source.set_chunk_rows(cap);
            let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
            let mut out = Vec::new();
            aggregator
                .run(&mut source, None, |b| {
                    out.push(b);
                    Ok(())
                })
                .unwrap();
            collect(&out)
        };
        assert_eq!(run_capped(50), run_capped(usize::MAX));
    }

    #[test]
    fn a_point_at_the_last_tick_is_aggregated() {
        for windows in [
            EventTimeWindows::new(1, 0).unwrap(),
            EventTimeWindows::sliding(4, 2, 0).unwrap(),
        ] {
            let mut source = EventTimeBatches::new(
                std::iter::once(batch(&[(-122.4, 37.7, Some(i64::MAX), 1.0)])),
                windows,
            );
            let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
            let mut rows = 0;
            aggregator
                .run(&mut source, None, |b| {
                    rows += b.num_rows;
                    Ok(())
                })
                .unwrap();
            assert!(rows >= 1);
            assert_eq!(aggregator.points(), 1);
        }
    }

    #[test]
    fn nanosecond_boundaries_close_windows_and_sessions_exactly() {
        // 2026-12-12 08:00 UTC in nanoseconds: its previous tick is the same f64.
        let b: i64 = 1_797_062_400_000_000_000;
        assert_eq!((b - 1) as f64, b as f64);
        let at = |t: i64| batch(&[(-122.4, 37.7, Some(t), 1.0)]);
        for windows in [
            EventTimeWindows::sliding(60_000_000_000, 30_000_000_000, 0).unwrap(),
            EventTimeWindows::session(10, 0).unwrap(),
        ] {
            // A live feed: two pings, then nothing (reading further would block).
            let feed = [at(b - 10), at(b)]
                .into_iter()
                .chain(std::iter::from_fn(|| panic!("read past the pings")));
            let mut source = EventTimeBatches::new(feed, windows);
            let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
            let first = aggregator.next_output(&mut source, None).unwrap().unwrap();
            let ends: std::collections::BTreeSet<_> =
                collect(&[first]).keys().map(|k| k.1).collect();
            assert_eq!(ends, [b].into(), "{windows:?}");
        }
    }

    #[test]
    fn window_shapes_are_checked() {
        assert_eq!(
            EventTimeWindows::sliding(10, 10, 0).unwrap(),
            EventTimeWindows::new(10, 0).unwrap()
        );
        assert!(EventTimeWindows::sliding(10, 20, 0).is_err());
        assert!(EventTimeWindows::sliding(10, 0, 0).is_err());
        assert!(EventTimeWindows::sliding(0, 0, 0).is_err());
        assert!(EventTimeWindows::sliding(1025, 1, 0).is_err());
        assert!(EventTimeWindows::sliding(1024, 1, 0).is_ok());
        assert!(EventTimeWindows::session(0, 0).is_err());
        assert!(EventTimeWindows::session(10, -1).is_err());
        let session = EventTimeWindows::session(10, 5).unwrap();
        assert!(session.is_session());
        assert_eq!(session.starts_of(7).collect::<Vec<_>>(), [7]);
        assert_eq!((session.end_of(7), session.max_open()), (17, 1));
    }

    #[test]
    fn results_do_not_depend_on_batching() {
        let rows = pings(500, 60);
        for windows in [
            EventTimeWindows::new(90, 20).unwrap(),
            EventTimeWindows::sliding(90, 30, 20).unwrap(),
            EventTimeWindows::session(20, 20).unwrap(),
        ] {
            let reference = run(&rows, 500, windows);
            for chunk in [1, 7, 64] {
                assert_eq!(
                    run(&rows, chunk, windows),
                    reference,
                    "{windows:?}, batches of {chunk}"
                );
            }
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
        assert_eq!(agg.open_windows(), 1);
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

    #[test]
    fn mostly_late_input_fails_at_its_end() {
        // Shuffled times: with no lateness, most points arrive after their window closed.
        let mut rows = pings(400, 0);
        rows.reverse();
        let windows = EventTimeWindows::new(60, 0).unwrap();
        let batches: Vec<_> = rows.chunks(32).map(batch).collect();
        let mut source = EventTimeBatches::new(batches.into_iter(), windows);
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        let err = aggregator.run(&mut source, None, |_| Ok(())).unwrap_err();
        let message = err.to_string();
        assert!(source.late() * 2 > 400, "{} late", source.late());
        assert!(message.contains("max_late_fraction"), "{message}");
        assert!(message.contains("unbounded"), "{message}");

        // Accepting the drops, the same run ends normally.
        let batches: Vec<_> = rows.chunks(32).map(batch).collect();
        let mut source = EventTimeBatches::new(batches.into_iter(), windows)
            .with_max_late_fraction(1.0)
            .unwrap();
        let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
        aggregator.run(&mut source, None, |_| Ok(())).unwrap();
    }

    #[test]
    fn late_points_up_to_the_fraction_are_accepted() {
        let at = |t: i64| (-122.4, 37.7, Some(t), 1.0);
        let windows = EventTimeWindows::new(10, 0).unwrap();
        // 100 closes window 0, so the two points at 5 after it are late: 2 of 4.
        let rows = [at(1), at(100), at(5), at(5)];
        let run_with = |fraction: f64| {
            let batches: Vec<_> = rows.chunks(1).map(batch).collect();
            let mut source = EventTimeBatches::new(batches.into_iter(), windows)
                .with_max_late_fraction(fraction)
                .unwrap();
            let mut aggregator = WindowedPointAggregator::new(config(), windows).unwrap();
            let result = aggregator.run(&mut source, None, |_| Ok(()));
            (result.is_ok(), source.late())
        };
        assert_eq!(run_with(0.5), (true, 2), "exactly half is allowed");
        assert_eq!(run_with(0.4), (false, 2));
        assert_eq!(run_with(0.0), (false, 2));
        assert!(EventTimeBatches::new(std::iter::empty(), windows)
            .with_max_late_fraction(1.5)
            .is_err());
        assert!(EventTimeBatches::new(std::iter::empty(), windows)
            .with_max_late_fraction(f64::NAN)
            .is_err());
    }

    #[test]
    fn unbounded_lateness_keeps_every_window_open_until_the_end() {
        let rows = pings(400, 0);
        let mut shuffled = rows.clone();
        shuffled.reverse();
        shuffled.rotate_left(137);
        for windows in [
            EventTimeWindows::new(60, UNBOUNDED_LATENESS).unwrap(),
            EventTimeWindows::sliding(60, 20, UNBOUNDED_LATENESS).unwrap(),
            EventTimeWindows::session(15, UNBOUNDED_LATENESS).unwrap(),
        ] {
            let (in_order, late, _) = run(&rows, 32, windows);
            let (out_of_order, late_shuffled, _) = run(&shuffled, 32, windows);
            assert_eq!((late, late_shuffled), (0, 0), "{windows:?}");
            assert_close(&out_of_order, &in_order);
            assert!(!in_order.is_empty());
        }
    }

    #[test]
    fn open_windows_share_one_budget_and_spill_the_largest() {
        // 200 windows, all open to the end: under a small budget they spill, and match a
        // run whose budget holds them all.
        let rows: Vec<_> = (0..20_000)
            .map(|i| {
                let t = i64::from(i % 200) * 60 + i64::from(i / 200 % 60);
                (
                    -120.0 + f64::from(i) * 0.0005,
                    40.0,
                    Some(t),
                    f64::from(i % 7),
                )
            })
            .collect();
        let windows = EventTimeWindows::new(60, UNBOUNDED_LATENESS).unwrap();
        let scan = |budget: usize| {
            let mut source = EventTimeBatches::new(rows.chunks(1000).map(batch), windows);
            let mut cfg = config();
            cfg.aggregation_budget_bytes = budget;
            let mut agg = WindowedPointAggregator::new(cfg, windows).unwrap();
            let mut out = Vec::new();
            agg.run(&mut source, None, |b| {
                out.push(b);
                Ok(())
            })
            .unwrap();
            assert_eq!(agg.windows_emitted(), 200);
            assert_eq!(agg.open_windows(), 0);
            (collect(&out), agg.spill_run_count())
        };
        let (small, spilled) = scan(256 * 1024);
        let (large, none) = scan(1 << 30);
        assert!(spilled > 0);
        assert_eq!(none, 0);
        assert_close(&small, &large);
        assert_eq!(
            small
                .keys()
                .map(|k| k.0)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            200
        );
    }

    #[test]
    fn spilled_sliding_windows_preserve_order_across_output_batches() {
        let windows = EventTimeWindows::sliding(60, 30, UNBOUNDED_LATENESS).unwrap();
        let rows: Vec<_> = (0..10_000)
            .map(|i| (-120.0 + f64::from(i) * 0.005, 40.0, Some(35), 1.0))
            .collect();
        let scan = |budget| {
            let mut source = EventTimeBatches::new(rows.chunks(1000).map(batch), windows);
            let mut cfg = config();
            cfg.aggregation_budget_bytes = budget;
            let mut agg = WindowedPointAggregator::new(cfg, windows).unwrap();
            let mut keys = Vec::new();
            agg.run(&mut source, None, |b| {
                let Some(ColumnArray::Int64 { values: starts, .. }) =
                    b.column_by_name(WINDOW_COLUMN)
                else {
                    panic!()
                };
                let Some(ColumnArray::UInt8 {
                    values: resolutions,
                    ..
                }) = b.column_by_name("resolution")
                else {
                    panic!()
                };
                let Some(ColumnArray::UInt64 { values: cells, .. }) = b.column_by_name("h3_index")
                else {
                    panic!()
                };
                for i in 0..b.num_rows {
                    keys.push((starts[i], resolutions[i], cells[i]));
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(agg.windows_emitted(), 2);
            assert_eq!(agg.open_windows(), 0);
            assert!(keys.len() > 2 * EMIT_ROWS);
            assert!(keys.windows(2).all(|w| w[0] < w[1]));
            (keys, agg.spill_run_count())
        };
        let (small, spilled) = scan(256 * 1024);
        let (large, none) = scan(1 << 30);
        assert!(spilled > 0);
        assert_eq!(none, 0);
        assert_eq!(small, large);
    }

    #[test]
    fn unbounded_lateness_keeps_windows_open_across_any_span_of_time() {
        // Nanosecond times more than i64::MAX apart: 2026, then 1700, then 2026 again.
        // `latest - i64::MAX` would close 1700's window before its point arrived.
        const DAY: i64 = 86_400 * 1_000_000_000;
        let (y2026, y1700) = (
            1_767_225_600 * 1_000_000_000,
            -8_520_336_000 * 1_000_000_000,
        );
        let rows = [
            (2.35, 48.85, Some(y2026), 1.0),
            (2.35, 48.85, Some(y1700), 2.0),
            (2.35, 48.85, Some(y2026 + 1), 3.0),
        ];
        let windows = EventTimeWindows::new(DAY, UNBOUNDED_LATENESS).unwrap();
        let (cells, late, _) = run(&rows, 1, windows);
        assert_eq!(late, 0);
        let starts: std::collections::BTreeSet<i64> = cells.keys().map(|k| k.0).collect();
        assert_eq!(starts.into_iter().collect::<Vec<_>>(), vec![y1700, y2026]);
    }

    #[test]
    fn unbounded_lateness_does_not_cut_a_chunk_per_window() {
        // One point per window, in time order: a finite lateness ends a chunk at each new
        // window so closed windows drain; an unbounded one has nothing to drain.
        let rows: Vec<_> = (0..200).map(|k| (2.35, 48.85, Some(k * 10), 1.0)).collect();
        let chunks = |lateness| {
            let windows = EventTimeWindows::new(10, lateness).unwrap();
            let mut source = EventTimeBatches::new(std::iter::once(batch(&rows)), windows);
            source.limit_window_chunks(1024);
            let mut chunks = 0;
            while source.next_chunk().unwrap().is_some() {
                chunks += 1;
            }
            chunks
        };
        assert_eq!(chunks(0), 200);
        assert_eq!(chunks(UNBOUNDED_LATENESS), 1);
    }

    /// Spilled windows, all open until the input ends, hold no file open each.
    #[cfg(target_os = "linux")]
    #[test]
    fn spilled_windows_do_not_each_hold_a_file_open() {
        let open_files = || std::fs::read_dir("/proc/self/fd").unwrap().count();
        // 300 one-tick windows of 400 distinct resolution-14 cells: each window's cells
        // outgrow its share of a small budget and spill.
        let rows: Vec<_> = (0..120_000)
            .map(|i| {
                let (window, k) = (i64::from(i) / 400, f64::from(i % 400));
                (
                    2.0 + k * 0.001,
                    48.0 + window as f64 * 0.001,
                    Some(window),
                    1.0,
                )
            })
            .collect();
        let windows = EventTimeWindows::new(1, UNBOUNDED_LATENESS).unwrap();
        let mut source = EventTimeBatches::new(rows.chunks(4000).map(batch), windows);
        let mut cfg = PointsConfig::new(GridKind::H3, vec![14]);
        cfg.aggregation_budget_bytes = 64 * 1024;
        let before = open_files();
        let mut agg = WindowedPointAggregator::new(cfg, windows).unwrap();
        // The first batch comes once the whole input has been read.
        let mut total = agg
            .next_output(&mut source, None)
            .unwrap()
            .unwrap()
            .num_rows;
        assert!(agg.spill_run_count() >= 300, "{}", agg.spill_run_count());
        let during = open_files();
        assert!(
            during < before + 100,
            "{before} files open before, {during} during"
        );
        while let Some(b) = agg.next_output(&mut source, None).unwrap() {
            total += b.num_rows;
        }
        assert_eq!(total, rows.len());
        assert_eq!(agg.windows_emitted(), 300);
    }

    #[test]
    fn a_large_categorical_state_can_spill_under_a_shared_budget() {
        // Three windows of 500 classes at one place, at eight resolutions: together they
        // pass a 1 MiB budget, and the spilled states (about 30 KiB each) must fit in a
        // spill run.
        let rows: Vec<_> = (0..3)
            .flat_map(|w| (0..500).map(move |k| (2.35, 48.85, Some(w * 10), f64::from(k))))
            .collect();
        let windows = EventTimeWindows::new(10, UNBOUNDED_LATENESS).unwrap();
        let mut source = EventTimeBatches::new(rows.chunks(100).map(batch), windows);
        let mut cfg = PointsConfig::new(GridKind::H3, (3..11).collect());
        cfg.kind = super::super::PointKind::Categorical;
        cfg.quantiles = Vec::new();
        cfg.aggregation_budget_bytes = 1 << 20;
        let mut agg = WindowedPointAggregator::new(cfg, windows).unwrap();
        let mut out = Vec::new();
        agg.run(&mut source, None, |b| {
            out.push(b);
            Ok(())
        })
        .unwrap();
        assert!(agg.spill_run_count() > 0);
        let totals: Vec<f64> = out
            .iter()
            .flat_map(|b| match b.column_by_name("total_count") {
                Some(ColumnArray::Float64 { values, .. }) => values.clone(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(totals, vec![500.0; 24]);
    }
}
