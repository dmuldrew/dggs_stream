//! Session windows per cell, for [`WindowedPointAggregator`](super::WindowedPointAggregator)
//! with [`WindowKind::Session`](crate::source::WindowKind::Session).
//!
//! Each cell keeps its open sessions, sorted by time and at least `gap` apart. A point's
//! share of a cell joins the session it falls within `gap` of, extending it, and merges
//! the next session into it when the two come within `gap`; otherwise it opens a session.
//! A session closes once the watermark reaches its end, its last point plus the gap (the
//! integer form of the source's bound passing its key, [`EventTimeWindows::key_of`] of its
//! last point): every point still to come is at or after the watermark, so none can reach
//! it.

use std::collections::{BTreeSet, HashMap, VecDeque};

use super::{
    cell_batches, read_batch, AccuracyModel, CategoricalAccumulator, ContinuousAccumulator,
    Indexer, PointAcc, PointKind, Points, PointsConfig, EMIT_ROWS, PARTIAL_BATCH_BYTES,
    TIME_COLUMN, WINDOW_SHARES,
};
use crate::columnar::{ColumnArray, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::source::EventTimeWindows;

/// Closed sessions as batches of cells, with each row's session start and end.
pub(super) type SessionBatch = (RecordBatch, Vec<i64>, Vec<i64>);

/// The session store, whichever accumulator it holds.
pub(super) trait SessionStore: Send {
    /// Add a batch of [`EventTimeBatches`](crate::source::EventTimeBatches) in session
    /// mode: points with their `time`.
    fn push(&mut self, batch: &RecordBatch) -> Result<()>;
    /// Close the sessions ending (last point plus the gap) at or before `limit`.
    fn close(&mut self, limit: i128);
    /// Take the closed sessions passing `min_count`, sorted by start, resolution and cell,
    /// as batches of about [`EMIT_ROWS`] cells (`projection` of the cell columns).
    fn take_closed(&mut self, projection: Option<&[usize]>) -> Result<VecDeque<SessionBatch>>;
    fn points(&self) -> u64;
    fn skipped(&self) -> u64;
    /// Sessions open now.
    fn open(&self) -> usize;
    /// The most sessions open at once.
    fn peak_open(&self) -> usize;
    /// Sessions closed so far, before the `min_count` filter.
    fn closed(&self) -> u64;
}

/// A new session store for `config` and session `windows`.
pub(super) fn new_store(
    config: &PointsConfig,
    windows: EventTimeWindows,
) -> Result<Box<dyn SessionStore>> {
    config.validate()?;
    Ok(match config.kind {
        PointKind::Continuous => Box::new(Sessions::<ContinuousAccumulator>::new(config, windows)),
        PointKind::Categorical => {
            Box::new(Sessions::<CategoricalAccumulator>::new(config, windows))
        }
    })
}

struct Session<A> {
    first: i64,
    last: i64,
    acc: A,
}

/// Open and closed sessions of every cell.
struct SessionCells<A> {
    windows: EventTimeWindows,
    /// Each cell's open sessions by (slot, cell id), sorted by time.
    open: HashMap<(usize, u64), VecDeque<Session<A>>>,
    /// `(last, slot, cell, first)` of every open session, so the oldest close first.
    closing: BTreeSet<(i64, usize, u64, i64)>,
    /// `(slot, cell, first, last, accumulator)` of the sessions closed and not yet taken.
    done: Vec<(usize, u64, i64, i64, A)>,
    open_count: usize,
    peak_open: usize,
    closed: u64,
}

impl<A: PointAcc> SessionCells<A> {
    fn gap(&self) -> i64 {
        self.windows.end_of(0)
    }

    /// Add a point at time `t` to a session of `(slot, cell)`.
    fn update(
        &mut self,
        slot: usize,
        cell: u64,
        t: i64,
        fresh: impl FnOnce() -> A,
        add: impl FnOnce(&mut A),
    ) {
        let gap = self.gap();
        let list = self.open.entry((slot, cell)).or_default();
        // The first session not ending a gap or more before `t`: the only one `t` can join
        // from the left, and since sessions are a gap apart, the one it joins if any.
        let j = list.partition_point(|s| i128::from(s.last) + i128::from(gap) <= i128::from(t));
        if j == list.len() || i128::from(list[j].first) - i128::from(gap) >= i128::from(t) {
            let mut acc = fresh();
            add(&mut acc);
            list.insert(
                j,
                Session {
                    first: t,
                    last: t,
                    acc,
                },
            );
            self.closing.insert((t, slot, cell, t));
            self.open_count += 1;
            self.peak_open = self.peak_open.max(self.open_count);
            return;
        }
        let session = &mut list[j];
        self.closing
            .remove(&(session.last, slot, cell, session.first));
        session.first = session.first.min(t);
        session.last = session.last.max(t);
        add(&mut session.acc);
        // A point between two sessions within a gap of both joins them.
        while j + 1 < list.len()
            && i128::from(list[j + 1].first) < i128::from(list[j].last) + i128::from(gap)
        {
            let next = list.remove(j + 1).expect("next session exists");
            self.closing.remove(&(next.last, slot, cell, next.first));
            let session = &mut list[j];
            session.acc.merge(&next.acc);
            session.last = session.last.max(next.last);
            self.open_count -= 1;
        }
        self.closing
            .insert((list[j].last, slot, cell, list[j].first));
    }

    fn close(&mut self, limit: i128) {
        while let Some(&(last, slot, cell, first)) = self.closing.first() {
            if self.windows.exclusive_end(last) > limit {
                break;
            }
            self.closing.pop_first();
            let list = self
                .open
                .get_mut(&(slot, cell))
                .expect("a closing session is open");
            // Disjoint sessions are ordered by both first and last tick.
            let session = list
                .pop_front()
                .expect("a closing session is in its cell's list");
            debug_assert_eq!(session.first, first);
            if list.is_empty() {
                self.open.remove(&(slot, cell));
            }
            self.open_count -= 1;
            self.closed += 1;
            self.done
                .push((slot, cell, session.first, session.last, session.acc));
        }
    }
}

struct Sessions<A> {
    config: PointsConfig,
    /// Resolutions sorted and deduplicated, as [`super::PointAggregator`] has them.
    resolutions: Vec<u8>,
    pattern: Vec<(f64, f64)>,
    cells: SessionCells<A>,
    points: u64,
    skipped: u64,
}

impl<A: PointAcc> Sessions<A> {
    fn new(config: &PointsConfig, windows: EventTimeWindows) -> Self {
        let mut resolutions = config.resolutions.clone();
        resolutions.sort_unstable();
        resolutions.dedup();
        Self {
            config: config.clone(),
            resolutions,
            pattern: config.accuracy.pattern(),
            cells: SessionCells {
                windows,
                open: HashMap::new(),
                closing: BTreeSet::new(),
                done: Vec::new(),
                open_count: 0,
                peak_open: 0,
                closed: 0,
            },
            points: 0,
            skipped: 0,
        }
    }

    /// Add `points`, whose times are `times[rows[i]]` (or `times[i]` without `rows`).
    fn add(&mut self, points: Points<'_>, rows: Option<&[usize]>, times: &[i64]) -> Result<()> {
        let points = points.checked(self.config.kind)?;
        let max_accuracy = self.config.max_accuracy.unwrap_or(f64::INFINITY);
        let valid = |i: usize| points.is_valid(i, max_accuracy);
        let indexer = Indexer {
            grid: self.config.grid,
            resolutions: &self.resolutions,
            pattern: &self.pattern,
            exact: self.config.accuracy.model == AccuracyModel::Exact,
        };
        let parallel = rayon::current_thread_index().is_none();
        let config = &self.config;
        let n = points.lons.len();
        let mut placed = 0u64;
        let mut start = 0;
        while start < n {
            let end = indexer.window_end(start, n, points.accuracy, WINDOW_SHARES, &valid);
            let chunks = indexer.shares_in(
                points.lons,
                points.lats,
                points.accuracy,
                start..end,
                &valid,
                parallel,
            )?;
            let mut last_point = None;
            for share in chunks.iter().flatten() {
                let i = share.point;
                if last_point != Some(i) {
                    last_point = Some(i);
                    placed += 1;
                }
                let t = times[rows.map_or(i, |r| r[i])];
                let weight = points.weight(i) * share.fraction;
                self.cells.update(
                    share.slot,
                    share.cell,
                    t,
                    || A::fresh(config),
                    |acc| acc.add(&points, i, weight),
                );
            }
            start = end;
        }
        self.points += placed;
        self.skipped += n as u64 - placed;
        Ok(())
    }
}

impl<A: PointAcc> SessionStore for Sessions<A> {
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let times = match batch.column_by_name(TIME_COLUMN) {
            Some(ColumnArray::Int64 { values, validity }) => {
                if validity.as_ref().is_some_and(|v| v.contains(&false)) {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "session point batches need a '{TIME_COLUMN}' without nulls"
                    )));
                }
                values
            }
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "session point batches need an Int64 '{TIME_COLUMN}' column"
                )))
            }
        };
        let kind = self.config.kind;
        let ((), dropped) = read_batch(batch, kind, |points, rows| self.add(points, rows, times))?;
        self.skipped += dropped;
        Ok(())
    }

    fn close(&mut self, limit: i128) {
        self.cells.close(limit);
    }

    fn take_closed(&mut self, projection: Option<&[usize]>) -> Result<VecDeque<SessionBatch>> {
        let min_count = self.config.min_count.unwrap_or(0.0);
        let gap = self.cells.gap();
        let mut done = std::mem::take(&mut self.cells.done);
        done.retain(|s| s.4.count() >= min_count);
        done.sort_unstable_by_key(|&(slot, cell, first, _, _)| (first, slot, cell));
        let mut out = VecDeque::new();
        let mut rest = done.into_iter().peekable();
        while rest.peek().is_some() {
            let chunk: Vec<_> = rest.by_ref().take(EMIT_ROWS).collect();
            let mut starts: Vec<i64> = chunk.iter().map(|s| s.2).collect();
            let mut ends: Vec<i64> = chunk.iter().map(|s| s.3.saturating_add(gap)).collect();
            let cells = chunk
                .into_iter()
                .map(|(slot, cell, _, _, acc)| (slot, cell, acc))
                .collect();
            let batches = cell_batches(
                &self.config,
                &self.resolutions,
                cells,
                projection,
                PARTIAL_BATCH_BYTES,
            )?;
            // Partial output may split a chunk: hand each batch its rows' bounds.
            for batch in batches {
                let n = batch.num_rows;
                let (s, e) = (starts.split_off(n), ends.split_off(n));
                out.push_back((batch, std::mem::replace(&mut starts, s), {
                    std::mem::replace(&mut ends, e)
                }));
            }
        }
        Ok(out)
    }

    fn points(&self) -> u64 {
        self.points
    }

    fn skipped(&self) -> u64 {
        self.skipped
    }

    fn open(&self) -> usize {
        self.cells.open_count
    }

    fn peak_open(&self) -> usize {
        self.cells.peak_open
    }

    fn closed(&self) -> u64 {
        self.cells.closed
    }
}
