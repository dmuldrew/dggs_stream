//! Sorted temporal reductions. Keep small scans in memory and merge larger
//! scans using the same lossless accumulator runs as spatial aggregation.
use super::scan::TimeAgg;
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::multi_horizon::{
    spill::{RunReader, SpillRuns},
    MultiResolutionConfig,
};
use crate::error::Result;
use std::collections::BTreeMap;

struct Level {
    cells: BTreeMap<u64, ContinuousAccumulator>,
    runs: SpillRuns<ContinuousAccumulator>,
    reader: Option<RunReader<ContinuousAccumulator>>,
}

impl Level {
    fn flush(&mut self) -> Result<()> {
        if !self.cells.is_empty() {
            self.runs.push_sorted(std::mem::take(&mut self.cells))?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Folds {
    levels: BTreeMap<u8, Level>,
    len: usize,
}

impl Folds {
    pub(super) fn add(
        &mut self,
        cfg: &MultiResolutionConfig,
        (res, cell): (u8, u64),
        acc: &ContinuousAccumulator,
    ) -> Result<()> {
        // Allow for partially occupied tree nodes and the merge buffers.
        const ENTRY: usize = 4 * size_of::<(u64, ContinuousAccumulator)>();
        if self.len >= (cfg.aggregation_budget_bytes / ENTRY).max(1) {
            for level in self.levels.values_mut() {
                level.flush()?;
            }
            self.len = 0;
        }
        let level = self.levels.entry(res).or_insert_with(|| Level {
            cells: BTreeMap::new(),
            runs: SpillRuns::new(cfg.aggregation_budget_bytes, cfg.spill_directory.as_deref())
                .with_closed_runs(),
            reader: None,
        });
        // The pooled schema has no quantiles. Do not retain per-step sketches.
        let mut stats = acc.clone();
        stats.quantiles = None;
        let before = level.cells.len();
        level
            .cells
            .entry(cell)
            .and_modify(|a| a.merge(&stats))
            .or_insert(stats);
        self.len += level.cells.len() - before;
        Ok(())
    }

    pub(super) fn next_row(&mut self) -> Result<Option<(u8, u64, ContinuousAccumulator)>> {
        while let Some(mut entry) = self.levels.first_entry() {
            let res = *entry.key();
            let level = entry.get_mut();
            if level.reader.is_none() && level.runs.has_spilled() {
                level.flush()?;
                level.reader = level.runs.finish()?;
            }
            let row = match &mut level.reader {
                Some(reader) => reader.next_record()?,
                None => level.cells.pop_first(),
            };
            if let Some((cell, acc)) = row {
                return Ok(Some((res, cell, acc)));
            }
            entry.remove();
        }
        Ok(None)
    }
}

pub(super) fn scalar(agg: TimeAgg, acc: &ContinuousAccumulator) -> f64 {
    match agg {
        TimeAgg::Mean => acc.sum / acc.count,
        TimeAgg::Min => acc.min,
        TimeAgg::Max => acc.max,
        TimeAgg::Sum => acc.sum,
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn spilled_folds_merge_across_runs_and_resolutions() {
        let mut cfg = MultiResolutionConfig::single(4);
        let dir = tempfile::tempdir().unwrap();
        cfg.spill_directory = Some(dir.path().to_owned());
        cfg.aggregation_budget_bytes = 1024;
        let mut folds = Folds::default();
        for t in 0..4 {
            for res in [5, 4] {
                for cell in 0..8 {
                    folds
                        .add(
                            &cfg,
                            (res, cell),
                            &ContinuousAccumulator::new((cell + t) as f64),
                        )
                        .unwrap();
                }
            }
        }
        assert!(folds.levels[&4].runs.has_spilled());
        for res in [4, 5] {
            for cell in 0..8 {
                let (r, c, a) = folds.next_row().unwrap().unwrap();
                assert_eq!((r, c), (res, cell));
                assert_eq!(a.count, 4.);
                assert_eq!(scalar(TimeAgg::Mean, &a), cell as f64 + 1.5);
                assert_eq!(a.m2, 5.);
            }
        }
        assert!(folds.next_row().unwrap().is_none());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
