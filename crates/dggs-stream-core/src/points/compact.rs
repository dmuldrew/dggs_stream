//! One-level compaction of completed point cells: complete sets of sibling cells merge
//! into their parent, by the raster scans' [`CompactionRule`].

use std::collections::BTreeMap;

use super::{PointAcc, PointsConfig};
use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
use crate::cells::{CellStore, Completed};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;

/// The completed children of one parent.
struct Siblings<A> {
    children: Vec<(u64, A)>,
    /// South bound of every logical child: no sibling can complete once the horizon is
    /// south of it. Negative infinity when cells complete only at the end.
    south: f64,
}

/// The sibling sets still waiting for a cell, by resolution slot and parent.
pub(super) struct Compactor<A> {
    /// The resolutions that can come out: the requested ones and their parents.
    resolutions: Vec<u8>,
    pending: BTreeMap<(usize, u64), Siblings<A>>,
    /// While the open cells are read out: the parent of the last cell, per slot order.
    last: Option<(usize, u64)>,
    held: usize,
    /// Cells ready to emit, their slots indexing `resolutions`.
    ready: Vec<Completed<A>>,
}

/// The resolutions a scan of `resolutions` (sorted) emits when it compacts.
fn emitted_resolutions(resolutions: &[u8]) -> Vec<u8> {
    let parents = resolutions.iter().filter_map(|r| r.checked_sub(1));
    let mut out: Vec<u8> = resolutions.iter().copied().chain(parents).collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// What compaction refuses of a configuration.
pub(super) fn validate(config: &PointsConfig) -> Result<()> {
    let invalid = |m: &str| Err(DggsStreamError::InvalidParameter(m.into()));
    if !config.compaction_tolerance.is_finite() || config.compaction_tolerance < 0.0 {
        return invalid("compaction_tolerance must be a non-negative number");
    }
    let Some(rule) = config.compact else {
        if config.compaction_tolerance != 0.0 {
            return invalid("compaction_tolerance needs compact='identical'");
        }
        return Ok(());
    };
    if config.compaction_tolerance != 0.0 && rule == super::CompactionRule::Merge {
        return invalid("compaction_tolerance needs compact='identical'");
    }
    if config.partial {
        return invalid(
            "compact does not apply to partial output: another run may hold more points of \
             the same cells",
        );
    }
    let has = |r: u8| config.resolutions.contains(&r);
    if config.resolutions.iter().any(|&r| r > 0 && has(r - 1)) {
        return invalid(
            "compact cannot be used with adjacent resolutions: merged cells would repeat the \
             coarser resolution's",
        );
    }
    Ok(())
}

impl<A: PointAcc> Compactor<A> {
    pub(super) fn new(resolutions: &[u8]) -> Self {
        Self {
            resolutions: emitted_resolutions(resolutions),
            pending: BTreeMap::new(),
            last: None,
            held: 0,
            ready: Vec::new(),
        }
    }

    /// The resolutions the slots of compacted cells index.
    pub(super) fn resolutions(&self) -> &[u8] {
        &self.resolutions
    }

    /// The cells ready to emit.
    pub(super) fn ready(&mut self) -> &mut Vec<Completed<A>> {
        &mut self.ready
    }

    pub(super) fn ready_len(&self) -> usize {
        self.ready.len()
    }

    /// Cells held back for a sibling.
    pub(super) fn held(&self) -> usize {
        self.held
    }

    /// Take the completed cells of `cells`, making ready what compaction makes of them and
    /// holding back those that may still gain a sibling. While `ending`, cells complete in id
    /// order, so a set is over once a cell of another parent comes; `all` says that no
    /// cell is left.
    pub(super) fn compact(
        &mut self,
        config: &PointsConfig,
        resolutions: &[u8],
        cells: &mut CellStore<A>,
        horizon: f64,
        ending: bool,
        all: bool,
    ) {
        let grid = config.grid;
        let done = std::mem::take(&mut cells.done);
        for (bin, slot, cell, acc) in done {
            let res = resolutions[slot];
            let parent = grid
                .immediate_parent(cell)
                .filter(|&(parent_res, _)| parent_res + 1 == res);
            let Some((parent_res, parent)) = parent else {
                let slot = self.slot(res);
                self.ready.push((bin, slot, cell, acc));
                continue;
            };
            let key = (slot, parent);
            if ending {
                if let Some(last) = self.last.filter(|&last| last != key) {
                    self.release(last, res_of(resolutions, last));
                }
                self.last = Some(key);
            }
            let siblings = self.pending.entry(key).or_insert_with(|| Siblings {
                children: Vec::new(),
                south: if ending {
                    f64::NEG_INFINITY
                } else {
                    south_of_children(grid, parent, res)
                },
            });
            siblings.children.push((cell, acc));
            self.held += 1;
            if siblings.children.len() == grid.expected_immediate_children(parent, parent_res) {
                self.complete(config, key, res);
            }
        }
        if all {
            for key in self.pending.keys().copied().collect::<Vec<_>>() {
                self.release(key, res_of(resolutions, key));
            }
        } else if !ending {
            let over: Vec<_> = self
                .pending
                .iter()
                // A slot that spilled completes its remaining cells at the end.
                .filter(|((slot, _), s)| s.south > horizon && !cells.has_spilled(0, *slot))
                .map(|(key, _)| *key)
                .collect();
            for key in over {
                self.release(key, res_of(resolutions, key));
            }
        }
    }

    /// The emitted slot of resolution `res`.
    fn slot(&self, res: u8) -> usize {
        self.resolutions.partition_point(|&r| r < res)
    }

    fn take(&mut self, key: (usize, u64)) -> Vec<(u64, A)> {
        let children = self.pending.remove(&key).map_or(Vec::new(), |s| s.children);
        self.held -= children.len();
        children
    }

    /// Emit a set that will not complete as its cells.
    fn release(&mut self, key: (usize, u64), res: u8) {
        let slot = self.slot(res);
        let children = self.take(key);
        self.ready
            .extend(children.into_iter().map(|(cell, acc)| (0, slot, cell, acc)));
    }

    /// Emit a complete set, as its parent if the rule accepts it.
    fn complete(&mut self, config: &PointsConfig, key: (usize, u64), res: u8) {
        let rule = config.compact.unwrap_or_default();
        let accepted = self.pending.get(&key).is_some_and(|s| {
            let children = s.children.iter().map(|(_, acc)| acc);
            rule.accepts(config.compaction_tolerance, children)
        });
        if !accepted {
            return self.release(key, res);
        }
        let mut children = self.take(key);
        // Merged in id order, so the sums do not depend on the order of completion.
        children.sort_unstable_by_key(|c| c.0);
        let mut merged = A::fresh(config);
        for (_, acc) in &children {
            merged.merge(acc);
        }
        let slot = self.slot(res - 1);
        self.ready.push((0, slot, key.1, merged));
    }
}

fn res_of(resolutions: &[u8], (slot, _): (usize, u64)) -> u8 {
    resolutions[slot]
}

fn south_of_children(grid: GridKind, parent: u64, res: u8) -> f64 {
    let mut children = Vec::new();
    grid.children_into(parent, res, &mut children);
    children
        .into_iter()
        .map(|c| compute_cell_south_lat_for(grid, c))
        .fold(f64::INFINITY, f64::min)
}
