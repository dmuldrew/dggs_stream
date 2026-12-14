//! The cell store: the open cells of a scan, under one memory budget.
//!
//! Cells live in **slots**, one per (time bin, resolution). A scan without time has a
//! single bin, 0; a scan per event-time window uses each window's start as its bin, so one
//! store holds every open window. Each slot is a [`ShardedResolutionMap`] with its own
//! [`SpillRuns`]. The maps of all slots share one budget: once they take more than half
//! of it together, the largest slots, whichever bins they belong to, are written to sorted
//! runs on disk until the maps take half as much, and their cells are merged back when
//! each slot is read out.
//!
//! Cells leave the store in two ways:
//!
//! * **By key** ([`CellStore::complete_above`]): with keys tracked, each new cell is given
//!   a key (the south latitude bound of its cell for sources sorted north to south), and
//!   the cells whose key lies above the source's bound are complete. A slot that has
//!   spilled completes no cell this way, since part of a cell's state may be on disk.
//! * **By bin** ([`CellStore::close_bins`]): every slot of the bins up to a limit is read
//!   out, bin by bin and resolution by resolution, each in cell-id order (merged from disk
//!   if it spilled), and the slots are dropped. Closing every bin ends the scan.
//!
//! Completed cells collect in [`CellStore::done`] as (bin, resolution slot, cell,
//! accumulator) for the caller to filter and emit.
//!
//! Point scans use the store today, with and without windows. It is meant for any source
//! whose samples become weighted shares of cells, such as a time axis of array chunks.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::aggregator::multi_horizon::eviction_space::CellKeys;
use crate::aggregator::multi_horizon::spill::{RunReader, SpillAccumulator, SpillRuns};
use crate::aggregator::multi_horizon::ShardedResolutionMap;
use crate::error::Result;

/// A time bin: the start of an event-time window, in the time column's ticks, or 0 for a
/// scan without time.
pub(crate) type Bin = i64;

/// A completed cell: its bin, resolution slot, cell id and accumulator.
pub(crate) type Completed<A> = (Bin, usize, u64, A);

/// One (bin, resolution) slot: its open cells and its runs on disk.
struct Slot<A: SpillAccumulator> {
    map: ShardedResolutionMap<A>,
    spills: SpillRuns<A>,
}

/// A slot's cells at the end, in id order: from memory, or merged from its spill runs and
/// the cells left in memory.
enum FinalCells<A> {
    Memory(std::vec::IntoIter<(u64, A)>),
    Disk(RunReader<A>),
}

/// Open cells per (bin, resolution) slot under one budget, and completed cells not yet
/// taken (see the module docs).
pub(crate) struct CellStore<A: SpillAccumulator> {
    slots: BTreeMap<(Bin, usize), Slot<A>>,
    /// Completed cells, in the order they completed.
    pub(crate) done: Vec<Completed<A>>,
    /// Bytes the maps may take together before the largest slot is spilled.
    map_budget: usize,
    /// Most bytes one accumulator may take in a spill run (the runs' merge heads).
    accumulator_limit: usize,
    directory: Option<PathBuf>,
    /// Whether new cells are keyed for completion by key.
    keyed: bool,
    /// The maps' estimated bytes, kept as slots change.
    map_bytes: usize,
    /// The most bytes the maps were seen to take.
    pub(crate) peak_map_bytes: usize,
    /// While closing bins: the slot being read out, and its remaining cells.
    closing: Option<((Bin, usize), FinalCells<A>)>,
    /// Spill counters of slots already read out.
    retired_runs: u64,
    retired_bytes: u64,
}

impl<A: SpillAccumulator> CellStore<A> {
    /// A store for `resolutions` resolutions per bin, within `budget` bytes, spilling to
    /// `directory` (the system's temporary directory when `None`).
    pub(crate) fn new(resolutions: usize, budget: usize, directory: Option<&Path>) -> Self {
        // As for raster scans: half of the budget for the maps, and an accumulator at most
        // an eighth of one resolution's share (the spill runs' merge heads).
        Self {
            slots: BTreeMap::new(),
            done: Vec::new(),
            map_budget: budget / 2,
            accumulator_limit: budget / resolutions.max(1) / 8,
            directory: directory.map(Path::to_owned),
            keyed: false,
            map_bytes: 0,
            peak_map_bytes: 0,
            closing: None,
            retired_runs: 0,
            retired_bytes: 0,
        }
    }

    /// Key new cells for completion by key, in every slot (a source sorted north to
    /// south). Call before the first update.
    pub(crate) fn track_completion(&mut self) {
        self.keyed = true;
        for slot in self.slots.values_mut() {
            slot.map.set_eviction_enabled(true);
        }
    }

    /// Open cells over all slots.
    pub(crate) fn open(&self) -> usize {
        self.slots.values().map(|s| s.map.active_cell_count()).sum()
    }

    /// Bins with open cells, or being read out.
    pub(crate) fn open_bins(&self) -> usize {
        let mut bins: Vec<Bin> = self.slots.keys().map(|&(bin, _)| bin).collect();
        bins.extend(self.closing.as_ref().map(|((bin, _), _)| *bin));
        bins.sort_unstable();
        bins.dedup();
        bins.len()
    }

    /// The latest bin of the leading run of bins (in order, from the bin being read out)
    /// that `closed` accepts: the last bin to close. `None` if it accepts none.
    pub(crate) fn last_bin(&self, closed: impl Fn(Bin) -> bool) -> Option<Bin> {
        let closing = self.closing.as_ref().map(|((bin, _), _)| *bin);
        closing
            .into_iter()
            .chain(self.slots.keys().map(|&(bin, _)| bin))
            .take_while(|&bin| closed(bin))
            .last()
    }

    /// Sorted runs written to disk (merge outputs not counted).
    pub(crate) fn spill_runs(&self) -> u64 {
        self.retired_runs
            + self
                .slots
                .values()
                .map(|s| s.spills.runs_written)
                .sum::<u64>()
    }

    /// Bytes written to spill runs, merges included.
    pub(crate) fn spill_bytes(&self) -> u64 {
        self.retired_bytes
            + self
                .slots
                .values()
                .map(|s| s.spills.bytes_written)
                .sum::<u64>()
    }

    /// Update the accumulator of `cell` in the slot of `bin` and resolution slot `res`
    /// with `update`, creating it with `new` if absent. Returns whether the cell is new and
    /// needs a key ([`Self::push_key`]).
    pub(crate) fn update(
        &mut self,
        bin: Bin,
        res: usize,
        cell: u64,
        new: impl FnOnce() -> A,
        update: impl FnOnce(&mut A),
    ) -> bool {
        let (keyed, limit, directory) = (self.keyed, self.accumulator_limit, &self.directory);
        let slot = self.slots.entry((bin, res)).or_insert_with(|| {
            let mut map = ShardedResolutionMap::new();
            map.set_eviction_enabled(keyed);
            Slot {
                map,
                spills: SpillRuns::new(limit, directory.as_deref()),
            }
        });
        let before = slot.map.estimated_bytes();
        let is_new = slot.map.update_deferred(cell, new, update);
        self.map_bytes = self.map_bytes - before + slot.map.estimated_bytes();
        is_new
    }

    /// Give a new cell of the slot (`bin`, `res`) its completion `keys`. Ignored when the
    /// slot no longer tracks keys (it spilled).
    pub(crate) fn push_key(&mut self, bin: Bin, res: usize, cell: u64, keys: CellKeys) {
        if let Some(slot) = self.slots.get_mut(&(bin, res)) {
            let before = slot.map.estimated_bytes();
            slot.map.push_eviction(cell, keys);
            self.map_bytes = self.map_bytes - before + slot.map.estimated_bytes();
        }
    }

    /// Whether the maps take more than their budget (recording the most seen).
    pub(crate) fn over_budget(&mut self) -> bool {
        self.peak_map_bytes = self.peak_map_bytes.max(self.map_bytes);
        self.map_bytes > self.map_budget
    }

    /// Once the maps take more than their budget, write the largest slots to spill runs,
    /// largest first, until the maps take at most half of it: with many small slots (many
    /// open windows) one spill then frees room for a while, rather than one slot's worth. A spilled slot
    /// completes no cell by key, since a cell may have part of its state on disk; it is
    /// read out when its bin closes.
    pub(crate) fn spill_over_budget(&mut self) -> Result<()> {
        if !self.over_budget() {
            return Ok(());
        }
        let target = self.map_budget / 2;
        let mut largest: Vec<(usize, (Bin, usize))> = self
            .slots
            .iter()
            .filter(|(_, s)| s.map.active_cell_count() > 0)
            .map(|(&key, s)| (s.map.estimated_bytes(), key))
            .collect();
        largest.sort_unstable_by(|a, b| b.cmp(a));
        for (_, key) in largest {
            if self.map_bytes <= target {
                break;
            }
            let slot = self.slots.get_mut(&key).expect("listed slot");
            let before = slot.map.estimated_bytes();
            let records = slot.map.take_sorted();
            slot.spills.push_sorted(records)?;
            slot.map.set_eviction_enabled(false);
            self.map_bytes = self.map_bytes - before + slot.map.estimated_bytes();
        }
        Ok(())
    }

    /// Move the cells whose key lies above `horizon` to [`Self::done`], in slots that have
    /// not spilled.
    pub(crate) fn complete_above(&mut self, horizon: f64) {
        for (&(bin, res), slot) in self.slots.iter_mut() {
            if slot.spills.has_spilled() {
                continue;
            }
            let before = slot.map.estimated_bytes();
            while let Some((cell, acc)) = slot.map.pop_completed(horizon) {
                self.done.push((bin, res, cell, acc));
            }
            self.map_bytes = self.map_bytes - before + slot.map.estimated_bytes();
        }
    }

    /// Read out the slots of every bin up to `last` (inclusive) into [`Self::done`]: bin by
    /// bin, resolution by resolution, each in cell-id order, then drop them. Stops after
    /// about `rows` cells (at least one, if any remain) and returns whether every such slot
    /// has been read out; call again to continue. Updating a slot of a bin being closed is
    /// the caller's error.
    pub(crate) fn close_bins(&mut self, last: Bin, rows: usize) -> Result<bool> {
        let mut moved = 0;
        loop {
            if let Some(((bin, res), cells)) = &mut self.closing {
                let next = match cells {
                    FinalCells::Memory(iter) => iter.next(),
                    FinalCells::Disk(reader) => reader.next_record()?,
                };
                match next {
                    Some((cell, acc)) => {
                        self.done.push((*bin, *res, cell, acc));
                        moved += 1;
                        if moved >= rows {
                            return Ok(false);
                        }
                    }
                    None => self.closing = None,
                }
                continue;
            }
            let Some(entry) = self.slots.first_entry() else {
                return Ok(true);
            };
            if entry.key().0 > last {
                return Ok(true);
            }
            let (key, mut slot) = entry.remove_entry();
            self.map_bytes -= slot.map.estimated_bytes();
            let rest = slot.map.take_sorted();
            let cells = if slot.spills.has_spilled() {
                slot.spills.push_sorted(rest)?;
                let reader = slot.spills.finish()?.map(FinalCells::Disk);
                self.retired_runs += slot.spills.runs_written;
                self.retired_bytes += slot.spills.bytes_written;
                reader
            } else {
                Some(FinalCells::Memory(rest.into_iter()))
            };
            self.closing = cells.map(|c| (key, c));
        }
    }

    /// Read out every slot ([`Self::close_bins`] over all bins).
    pub(crate) fn close_all(&mut self, rows: usize) -> Result<bool> {
        self.close_bins(Bin::MAX, rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::ContinuousAccumulator;

    fn add(store: &mut CellStore<ContinuousAccumulator>, bin: Bin, res: usize, cell: u64, v: f64) {
        store.update(bin, res, cell, ContinuousAccumulator::default, |a| {
            a.update(v)
        });
    }

    fn drain(store: &mut CellStore<ContinuousAccumulator>) -> Vec<(Bin, usize, u64, f64)> {
        store
            .done
            .drain(..)
            .map(|(b, r, c, a)| (b, r, c, a.sum))
            .collect()
    }

    #[test]
    fn bins_close_in_order_and_only_up_to_the_limit() {
        let mut store = CellStore::new(2, 1 << 20, None);
        for (bin, res, cell, v) in [
            (60, 1, 9, 1.0),
            (0, 0, 5, 2.0),
            (0, 0, 3, 3.0),
            (60, 0, 7, 4.0),
            (0, 1, 1, 5.0),
            (0, 0, 5, 6.0),
        ] {
            add(&mut store, bin, res, cell, v);
        }
        assert_eq!(store.open_bins(), 2);
        assert!(store.close_bins(59, usize::MAX).unwrap());
        assert_eq!(
            drain(&mut store),
            vec![(0, 0, 3, 3.0), (0, 0, 5, 8.0), (0, 1, 1, 5.0)]
        );
        assert_eq!((store.open_bins(), store.open()), (1, 2));
        assert!(store.close_all(usize::MAX).unwrap());
        assert_eq!(drain(&mut store), vec![(60, 0, 7, 4.0), (60, 1, 9, 1.0)]);
        assert_eq!((store.open_bins(), store.open()), (0, 0));
    }

    #[test]
    fn closing_stops_after_the_rows_asked_for() {
        let mut store = CellStore::new(1, 1 << 20, None);
        for cell in 0..5 {
            add(&mut store, 0, 0, cell, 1.0);
        }
        assert!(!store.close_all(2).unwrap());
        assert_eq!(store.done.len(), 2);
        assert!(!store.close_all(2).unwrap());
        assert!(store.close_all(2).unwrap());
        assert_eq!(
            drain(&mut store).iter().map(|c| c.2).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4]
        );
    }

    #[test]
    fn the_budget_is_shared_by_every_bin_and_spills_the_largest_slot() {
        // A small budget: one large bin spills, the small one stays in memory.
        let mut store = CellStore::new(1, 64 * 1024, None);
        for cell in 0..4000 {
            add(&mut store, 0, 0, cell, 1.0);
            if store.over_budget() {
                store.spill_over_budget().unwrap();
            }
        }
        for cell in 0..10 {
            add(&mut store, 60, 0, cell, 2.0);
        }
        store.spill_over_budget().unwrap();
        assert!(store.spill_runs() > 0);
        assert!(store.slots[&(0, 0)].spills.has_spilled());
        assert!(!store.slots[&(60, 0)].spills.has_spilled());
        // Twice more into bin 0, after it spilled: merged back on close.
        for cell in 0..4000 {
            add(&mut store, 0, 0, cell, 1.0);
            store.spill_over_budget().unwrap();
        }
        let runs = store.spill_runs();
        assert!(store.close_all(usize::MAX).unwrap());
        let cells = drain(&mut store);
        assert_eq!(cells.len(), 4010);
        assert!(cells[..4000]
            .iter()
            .enumerate()
            .all(|(i, c)| *c == (0, 0, i as u64, 2.0)));
        assert!(cells[4000..].iter().all(|c| c.0 == 60 && c.3 == 2.0));
        // Counters survive the slots being read out.
        assert_eq!(store.spill_runs(), runs);
        assert!(store.spill_bytes() > 0);
        assert_eq!(store.map_bytes, 0);
    }

    #[test]
    fn keyed_cells_complete_above_the_horizon_unless_their_slot_spilled() {
        let mut store = CellStore::new(1, 1 << 20, None);
        store.track_completion();
        for (cell, south) in [(1, 50.0), (2, 40.0), (3, 30.0)] {
            assert!(
                store.update(0, 0, cell, ContinuousAccumulator::default, |a| a
                    .update(1.0))
            );
            store.push_key(
                0,
                0,
                cell,
                CellKeys {
                    key: south,
                    south_lat_upper: south,
                },
            );
        }
        store.complete_above(35.0);
        let mut done: Vec<u64> = drain(&mut store).iter().map(|c| c.2).collect();
        done.sort_unstable();
        assert_eq!(done, vec![1, 2]);
        assert_eq!(store.open(), 1);
    }
}
