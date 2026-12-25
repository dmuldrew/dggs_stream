//! The cell store: the open cells of a scan, under one memory budget.
//!
//! Cells live in **slots**, one per (time bin, resolution). A scan without time has a
//! single bin, 0; a scan per event-time window uses each window's start as its bin, so one
//! store holds every open window. Each slot is a [`ShardedResolutionMap`] with its own
//! [`SpillRuns`]. The maps of all slots share one budget: once they take more than half
//! of it together, the largest slots, whichever bins they belong to, are written to sorted
//! runs on disk. Windowed scans free half the map budget at a time. Cells merge back when
//! each slot is read out.
//!
//! Cells leave the store in two ways:
//!
//! * **By key** ([`CellStore::complete_above`]): with keys tracked, each new cell is given
//!   a key (the south latitude bound of its cell for sources sorted north to south), and
//!   the cells whose key lies above the source's bound are complete. A slot that has
//!   spilled completes no cell this way, since part of a cell's state may be on disk.
//! * **By bin** ([`CellStore::close_while`]): every slot of the bins up to a limit is read
//!   out, bin by bin and resolution by resolution, each in cell-id order (merged from disk
//!   if it spilled), and the slots are dropped. Closing every bin ends the scan.
//!
//! Completed cells collect in [`CellStore::done`] as (bin, resolution slot, cell,
//! accumulator) for the caller to filter and emit.
//!
//! Point scans use the store today, with and without windows. It is meant for any source
//! whose samples become weighted shares of cells, such as a time axis of array chunks.

use std::collections::{BTreeMap, VecDeque};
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
    map: Option<Box<ShardedResolutionMap<A>>>,
    spills: SpillRuns<A>,
}

/// A slot's cells at the end, in id order: from memory, or merged from its spill runs and
/// the cells left in memory.
enum FinalCells<A> {
    Memory(std::vec::IntoIter<(u64, A)>),
    Disk(RunReader<A>),
}

/// Updates to the slots of one bin (see [`CellStore::writer`]).
pub(crate) struct BinWriter<'a, A: SpillAccumulator> {
    slots: &'a mut VecDeque<Slot<A>>,
    active: &'a mut usize,
    map_bytes: &'a mut usize,
    keyed: bool,
    windowed: bool,
}

impl<A: SpillAccumulator> BinWriter<'_, A> {
    /// Update the accumulator of `cell` in resolution slot `res` with `update`, creating
    /// it with `new` if absent. Returns whether the cell is new and needs a key
    /// ([`CellStore::push_key`]).
    pub(crate) fn update(
        &mut self,
        res: usize,
        cell: u64,
        new: impl FnOnce() -> A,
        update: impl FnOnce(&mut A),
    ) -> bool {
        let slot = &mut self.slots[res];
        let map = slot.map.get_or_insert_with(|| {
            let mut map = Box::<ShardedResolutionMap<A>>::default();
            map.set_eviction_enabled(self.keyed && !slot.spills.has_spilled());
            if self.windowed {
                *self.map_bytes += map.shard_storage_bytes();
            }
            map
        });
        let before = map.estimated_bytes();
        let active = &mut *self.active;
        let needs_key = map.update_deferred(
            cell,
            || {
                *active += 1;
                new()
            },
            update,
        );
        *self.map_bytes = *self.map_bytes - before + map.estimated_bytes();
        needs_key
    }
}

/// Open cells per (bin, resolution) slot under one budget, and completed cells not yet
/// taken (see the module docs).
pub(crate) struct CellStore<A: SpillAccumulator> {
    // Resolution indices are dense. Drain from the front in resolution order.
    slots: BTreeMap<Bin, VecDeque<Slot<A>>>,
    resolutions: usize,
    windowed: bool,
    spill_dir: Option<tempfile::TempDir>,
    active: usize,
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
        // Half of the budget for the maps. A slot's runs are merged or read one slot at a
        // time, holding at most three accumulators (two merge heads and their merge), so an
        // accumulator may take an eighth of the budget, whatever the number of resolutions
        // or bins: the maps' half and three eighths still fit.
        Self {
            slots: BTreeMap::new(),
            resolutions,
            windowed: false,
            spill_dir: None,
            active: 0,
            done: Vec::new(),
            map_budget: budget / 2,
            accumulator_limit: budget / 8,
            directory: directory.map(Path::to_owned),
            keyed: false,
            map_bytes: 0,
            peak_map_bytes: 0,
            closing: None,
            retired_runs: 0,
            retired_bytes: 0,
        }
    }

    pub(crate) fn enable_windows(&mut self) {
        self.windowed = true;
    }

    /// Enable latitude completion before the first update.
    pub(crate) fn track_completion(&mut self) {
        self.keyed = true;
        for slot in self.slots.values_mut().flatten() {
            if let Some(map) = &mut slot.map {
                map.set_eviction_enabled(true);
            }
        }
    }

    pub(crate) fn open(&self) -> usize {
        self.active
    }

    /// The bin remains in the tree until its final reader is exhausted.
    pub(crate) fn open_bins(&self) -> usize {
        self.slots.len()
    }

    /// Sorted runs written to disk (merge outputs not counted).
    pub(crate) fn spill_runs(&self) -> u64 {
        self.retired_runs
            + self
                .slots
                .values()
                .flatten()
                .map(|s| s.spills.runs_written)
                .sum::<u64>()
    }

    /// Whether resolution slot `res` of `bin` has cells on disk.
    pub(crate) fn has_spilled(&self, bin: Bin, res: usize) -> bool {
        let slot = self.slots.get(&bin).and_then(|slots| slots.get(res));
        slot.is_some_and(|s| s.spills.has_spilled())
    }

    /// Bytes written to spill runs, merges included.
    pub(crate) fn spill_bytes(&self) -> u64 {
        self.retired_bytes
            + self
                .slots
                .values()
                .flatten()
                .map(|s| s.spills.bytes_written)
                .sum::<u64>()
    }

    /// Update the accumulator of `cell` in the slot of `bin` and resolution slot `res`
    /// with `update`, creating it with `new` if absent. Returns whether the cell is new and
    /// needs a key ([`Self::push_key`]).
    #[cfg(test)]
    pub(crate) fn update(
        &mut self,
        bin: Bin,
        res: usize,
        cell: u64,
        new: impl FnOnce() -> A,
        update: impl FnOnce(&mut A),
    ) -> bool {
        self.writer(bin).update(res, cell, new, update)
    }

    /// A writer for the slots of `bin`, created if absent: updates many cells of one bin
    /// with one lookup.
    pub(crate) fn writer(&mut self, bin: Bin) -> BinWriter<'_, A> {
        let (limit, directory, windowed) = (self.accumulator_limit, &self.directory, self.windowed);
        let resolutions = self.resolutions;
        let slots = self.slots.entry(bin).or_insert_with(|| {
            (0..resolutions)
                .map(|_| Slot {
                    map: None,
                    spills: SpillRuns::new(
                        limit,
                        if windowed { None } else { directory.as_deref() },
                    ),
                })
                .collect()
        });
        BinWriter {
            slots,
            active: &mut self.active,
            map_bytes: &mut self.map_bytes,
            keyed: self.keyed,
            windowed,
        }
    }

    /// Give a new cell of the slot (`bin`, `res`) its completion `keys`. Ignored when the
    /// slot no longer tracks keys (it spilled).
    pub(crate) fn push_key(&mut self, bin: Bin, res: usize, cell: u64, keys: CellKeys) {
        if let Some(map) = self
            .slots
            .get_mut(&bin)
            .and_then(|slots| slots.get_mut(res))
            .and_then(|slot| slot.map.as_mut())
        {
            let before = map.estimated_bytes();
            map.push_eviction(cell, keys);
            self.map_bytes = self.map_bytes - before + map.estimated_bytes();
        }
    }

    /// Whether the maps take more than their budget (recording the most seen).
    pub(crate) fn over_budget(&mut self) -> bool {
        self.peak_map_bytes = self.peak_map_bytes.max(self.map_bytes);
        self.map_bytes > self.map_budget
    }

    /// Once the maps take more than their budget, write the largest slots to spill runs,
    /// largest first. Windowed scans aim for half the map budget. A spilled slot
    /// completes no cell by key, since a cell may have part of its state on disk; it is
    /// read out when its bin closes.
    pub(crate) fn spill_over_budget(&mut self) -> Result<()> {
        if !self.over_budget() {
            return Ok(());
        }
        // Preserve the ordinary point scan's spill threshold. Only windowed
        // scans need to amortize selection over many small slots.
        let target = if self.windowed {
            self.map_budget / 2
        } else {
            self.map_budget
        };
        let mut largest = Vec::new();
        for (&bin, slots) in &self.slots {
            for (res, slot) in slots.iter().enumerate() {
                if let Some(map) = slot.map.as_ref().filter(|m| m.active_cell_count() > 0) {
                    largest.push((map.estimated_bytes(), bin, res));
                }
            }
        }
        largest.sort_unstable_by(|a, b| b.cmp(a));
        for (_, bin, res) in largest {
            if self.map_bytes <= target {
                break;
            }
            let slot = &mut self.slots.get_mut(&bin).unwrap()[res];
            let mut map = slot.map.take().expect("listed map");
            self.map_bytes -= map.estimated_bytes();
            if self.windowed {
                self.map_bytes -= map.shard_storage_bytes();
                if self.spill_dir.is_none() {
                    let mut builder = tempfile::Builder::new();
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        builder.permissions(std::fs::Permissions::from_mode(0o700));
                    }
                    self.spill_dir = Some(match &self.directory {
                        Some(dir) => builder.tempdir_in(dir)?,
                        None => builder.tempdir()?,
                    });
                }
                slot.spills.reopen_in(self.spill_dir.as_ref().unwrap());
            }
            let records = map.take_sorted();
            self.active -= records.len();
            slot.spills.push_sorted(records)?;
        }
        Ok(())
    }

    /// Move the cells whose key lies above `horizon` to [`Self::done`], in slots that have
    /// not spilled.
    pub(crate) fn complete_above(&mut self, horizon: f64) {
        for (&bin, slots) in &mut self.slots {
            for (res, slot) in slots.iter_mut().enumerate() {
                if slot.spills.has_spilled() {
                    continue;
                }
                let Some(map) = &mut slot.map else { continue };
                let before = map.estimated_bytes();
                while let Some((cell, acc)) = map.pop_completed(horizon) {
                    self.active -= 1;
                    self.done.push((bin, res, cell, acc));
                }
                self.map_bytes = self.map_bytes - before + map.estimated_bytes();
            }
        }
    }

    /// Drain only the eligible prefix, in (bin, resolution, cell) order.
    /// Return whether the prefix is exhausted and the last bin visited.
    pub(crate) fn close_while(
        &mut self,
        closed: impl Fn(Bin) -> bool,
        rows: usize,
    ) -> Result<(bool, Option<Bin>)> {
        let mut last = None;
        let mut moved = 0;
        loop {
            if let Some(((bin, res), cells)) = &mut self.closing {
                last = Some(*bin);
                let next = match cells {
                    FinalCells::Memory(iter) => iter.next(),
                    FinalCells::Disk(reader) => reader.next_record()?,
                };
                match next {
                    Some((cell, acc)) => {
                        self.done.push((*bin, *res, cell, acc));
                        moved += 1;
                        if moved >= rows {
                            return Ok((false, last));
                        }
                    }
                    None => self.closing = None,
                }
                continue;
            }
            let Some(mut entry) = self.slots.first_entry() else {
                return Ok((true, last));
            };
            let bin = *entry.key();
            if !closed(bin) {
                return Ok((true, last));
            }
            last = Some(bin);
            let res = self.resolutions - entry.get().len();
            let Some(mut slot) = entry.get_mut().pop_front() else {
                entry.remove();
                continue;
            };
            let key = (bin, res);
            let rest = if let Some(mut map) = slot.map.take() {
                self.map_bytes -= map.estimated_bytes();
                if self.windowed {
                    self.map_bytes -= map.shard_storage_bytes();
                }
                let records = map.take_sorted();
                self.active -= records.len();
                records
            } else {
                Vec::new()
            };
            let cells = if slot.spills.has_spilled() {
                if !rest.is_empty() {
                    slot.spills.push_sorted(rest)?;
                }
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

    /// Read out every slot ([`Self::close_while`] over all bins).
    pub(crate) fn close_all(&mut self, rows: usize) -> Result<bool> {
        Ok(self.close_while(|_| true, rows)?.0)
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
        assert!(store.close_while(|bin| bin <= 59, usize::MAX).unwrap().0);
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
    fn thousands_of_idle_windows_release_maps_and_file_handles() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = CellStore::new(1, 64 * 1024, Some(dir.path()));
        store.enable_windows();
        for bin in 0..3600 {
            add(&mut store, bin, 0, 1, 1.0);
            store.spill_over_budget().unwrap();
        }
        assert!(store.spill_runs() > 3500);
        assert_eq!(
            store
                .slots
                .values()
                .filter(|slots| slots[0].map.is_some())
                .count(),
            store.open()
        );
        // Check only this store's files, even when tests run concurrently.
        #[cfg(target_os = "linux")]
        if let Ok(fds) = std::fs::read_dir("/proc/self/fd") {
            let root = dir.path().canonicalize().unwrap();
            assert!(!fds
                .flatten()
                .filter_map(|fd| fd.path().read_link().ok())
                .any(|file| file.starts_with(&root)));
        }
        assert_eq!(store.open_bins(), 3600);
        let mut expected = 0;
        loop {
            let all = store.close_all(17).unwrap();
            for row in drain(&mut store) {
                assert_eq!(row, (expected, 0, 1, 1.0));
                expected += 1;
            }
            if all {
                break;
            }
        }
        assert_eq!(expected, 3600);
        assert_eq!(
            (store.open_bins(), store.open(), store.map_bytes),
            (0, 0, 0)
        );
        drop(store);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }

    #[test]
    fn reopened_runs_merge_quantiles_and_classes() {
        use crate::aggregator::CategoricalAccumulator;

        let mut categories = CellStore::new(1, 256 * 1024, None);
        let mut continuous = CellStore::new(1, 256 * 1024, None);
        categories.enable_windows();
        continuous.enable_windows();
        for n in 0..3 {
            for cell in 0..1024 {
                categories.update(0, 0, cell, CategoricalAccumulator::new, |a| a.update(n));
                continuous.update(0, 0, cell, ContinuousAccumulator::with_quantiles, |a| {
                    a.update(n as f64)
                });
            }
            categories.spill_over_budget().unwrap();
            continuous.spill_over_budget().unwrap();
        }
        assert_eq!(categories.spill_runs(), 3);
        assert_eq!(continuous.spill_runs(), 3);
        assert!(categories.close_all(2048).unwrap());
        assert!(continuous.close_all(2048).unwrap());
        assert_eq!(categories.done.len(), 1024);
        assert_eq!(continuous.done.len(), 1024);
        for (_, _, _, a) in categories.done {
            for n in 0..3 {
                assert_eq!(a.get_class_count(n), 1.0);
            }
        }
        for (_, _, _, a) in continuous.done {
            assert_eq!(a.quantiles.unwrap().count(), 3.0);
            assert_eq!(a.sum, 3.0);
        }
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
        assert!(store.slots[&0][0].spills.has_spilled());
        assert!(!store.slots[&60][0].spills.has_spilled());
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
