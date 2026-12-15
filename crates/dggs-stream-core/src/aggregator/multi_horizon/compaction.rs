//! One-level logical child-to-parent compaction.
//!
//! Final cells are grouped by logical parent. A group emits its parent record
//! once all six (pentagon) or seven children have arrived. Otherwise it is
//! decomposed into child records when no sibling can still arrive: during
//! streaming, once the scanline horizon passes every logical child's southern
//! bound; at EOF, once the sorted stream passes the parent. Grouping is
//! logical, so a parent polygon is never assumed to cover its children.
//!
//! Pending groups are indexed by heaps so completion checks cost
//! O(log pending) per finished group instead of a scan per batch. Their
//! owned state is accounted in bytes; past the byte limit the groups closest
//! to completion are decomposed early. Early decomposition only forgoes
//! compaction: those children are emitted individually and their remaining
//! siblings can never form a complete group, so no parent duplicates them.

use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::grid::{GridKind, MAX_GRID_RESOLUTIONS};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};

use super::controller::HorizonStreamKernel;
use super::lifecycle::OutputBuffer;
use super::sharded_map::AccumulatorMerge;
use super::spill::table_bytes;
use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;

/// Which complete sibling groups compaction (`compact_children`) replaces by their parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CompactionRule {
    /// Every complete group, as one parent row whose statistics merge the children's
    /// (`compact = true`). The children's own values are not kept.
    #[default]
    Merge,
    /// Only complete groups whose children all hold one and the same value (continuous
    /// cells whose every sample has that value; categorical cells of that single class;
    /// every band, for multi-band scans) (`compact = 'identical'`). Each child's
    /// value-based statistics (mean, min, max, zero spread, quantiles, majority class)
    /// equal the parent's, so only the per-child `count` and `sum` are folded together.
    ///
    /// With a `compaction_tolerance`, continuous groups whose values all lie within it of
    /// each other compact too: each child's mean, min and max are then within the
    /// tolerance of the parent's.
    Identical,
}

impl CompactionRule {
    /// The accepted names, for error messages.
    pub const EXPECTED: &'static str = "true, false or 'identical'";

    /// Parse a user-facing `compact` value: `true`/`merge` or `identical`. `false`
    /// (`None`) turns compaction off.
    pub fn parse(value: &str) -> Option<Option<Self>> {
        match value.trim().to_ascii_lowercase().as_str() {
            "true" | "merge" | "on" | "yes" | "1" => Some(Some(Self::Merge)),
            "identical" | "lossless" => Some(Some(Self::Identical)),
            "false" | "off" | "no" | "0" | "none" => Some(None),
            _ => None,
        }
    }

    /// Whether `children`, a complete sibling group, may be replaced by its parent.
    /// Under [`Self::Identical`], every band's values across the whole group must lie
    /// within `tolerance` of each other (`0` asks for one identical value), and
    /// categorical cells must all hold one shared class whatever the tolerance.
    pub fn accepts<'a, A: AccumulatorMerge + 'a>(
        self,
        tolerance: f64,
        children: impl Iterator<Item = &'a A>,
    ) -> bool {
        match self {
            Self::Merge => true,
            Self::Identical => {
                let mut values = GroupValues::Empty;
                for child in children {
                    child.add_to_group_values(&mut values);
                    if matches!(values, GroupValues::Mixed) {
                        return false;
                    }
                }
                values.within(tolerance)
            }
        }
    }
}

/// The values a sibling group holds so far, for `compact = 'identical'`.
#[derive(Debug, Clone, PartialEq)]
pub enum GroupValues {
    /// No child added yet.
    Empty,
    /// Continuous values: the `(min, max)` of each band across the children so far.
    Ranges(Vec<(f64, f64)>),
    /// Categorical cells all holding this single class.
    Class(i64),
    /// The group cannot compact: a child without values in some band, holding several
    /// classes, or unlike its siblings.
    Mixed,
}

impl GroupValues {
    /// Add a continuous child whose band `band` of `bands` holds values in `[min, max]`.
    /// Call it for every band of the child. A band without values (`None`) makes the
    /// group mixed.
    pub fn add_range(&mut self, band: usize, bands: usize, range: Option<(f64, f64)>) {
        let Some((min, max)) = range.filter(|(lo, hi)| lo.is_finite() && hi.is_finite()) else {
            *self = Self::Mixed;
            return;
        };
        match self {
            Self::Empty => {
                let mut ranges = vec![(f64::INFINITY, f64::NEG_INFINITY); bands];
                ranges[band] = (min, max);
                *self = Self::Ranges(ranges);
            }
            Self::Ranges(ranges) if ranges.len() == bands => {
                let r = &mut ranges[band];
                *r = (r.0.min(min), r.1.max(max));
            }
            _ => *self = Self::Mixed,
        }
    }

    /// Add a categorical child holding the single class `class` (`None` for several or
    /// none).
    pub fn add_class(&mut self, class: Option<i64>) {
        *self = match (&*self, class) {
            (Self::Empty, Some(c)) => Self::Class(c),
            (Self::Class(prev), Some(c)) if *prev == c => Self::Class(c),
            _ => Self::Mixed,
        };
    }

    /// Whether the group may compact under `tolerance`.
    pub fn within(&self, tolerance: f64) -> bool {
        match self {
            Self::Ranges(ranges) => ranges
                .iter()
                .all(|&(min, max)| min <= max && max - min <= tolerance),
            Self::Class(_) => true,
            Self::Empty | Self::Mixed => false,
        }
    }
}

/// Maximum resolutions across supported grids (`0..=30`).
const RESOLUTIONS: usize = MAX_GRID_RESOLUTIONS;

/// Children of one logical parent awaiting completion.
struct Group<A> {
    parent_acc: A,
    children: Vec<(u64, A)>,
    child_res: u8,
    /// Southern bound of every logical child: once the horizon is south of
    /// it, no sibling can still be finalized.
    siblings_south: f64,
    /// Northernmost southern bound of any record this group may still emit.
    emit_south: f64,
    /// Owned bytes outside the pending table: child storage and heap state.
    bytes: usize,
}

impl<A: AccumulatorMerge> Group<A> {
    fn owned_bytes(&self) -> usize {
        self.children.capacity() * size_of::<(u64, A)>()
            + self.parent_acc.heap_bytes()
            + self
                .children
                .iter()
                .map(|(_, a)| a.heap_bytes())
                .sum::<usize>()
    }
}

/// Max-heap entry keyed by a latitude. Entries are invalidated lazily: an
/// entry is live only while its parent is pending with the same key.
#[derive(Clone, Copy)]
struct HeapEntry {
    lat: f64,
    parent: u64,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapEntry {}
impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.lat
            .total_cmp(&other.lat)
            .then(self.parent.cmp(&other.parent))
    }
}

/// Generic hierarchical child-to-parent compaction aggregator.
pub struct HierarchicalCompactor<K: HorizonStreamKernel> {
    grid: GridKind,
    enabled: bool,
    rule: CompactionRule,
    tolerance: f64,
    pending: HashMap<u64, Group<K::Accumulator>, CellIdBuildHasher>,
    /// Per child resolution, groups by `siblings_south`, northernmost first.
    completion: Vec<BinaryHeap<HeapEntry>>,
    /// Groups by `emit_south`, northernmost first.
    emit: BinaryHeap<HeapEntry>,
    /// Sum of `Group::bytes` over pending groups.
    group_bytes: usize,
    byte_limit: usize,
    forced_flushes: u64,
    peak_bytes: usize,
}

impl<K: HorizonStreamKernel> HierarchicalCompactor<K> {
    /// Initialize an H3 hierarchical compactor without a byte limit. Grid-aware
    /// callers use [`Self::with_grid_and_byte_limit`].
    pub fn new_h3(enabled: bool) -> Self {
        Self::with_grid_and_byte_limit(GridKind::H3, enabled, usize::MAX)
    }

    /// Initialize an H3 compactor that decomposes groups early once its
    /// estimated pending state exceeds `byte_limit`.
    pub fn with_h3_byte_limit(enabled: bool, byte_limit: usize) -> Self {
        Self::with_grid_and_byte_limit(GridKind::H3, enabled, byte_limit)
    }

    /// Initialize a compactor for `grid` with an optional `byte_limit`.
    pub fn with_grid_and_byte_limit(grid: GridKind, enabled: bool, byte_limit: usize) -> Self {
        Self {
            grid,
            enabled,
            rule: CompactionRule::Merge,
            tolerance: 0.0,
            pending: HashMap::with_hasher(CellIdBuildHasher),
            completion: (0..RESOLUTIONS).map(|_| BinaryHeap::new()).collect(),
            emit: BinaryHeap::new(),
            group_bytes: 0,
            byte_limit,
            forced_flushes: 0,
            peak_bytes: 0,
        }
    }

    /// Replace complete groups by their parent only as `rule` allows, within
    /// `tolerance` for [`CompactionRule::Identical`].
    pub fn with_rule(mut self, rule: CompactionRule, tolerance: f64) -> Self {
        self.rule = rule;
        self.tolerance = tolerance;
        self
    }

    /// Whether hierarchical child-to-parent compaction is active.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Number of incomplete parent cells currently pending compaction.
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// Whether no parent cells are currently pending.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Estimated bytes held by pending groups, their table and indexes.
    pub fn estimated_bytes(&self) -> usize {
        let heap_entries = self.emit.capacity()
            + self
                .completion
                .iter()
                .map(BinaryHeap::capacity)
                .sum::<usize>();
        table_bytes::<u64, Group<K::Accumulator>>(self.pending.capacity())
            + self.group_bytes
            + heap_entries * size_of::<HeapEntry>()
    }

    /// Highest `estimated_bytes` observed.
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes
    }

    /// Groups decomposed before completion to stay within the byte limit.
    pub fn forced_flushes(&self) -> u64 {
        self.forced_flushes
    }

    /// Clear all pending compaction state.
    pub fn clear(&mut self) {
        self.pending = HashMap::with_hasher(CellIdBuildHasher);
        self.completion
            .iter_mut()
            .for_each(|h| *h = BinaryHeap::new());
        self.emit = BinaryHeap::new();
        self.group_bytes = 0;
    }

    /// Push a final cell into its parent group, or straight to `output` when
    /// compaction is disabled or the cell has no parent. A complete group is
    /// emitted immediately as one parent record at resolution `R - 1`.
    pub fn push_cell(
        &mut self,
        kernel: &K,
        res_u8: u8,
        cell_u64: u64,
        acc: K::Accumulator,
        output: &mut OutputBuffer<K::Record>,
    ) {
        if !kernel.passes_filter(&acc) {
            return;
        }
        let grid = self.grid;
        let parent_info = self
            .enabled
            .then(|| grid.immediate_parent(cell_u64))
            .flatten()
            .filter(|&(parent_res, _)| parent_res + 1 == res_u8);
        let Some((parent_res, parent_u64)) = parent_info else {
            let actual_res = grid.resolution(cell_u64).unwrap_or(res_u8);
            kernel.buffer_record(actual_res, cell_u64, acc, output);
            return;
        };

        let siblings = grid.expected_immediate_children(parent_u64, parent_res);
        let group = match self.pending.entry(parent_u64) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let mut child_ids = Vec::with_capacity(siblings);
                grid.children_into(parent_u64, res_u8, &mut child_ids);
                let siblings_south = child_ids
                    .into_iter()
                    .map(|child| compute_cell_south_lat_for(grid, child))
                    .fold(f64::INFINITY, f64::min);
                self.completion[usize::from(res_u8) % RESOLUTIONS].push(HeapEntry {
                    lat: siblings_south,
                    parent: parent_u64,
                });
                entry.insert(Group {
                    parent_acc: kernel.new_parent_accumulator(),
                    children: Vec::with_capacity(siblings),
                    child_res: res_u8,
                    siblings_south,
                    emit_south: compute_cell_south_lat_for(grid, parent_u64),
                    bytes: 0,
                })
            }
        };
        group.parent_acc.merge(&acc);
        let cell_south = compute_cell_south_lat_for(grid, cell_u64);
        if cell_south > group.emit_south {
            group.emit_south = cell_south;
        }
        group.children.push((cell_u64, acc));
        self.emit.push(HeapEntry {
            lat: group.emit_south,
            parent: parent_u64,
        });

        if group.children.len() == siblings {
            let group = self.remove(parent_u64).unwrap();
            if self
                .rule
                .accepts(self.tolerance, group.children.iter().map(|(_, acc)| acc))
            {
                kernel.buffer_record(parent_res, parent_u64, group.parent_acc, output);
            } else {
                decompose(group, kernel, output);
            }
        } else {
            let bytes = group.owned_bytes();
            self.group_bytes = self.group_bytes - group.bytes + bytes;
            group.bytes = bytes;
        }
        self.compact_indexes();
        self.enforce_limit(kernel, output);
    }

    fn remove(&mut self, parent_u64: u64) -> Option<Group<K::Accumulator>> {
        let group = self.pending.remove(&parent_u64)?;
        self.group_bytes -= group.bytes;
        Some(group)
    }

    /// Decompose the group for `parent_u64`, if pending. Used when the sorted
    /// EOF stream has moved past that parent.
    pub fn flush_parent(
        &mut self,
        parent_u64: u64,
        kernel: &K,
        output: &mut OutputBuffer<K::Record>,
    ) {
        if let Some(group) = self.remove(parent_u64) {
            decompose(group, kernel, output);
        }
    }

    /// Decompose groups that can no longer gain a sibling because the horizon
    /// has passed all of their logical children. `streaming(child_res)` must be
    /// false for resolutions whose remaining cells arrive only at EOF. Stops
    /// once `output` holds at least `max_output_bytes`; later calls resume.
    pub fn flush_completed(
        &mut self,
        horizon: f64,
        streaming: impl Fn(u8) -> bool,
        kernel: &K,
        output: &mut OutputBuffer<K::Record>,
        max_output_bytes: usize,
    ) {
        for res in 0..RESOLUTIONS {
            if self.completion[res].is_empty() || !streaming(res as u8) {
                continue;
            }
            while let Some(&top) = self.completion[res].peek() {
                if top.lat <= horizon || output.estimated_bytes() >= max_output_bytes {
                    break;
                }
                self.completion[res].pop();
                if self.is_live_completion(res, top) {
                    self.flush_parent(top.parent, kernel, output);
                }
            }
        }
    }

    /// Decompose every group whose children are at `child_res`, after that
    /// resolution's final sorted stream has been consumed.
    pub fn flush_resolution(
        &mut self,
        child_res: u8,
        kernel: &K,
        output: &mut OutputBuffer<K::Record>,
    ) {
        let res = usize::from(child_res) % RESOLUTIONS;
        for entry in std::mem::take(&mut self.completion[res]).into_vec() {
            if self.is_live_completion(res, entry) {
                self.flush_parent(entry.parent, kernel, output);
            }
        }
    }

    /// Northernmost southern bound of any record still pending, or negative
    /// infinity. A published horizon must not pass it.
    pub fn pending_emit_south(&mut self) -> f64 {
        while let Some(&top) = self.emit.peek() {
            if self
                .pending
                .get(&top.parent)
                .is_some_and(|g| g.emit_south == top.lat)
            {
                return top.lat;
            }
            self.emit.pop();
        }
        f64::NEG_INFINITY
    }

    /// Flush all remaining pending parents at EOF, decomposing them into child records.
    pub fn flush_all(&mut self, kernel: &K, output: &mut OutputBuffer<K::Record>) {
        for (_, group) in self.pending.drain() {
            decompose(group, kernel, output);
        }
        self.clear();
    }

    fn is_live_completion(&self, res: usize, entry: HeapEntry) -> bool {
        self.pending.get(&entry.parent).is_some_and(|g| {
            usize::from(g.child_res) % RESOLUTIONS == res && g.siblings_south == entry.lat
        })
    }

    /// Rebuild the lazily invalidated heaps once stale entries dominate, so
    /// index memory stays proportional to pending groups.
    fn compact_indexes(&mut self) {
        let live = self.pending.len();
        let completion: usize = self.completion.iter().map(BinaryHeap::len).sum();
        if completion > 2 * live + 64 {
            for heap in &mut self.completion {
                heap.clear();
            }
            for (&parent, g) in &self.pending {
                self.completion[usize::from(g.child_res) % RESOLUTIONS].push(HeapEntry {
                    lat: g.siblings_south,
                    parent,
                });
            }
        }
        if self.emit.len() > 4 * live + 64 {
            self.emit = self
                .pending
                .iter()
                .map(|(&parent, g)| HeapEntry {
                    lat: g.emit_south,
                    parent,
                })
                .collect();
        }
    }

    /// Decompose the groups nearest completion until the estimate fits.
    fn enforce_limit(&mut self, kernel: &K, output: &mut OutputBuffer<K::Record>) {
        let mut bytes = self.estimated_bytes();
        self.peak_bytes = self.peak_bytes.max(bytes);
        if bytes <= self.byte_limit {
            return;
        }
        // Removals leave tombstones that can grow the table without adding
        // groups, and decomposing groups never shrinks it. Reclaim first so
        // excess capacity is not paid for with groups that could still compact.
        self.reclaim();
        bytes = self.estimated_bytes();
        while bytes > self.byte_limit && !self.pending.is_empty() {
            let Some((res, entry)) = self.next_to_complete() else {
                break;
            };
            self.completion[res].pop();
            self.flush_parent(entry.parent, kernel, output);
            self.forced_flushes += 1;
            bytes = self.estimated_bytes();
        }
        if bytes > self.byte_limit {
            self.reclaim();
        }
    }

    /// Release table capacity and stale heap entries left behind by removal.
    fn reclaim(&mut self) {
        self.pending.shrink_to_fit();
        self.compact_indexes();
        self.emit.shrink_to_fit();
        self.completion
            .iter_mut()
            .for_each(BinaryHeap::shrink_to_fit);
    }

    /// Live group with the northernmost `siblings_south` over all resolutions.
    fn next_to_complete(&mut self) -> Option<(usize, HeapEntry)> {
        let mut best: Option<(usize, HeapEntry)> = None;
        for res in 0..RESOLUTIONS {
            while let Some(&top) = self.completion[res].peek() {
                if self.is_live_completion(res, top) {
                    if best.is_none_or(|(_, b)| top > b) {
                        best = Some((res, top));
                    }
                    break;
                }
                self.completion[res].pop();
            }
        }
        best
    }
}

fn decompose<K: HorizonStreamKernel>(
    group: Group<K::Accumulator>,
    kernel: &K,
    output: &mut OutputBuffer<K::Record>,
) {
    for (cell_u64, acc) in group.children {
        kernel.buffer_record(group.child_res, cell_u64, acc, output);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::accumulator::ContinuousAccumulator;
    use crate::aggregator::horizon_streamer::compute_h3_cell_south_lat;
    use crate::aggregator::multi_horizon::continuous_streamer::ContinuousKernel;
    use h3o::{CellIndex, LatLng, Resolution};

    fn kernel() -> ContinuousKernel {
        ContinuousKernel {
            band: 1,
            spectral_formula: None,
            min_count: None,
            min_mean: None,
            max_mean: None,
            track_quantiles: false,
        }
    }

    /// Res-7 parents along a meridian, north to south, none at a pentagon.
    fn parents(n: usize) -> Vec<CellIndex> {
        let mut out: Vec<CellIndex> = Vec::new();
        let mut lat = 40.0;
        while out.len() < n {
            let cell = LatLng::new(lat, -100.0).unwrap().to_cell(Resolution::Seven);
            if out.last() != Some(&cell) && !cell.is_pentagon() {
                out.push(cell);
            }
            lat -= 0.005;
        }
        out
    }

    fn drain(
        output: &mut OutputBuffer<<ContinuousKernel as HorizonStreamKernel>::Record>,
    ) -> Vec<(u8, u64, f64)> {
        let mut records = Vec::new();
        output.drain_into(usize::MAX, |_, r| {
            records.push((r.resolution, r.cell_id, r.accumulator.count))
        });
        records
    }

    #[test]
    fn heap_completion_matches_scan_semantics() {
        let k = kernel();
        let mut compactor = HierarchicalCompactor::<ContinuousKernel>::new_h3(true);
        let mut output = OutputBuffer::with_capacity(16);
        let groups = parents(40);
        let mut south = HashMap::new();
        let mut emit_south = f64::NEG_INFINITY;
        for parent in &groups {
            // Six of seven children: never complete.
            let children: Vec<CellIndex> = parent.children(Resolution::Eight).collect();
            south.insert(
                u64::from(*parent),
                children
                    .iter()
                    .map(|c| compute_h3_cell_south_lat((*c).into()))
                    .fold(f64::INFINITY, f64::min),
            );
            emit_south = emit_south.max(compute_h3_cell_south_lat((*parent).into()));
            for child in &children[..6] {
                emit_south = emit_south.max(compute_h3_cell_south_lat((*child).into()));
                compactor.push_cell(
                    &k,
                    8,
                    (*child).into(),
                    ContinuousAccumulator::new(1.0),
                    &mut output,
                );
            }
        }
        assert!(output.is_empty());
        assert_eq!(compactor.pending_emit_south(), emit_south);

        let mut lats: Vec<f64> = south.values().copied().collect();
        lats.sort_by(f64::total_cmp);
        let horizon = lats[lats.len() / 2];
        compactor.flush_completed(horizon, |_| true, &k, &mut output, usize::MAX);
        let flushed: std::collections::HashSet<u64> = drain(&mut output)
            .into_iter()
            .map(|(_, cell, _)| {
                u64::from(
                    CellIndex::try_from(cell)
                        .unwrap()
                        .parent(Resolution::Seven)
                        .unwrap(),
                )
            })
            .collect();
        let expected: std::collections::HashSet<u64> = south
            .iter()
            .filter(|(_, &s)| s > horizon)
            .map(|(&p, _)| p)
            .collect();
        assert_eq!(flushed, expected);
        assert_eq!(compactor.len(), groups.len() - expected.len());

        // Non-streaming resolutions are never flushed by the horizon.
        compactor.flush_completed(f64::NEG_INFINITY, |_| false, &k, &mut output, usize::MAX);
        assert!(output.is_empty());

        // An output cap stops flushing early; later calls resume.
        compactor.flush_completed(f64::NEG_INFINITY, |_| true, &k, &mut output, 1);
        assert_eq!(output.len(), 6);
        compactor.flush_completed(f64::NEG_INFINITY, |_| true, &k, &mut output, usize::MAX);
        assert!(compactor.is_empty());
        assert_eq!(compactor.pending_emit_south(), f64::NEG_INFINITY);
    }

    #[test]
    fn byte_limit_decomposes_groups_and_preserves_every_cell() {
        let k = kernel();
        let limit = 16 * 1024;
        let mut compactor =
            HierarchicalCompactor::<ContinuousKernel>::with_h3_byte_limit(true, limit);
        let mut output = OutputBuffer::with_capacity(16);
        let groups = parents(400);
        let mut pushed = 0;
        for (i, parent) in groups.iter().enumerate() {
            let children: Vec<CellIndex> = parent.children(Resolution::Eight).collect();
            // Every fifth group is complete and should still compact when it
            // fits; the rest stay pending until forced out.
            let n = if i % 5 == 0 { 7 } else { 6 };
            for child in &children[..n] {
                compactor.push_cell(
                    &k,
                    8,
                    (*child).into(),
                    ContinuousAccumulator::new(1.0),
                    &mut output,
                );
                pushed += 1;
                assert!(
                    compactor.estimated_bytes() <= limit,
                    "{}",
                    compactor.estimated_bytes()
                );
            }
        }
        assert!(compactor.forced_flushes() > 0);
        compactor.flush_all(&k, &mut output);
        let records = drain(&mut output);
        let total: f64 = records.iter().map(|r| r.2).sum();
        assert_eq!(total, pushed as f64, "every sample emitted once");
        let mut seen = std::collections::HashSet::new();
        for (res, cell, count) in &records {
            assert!(seen.insert(*cell), "duplicate {cell:x}");
            if *res == 7 {
                assert_eq!(*count, 7.0, "only complete groups compact");
            }
        }
        assert!(
            records.iter().any(|r| r.0 == 7),
            "complete groups still compact"
        );
        for (_, cell, _) in &records {
            let c = CellIndex::try_from(*cell).unwrap();
            if c.resolution() == Resolution::Eight {
                let parent = u64::from(c.parent(Resolution::Seven).unwrap());
                assert!(!seen.contains(&parent), "child and parent both emitted");
            }
        }
    }

    #[test]
    fn compaction_rule_parses_and_accepts_only_identical_children() {
        assert_eq!(
            CompactionRule::parse("TRUE"),
            Some(Some(CompactionRule::Merge))
        );
        assert_eq!(
            CompactionRule::parse(" identical "),
            Some(Some(CompactionRule::Identical))
        );
        assert_eq!(CompactionRule::parse("false"), Some(None));
        assert_eq!(CompactionRule::parse("maybe"), None);

        let constant = |v: f64| ContinuousAccumulator::new(v);
        let mut spread = ContinuousAccumulator::new(1.0);
        spread.update(2.0);
        let same = [constant(3.0), constant(3.0), constant(3.0)];
        let mixed = [constant(3.0), constant(4.0), constant(3.0)];
        let uneven = [constant(1.0), spread.clone(), constant(1.0)];
        for rule in [CompactionRule::Merge, CompactionRule::Identical] {
            assert!(rule.accepts(0.0, same.iter()));
        }
        assert!(CompactionRule::Merge.accepts(0.0, mixed.iter()));
        assert!(!CompactionRule::Identical.accepts(0.0, mixed.iter()));
        assert!(!CompactionRule::Identical.accepts(0.0, uneven.iter()));
        assert!(
            !CompactionRule::Identical.accepts(0.0, std::iter::empty::<&ContinuousAccumulator>())
        );

        // A tolerance bounds the spread of the whole group, not each child's distance
        // from the first: 3, 4 and 5 span 2.
        let spaced = [constant(3.0), constant(4.0), constant(5.0)];
        assert!(CompactionRule::Identical.accepts(1.0, mixed.iter()));
        assert!(!CompactionRule::Identical.accepts(1.0, spaced.iter()));
        assert!(CompactionRule::Identical.accepts(2.0, spaced.iter()));
        // A child's own spread counts too: [1, 2] spans 1.
        assert!(!CompactionRule::Identical.accepts(0.5, uneven.iter()));
        assert!(CompactionRule::Identical.accepts(1.0, uneven.iter()));
        // A child without values never compacts, whatever the tolerance.
        let empty = [constant(3.0), ContinuousAccumulator::default()];
        assert!(!CompactionRule::Identical.accepts(f64::MAX, empty.iter()));

        // Different counts, one value: lossless for every value-based statistic.
        let mut heavy = ContinuousAccumulator::new(3.0);
        heavy.update(3.0);
        assert!(CompactionRule::Identical.accepts(0.0, [constant(3.0), heavy].iter()));
    }

    #[test]
    fn classes_ignore_the_tolerance() {
        let class = |c: i64| {
            let mut acc = crate::aggregator::categorical::CategoricalAccumulator::new();
            acc.update(c);
            acc
        };
        let same = [class(4), class(4)];
        let neighbours = [class(4), class(5)];
        assert!(CompactionRule::Identical.accepts(0.0, same.iter()));
        // Codes 4 and 5 are different classes, not values 1 apart.
        assert!(!CompactionRule::Identical.accepts(10.0, neighbours.iter()));
        let mut two = class(4);
        two.update(5);
        assert!(!CompactionRule::Identical.accepts(10.0, [class(4), two].iter()));
    }

    #[test]
    fn group_values_track_every_band() {
        let mut values = GroupValues::Empty;
        values.add_range(0, 2, Some((1.0, 1.0)));
        values.add_range(1, 2, Some((10.0, 10.5)));
        values.add_range(0, 2, Some((1.2, 1.2)));
        values.add_range(1, 2, Some((10.0, 10.0)));
        assert_eq!(values, GroupValues::Ranges(vec![(1.0, 1.2), (10.0, 10.5)]));
        assert!(!values.within(0.3));
        assert!(values.within(0.5));
        values.add_range(1, 2, None);
        assert_eq!(values, GroupValues::Mixed);
        assert!(!values.within(f64::MAX));
    }

    #[test]
    fn identical_rule_decomposes_mixed_complete_groups() {
        let k = kernel();
        let mut compactor = HierarchicalCompactor::<ContinuousKernel>::new_h3(true)
            .with_rule(CompactionRule::Identical, 0.0);
        let mut output = OutputBuffer::with_capacity(16);
        let groups = parents(2);
        for (i, parent) in groups.iter().enumerate() {
            for (j, child) in parent.children(Resolution::Eight).enumerate() {
                // The first group is uniform, the second has one differing child.
                let value = if i == 1 && j == 3 { 9.0 } else { 5.0 };
                compactor.push_cell(
                    &k,
                    8,
                    child.into(),
                    ContinuousAccumulator::new(value),
                    &mut output,
                );
            }
        }
        let records = drain(&mut output);
        assert_eq!(records.len(), 1 + 7);
        assert_eq!(records[0], (7, u64::from(groups[0]), 7.0));
        assert!(records[1..].iter().all(|r| r.0 == 8));
        assert!(compactor.is_empty());
    }

    #[test]
    fn a5_four_child_compaction_emits_parent() {
        let k = kernel();
        let mut compactor = HierarchicalCompactor::<ContinuousKernel>::with_grid_and_byte_limit(
            GridKind::A5,
            true,
            usize::MAX,
        );
        let mut output = OutputBuffer::with_capacity(16);
        let parent = GridKind::A5.cell_at(37.7749, -122.4194, 9).unwrap();
        let mut children = Vec::new();
        GridKind::A5.children_into(parent, 10, &mut children);
        assert_eq!(children.len(), 4);

        for &child in &children[..3] {
            compactor.push_cell(&k, 10, child, ContinuousAccumulator::new(2.0), &mut output);
            assert!(output.is_empty());
        }
        compactor.push_cell(
            &k,
            10,
            children[3],
            ContinuousAccumulator::new(2.0),
            &mut output,
        );
        let records = drain(&mut output);
        assert_eq!(records, vec![(9, parent, 4.0)]);
    }

    #[test]
    fn nested_grid_four_child_compaction_emits_parent() {
        let k = kernel();
        for grid in [GridKind::S2, GridKind::Healpix] {
            let mut compactor = HierarchicalCompactor::<ContinuousKernel>::with_grid_and_byte_limit(
                grid,
                true,
                usize::MAX,
            );
            let mut output = OutputBuffer::with_capacity(16);
            let parent = grid.cell_at(37.7749, -122.4194, 9).unwrap();
            let mut children = Vec::new();
            grid.children_into(parent, 10, &mut children);
            assert_eq!(children.len(), 4, "{grid}");

            for &child in &children[..3] {
                compactor.push_cell(&k, 10, child, ContinuousAccumulator::new(2.0), &mut output);
                assert!(output.is_empty());
            }
            compactor.push_cell(
                &k,
                10,
                children[3],
                ContinuousAccumulator::new(2.0),
                &mut output,
            );
            assert_eq!(drain(&mut output), vec![(9, parent, 4.0)], "{grid}");
        }
    }
}
