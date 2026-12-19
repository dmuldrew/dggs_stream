//! Child-to-parent compaction of finished `interpolate` and `overlay` cells.
//!
//! The same logical, one-level rule as the center-assignment compactor
//! ([`crate::aggregator::multi_horizon::compaction`]): finished cells are grouped by their
//! immediate parent, and a group whose six (H3 pentagon), seven, four or five children
//! have all been emitted becomes one parent record whose state is the merge of its
//! children's. A group missing a child is decomposed into its children once no sibling can
//! still arrive: when no unread block can reach any logical child and no child is still
//! pending in the stream, past the byte limit, or at the end of the scan. Blocks are
//! tested by latitude first, then by a lon/lat box around the group
//! ([`TransferBlocks::reaches`](super::source::TransferBlocks::reaches)), so tiles side by
//! side, read one after the other, do not hold each other's groups.
//!
//! Decomposing early only forgoes compaction: a sibling arriving later starts a group that
//! can never complete, so it is emitted on its own and no parent duplicates a child.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, VecDeque};

use super::source::ReachBox;
use super::TransferAccumulator;
use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
use crate::aggregator::multi_horizon::compaction::GroupValues;
use crate::aggregator::multi_horizon::CompactionRule;
use crate::grid::GridKind;

/// Children of one logical parent awaiting completion.
struct Group<A> {
    children: Vec<(u64, A)>,
    child_res: u8,
    /// Southern bound of every logical child: once the unread blocks lie south of it,
    /// no sibling can gain pixels.
    siblings_south: f64,
    /// A box holding every logical child.
    area: ReachBox,
    /// Bytes the group owns outside the table.
    bytes: usize,
}

/// Max-heap entry keyed by `siblings_south`, northernmost first. Live only while its
/// parent is pending.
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

/// Groups finished transfer cells by parent and emits complete groups as parents.
pub(super) struct TransferCompactor<A> {
    grid: GridKind,
    rule: CompactionRule,
    tolerance: f64,
    pending: HashMap<u64, Group<A>, CellIdBuildHasher>,
    completion: BinaryHeap<HeapEntry>,
    /// Entries past the latitude test that an unread run of blocks can still reach, by
    /// the block index at which that run is fully read. Out of `completion` meanwhile.
    blocked: BinaryHeap<(Reverse<usize>, HeapEntry)>,
    /// Records ready to drain, in emission order.
    ready: VecDeque<(u8, u64, A)>,
    group_bytes: usize,
    byte_limit: usize,
    forced_flushes: u64,
    children_scratch: Vec<u64>,
}

impl<A: TransferAccumulator> TransferCompactor<A> {
    /// A compactor for `grid` that decomposes the groups nearest completion once their
    /// estimated state exceeds `byte_limit`.
    pub(super) fn new(
        grid: GridKind,
        rule: CompactionRule,
        tolerance: f64,
        byte_limit: usize,
    ) -> Self {
        debug_assert!(A::SUPPORTS_MERGE);
        Self {
            grid,
            rule,
            tolerance,
            pending: HashMap::with_hasher(CellIdBuildHasher),
            completion: BinaryHeap::new(),
            blocked: BinaryHeap::new(),
            ready: VecDeque::new(),
            group_bytes: 0,
            byte_limit,
            forced_flushes: 0,
            children_scratch: Vec::new(),
        }
    }

    /// Records ready to drain.
    pub(super) fn ready_len(&self) -> usize {
        self.ready.len()
    }

    /// The next ready record.
    pub(super) fn pop_ready(&mut self) -> Option<(u8, u64, A)> {
        self.ready.pop_front()
    }

    /// Whether nothing is held: no ready record and no pending group.
    pub(super) fn is_empty(&self) -> bool {
        self.ready.is_empty() && self.pending.is_empty()
    }

    /// Groups waiting for a sibling.
    #[cfg(test)]
    pub(super) fn pending_groups(&self) -> usize {
        self.pending.len()
    }

    /// Groups decomposed before completion to stay within the byte limit.
    #[cfg(test)]
    pub(super) fn forced_flushes(&self) -> u64 {
        self.forced_flushes
    }

    /// Estimated bytes held by pending groups, their table and index.
    pub(super) fn estimated_bytes(&self) -> usize {
        self.pending.capacity() * (size_of::<u64>() + size_of::<Group<A>>() + 1)
            + self.group_bytes
            + self.completion.capacity() * size_of::<HeapEntry>()
            + self.blocked.capacity() * size_of::<(Reverse<usize>, HeapEntry)>()
    }

    /// Add a finished cell at `res`. A cell completing its group emits the parent.
    pub(super) fn push(&mut self, res: u8, cell: u64, acc: A) {
        let grid = self.grid;
        let Some((parent_res, parent)) = grid
            .immediate_parent(cell)
            .filter(|&(parent_res, _)| parent_res + 1 == res)
        else {
            self.ready.push_back((res, cell, acc));
            return;
        };
        let siblings = grid.expected_immediate_children(parent, parent_res);
        let group = match self.pending.entry(parent) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                grid.children_into(parent, res, &mut self.children_scratch);
                let siblings_south = self
                    .children_scratch
                    .iter()
                    .map(|&child| compute_cell_south_lat_for(grid, child))
                    .fold(f64::INFINITY, f64::min);
                self.completion.push(HeapEntry {
                    lat: siblings_south,
                    parent,
                });
                // Every child lies within a cell diameter of a point of its parent.
                let radius = (grid.spec().max_cell_diameter_km(parent_res)
                    + grid.spec().max_cell_diameter_km(res))
                    / 111.0;
                let area = match grid.center_lat_lng(parent) {
                    Some((lat, lon)) => ReachBox::around(lat, lon, radius),
                    None => ReachBox {
                        south: -90.0,
                        north: 90.0,
                        lon: None,
                    },
                };
                entry.insert(Group {
                    children: Vec::with_capacity(siblings),
                    child_res: res,
                    siblings_south,
                    area,
                    bytes: 0,
                })
            }
        };
        // A group completes on distinct children: a repeated cell merges into its record
        // rather than standing in for a missing sibling.
        match group.children.iter_mut().find(|(c, _)| *c == cell) {
            Some((_, existing)) => existing.merge_from(&acc),
            None => group.children.push((cell, acc)),
        }
        if group.children.len() == siblings {
            if !Self::accepts(self.rule, self.tolerance, &group.children) {
                self.decompose(parent);
                return;
            }
            let group = self.remove(parent).expect("pending group");
            let mut children = group.children.into_iter();
            let (_, mut merged) = children.next().expect("complete group has children");
            for (_, acc) in children {
                merged.merge_from(&acc);
            }
            self.ready.push_back((parent_res, parent, merged));
        } else {
            let bytes = group.children.capacity() * size_of::<(u64, A)>()
                + group
                    .children
                    .iter()
                    .map(|(_, a)| a.heap_bytes())
                    .sum::<usize>();
            self.group_bytes = self.group_bytes - group.bytes + bytes;
            group.bytes = bytes;
        }
        self.compact_index();
        self.enforce_limit();
    }

    /// Decompose the groups whose logical children all lie north of `bound` (the
    /// northernmost latitude a cell of the current tile's unread blocks can reach) and
    /// that no other unread block `reaches` either, unless one of their children is
    /// still `in_progress` in the stream. `next` is the number of blocks read so far.
    ///
    /// `reaches` returns the block index after which to ask again about a group some
    /// unread block can reach (see
    /// [`TransferBlocks::reaches`](super::source::TransferBlocks::reaches)).
    pub(super) fn flush_passed(
        &mut self,
        next: usize,
        bound: f64,
        reaches: impl Fn(&ReachBox) -> Option<usize>,
        in_progress: impl Fn(u8, u64) -> bool,
    ) {
        while self
            .blocked
            .peek()
            .is_some_and(|&(Reverse(at), _)| at <= next)
        {
            let (_, entry) = self.blocked.pop().unwrap();
            self.completion.push(entry);
        }
        let mut deferred = Vec::new();
        while let Some(&top) = self.completion.peek() {
            if top.lat <= bound {
                break;
            }
            self.completion.pop();
            let Some(group) = self.pending.get(&top.parent) else {
                continue;
            };
            if group.siblings_south != top.lat {
                continue;
            }
            if let Some(recheck) = reaches(&group.area) {
                self.blocked.push((Reverse(recheck.max(next + 1)), top));
                continue;
            }
            let child_res = group.child_res;
            self.grid
                .children_into(top.parent, child_res, &mut self.children_scratch);
            let waiting = self.children_scratch.iter().any(|&child| {
                !group.children.iter().any(|&(c, _)| c == child) && in_progress(child_res, child)
            });
            if waiting {
                deferred.push(top);
            } else {
                self.decompose(top.parent);
            }
        }
        self.completion.extend(deferred);
        // Moving entries between heaps can grow one without shrinking the other.
        self.enforce_limit();
    }

    /// Decompose every pending group: the scan has ended.
    pub(super) fn flush_all(&mut self) {
        let mut parents: Vec<u64> = self.pending.keys().copied().collect();
        // Deterministic order, independent of the table's iteration order.
        parents.sort_unstable();
        for parent in parents {
            self.decompose(parent);
        }
        self.pending = HashMap::with_hasher(CellIdBuildHasher);
        self.completion = BinaryHeap::new();
        self.blocked = BinaryHeap::new();
        self.group_bytes = 0;
    }

    /// Whether a complete group may become its parent under the rule.
    fn accepts(rule: CompactionRule, tolerance: f64, children: &[(u64, A)]) -> bool {
        match rule {
            CompactionRule::Merge => true,
            CompactionRule::Identical => {
                let mut values = GroupValues::Empty;
                for (_, child) in children {
                    child.add_to_group_values(&mut values);
                    if matches!(values, GroupValues::Mixed) {
                        return false;
                    }
                }
                values.within(tolerance)
            }
        }
    }

    fn remove(&mut self, parent: u64) -> Option<Group<A>> {
        let group = self.pending.remove(&parent)?;
        self.group_bytes -= group.bytes;
        Some(group)
    }

    fn decompose(&mut self, parent: u64) {
        if let Some(group) = self.remove(parent) {
            let res = group.child_res;
            self.ready.extend(
                group
                    .children
                    .into_iter()
                    .map(|(cell, acc)| (res, cell, acc)),
            );
        }
    }

    /// Rebuild the lazily invalidated heap once stale entries dominate.
    fn compact_index(&mut self) {
        if self.completion.len() + self.blocked.len() > 2 * self.pending.len() + 64 {
            // Every pending group goes back into the heap, blocked or not.
            self.blocked = BinaryHeap::new();
            self.completion = self
                .pending
                .iter()
                .map(|(&parent, g)| HeapEntry {
                    lat: g.siblings_south,
                    parent,
                })
                .collect();
        }
    }

    /// Decompose the groups nearest completion until the estimate fits.
    fn enforce_limit(&mut self) {
        if self.estimated_bytes() <= self.byte_limit {
            return;
        }
        self.pending.shrink_to_fit();
        // Blocked groups are decomposed in the same order as the rest.
        self.completion.extend(
            std::mem::take(&mut self.blocked)
                .into_iter()
                .map(|(_, entry)| entry),
        );
        self.compact_index();
        self.completion.shrink_to_fit();
        while self.estimated_bytes() > self.byte_limit && !self.pending.is_empty() {
            let Some(top) = self.completion.pop() else {
                break;
            };
            if self
                .pending
                .get(&top.parent)
                .is_some_and(|g| g.siblings_south == top.lat)
            {
                self.decompose(top.parent);
                self.forced_flushes += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::accumulator::ContinuousAccumulator;

    fn drain(c: &mut TransferCompactor<ContinuousAccumulator>) -> Vec<(u8, u64, f64)> {
        std::iter::from_fn(|| c.pop_ready())
            .map(|(res, cell, acc)| (res, cell, acc.count))
            .collect()
    }

    fn children(grid: GridKind, parent: u64, res: u8) -> Vec<u64> {
        let mut out = Vec::new();
        grid.children_into(parent, res, &mut out);
        out
    }

    #[test]
    fn complete_groups_emit_their_merged_parent_on_every_grid() {
        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let parent = grid.cell_at(37.7749, -122.4194, 7).unwrap();
            let kids = children(grid, parent, 8);
            let mut c = TransferCompactor::<ContinuousAccumulator>::new(
                grid,
                CompactionRule::Merge,
                0.0,
                usize::MAX,
            );
            for (i, &kid) in kids.iter().enumerate() {
                c.push(8, kid, ContinuousAccumulator::new(i as f64));
                if i + 1 < kids.len() {
                    assert_eq!(c.ready_len(), 0, "{grid}");
                }
            }
            let parent_rows = drain(&mut c);
            assert_eq!(parent_rows, vec![(7, parent, kids.len() as f64)], "{grid}");
            assert!(c.is_empty());
        }
    }

    #[test]
    fn a_repeated_child_never_completes_its_group() {
        let grid = GridKind::H3;
        let parent = grid.cell_at(40.0, -100.0, 7).unwrap();
        let kids = children(grid, parent, 8);
        let mut c = TransferCompactor::<ContinuousAccumulator>::new(
            grid,
            CompactionRule::Merge,
            0.0,
            usize::MAX,
        );
        // As many records as siblings, but one child arrives twice and another never.
        for &kid in kids[1..].iter().chain(std::iter::once(&kids[1])) {
            c.push(8, kid, ContinuousAccumulator::new(1.0));
        }
        assert_eq!(c.ready_len(), 0, "no parent from a repeated child");
        c.flush_all();
        let mut rows = drain(&mut c);
        rows.sort_by_key(|&(_, cell, _)| cell);
        let mut expected: Vec<_> = kids[1..]
            .iter()
            .map(|&kid| (8, kid, if kid == kids[1] { 2.0 } else { 1.0 }))
            .collect();
        expected.sort_by_key(|&(_, cell, _)| cell);
        assert_eq!(rows, expected);
    }

    #[test]
    fn incomplete_groups_wait_for_the_horizon_and_pending_siblings() {
        let grid = GridKind::H3;
        let parent = grid.cell_at(40.0, -100.0, 7).unwrap();
        let kids = children(grid, parent, 8);
        let mut c = TransferCompactor::<ContinuousAccumulator>::new(
            grid,
            CompactionRule::Merge,
            0.0,
            usize::MAX,
        );
        for &kid in &kids[1..] {
            c.push(8, kid, ContinuousAccumulator::new(1.0));
        }
        // Unread blocks may still reach the children.
        c.flush_passed(0, 90.0, |_| None, |_, _| false);
        assert_eq!(c.ready_len(), 0);
        // Past the horizon, but the missing child is still pending in the stream.
        c.flush_passed(
            0,
            f64::NEG_INFINITY,
            |_| None,
            |res, cell| res == 8 && cell == kids[0],
        );
        assert_eq!(c.ready_len(), 0);
        // Nothing can bring the missing child: the group falls apart into its children.
        c.flush_passed(0, f64::NEG_INFINITY, |_| None, |_, _| false);
        let rows = drain(&mut c);
        assert_eq!(rows.len(), kids.len() - 1);
        assert!(rows.iter().all(|r| r.0 == 8 && r.2 == 1.0));
        // A late sibling never forms a parent with the children already emitted.
        c.push(8, kids[0], ContinuousAccumulator::new(1.0));
        c.flush_all();
        assert_eq!(drain(&mut c), vec![(8, kids[0], 1.0)]);
    }

    #[test]
    fn parking_groups_respects_the_byte_limit() {
        let grid = GridKind::H3;
        let mut c = TransferCompactor::new(grid, CompactionRule::Merge, 0.0, usize::MAX);
        for i in 0..64 {
            let parent = grid.cell_at(40.0 - f64::from(i) * 0.1, -100.0, 7).unwrap();
            c.push(
                8,
                children(grid, parent, 8)[0],
                ContinuousAccumulator::new(1.0),
            );
        }
        assert_eq!(c.pending_groups(), 64);
        c.byte_limit = c.estimated_bytes();
        c.flush_passed(0, f64::NEG_INFINITY, |_| Some(10), |_, _| false);
        assert!(c.estimated_bytes() <= c.byte_limit);
        c.flush_all();
        assert_eq!(drain(&mut c).len(), 64);
    }

    #[test]
    fn byte_limit_decomposes_early_without_losing_cells() {
        let grid = GridKind::H3;
        let mut c = TransferCompactor::<ContinuousAccumulator>::new(
            grid,
            CompactionRule::Merge,
            0.0,
            8 * 1024,
        );
        let mut pushed = 0usize;
        let mut lat = 40.0;
        let mut last = 0;
        let mut groups = 0;
        while groups < 300 {
            let parent = grid.cell_at(lat, -100.0, 7).unwrap();
            lat -= 0.01;
            if parent == last {
                continue;
            }
            last = parent;
            groups += 1;
            let kids = children(grid, parent, 8);
            let n = if groups % 5 == 0 {
                kids.len()
            } else {
                kids.len() - 1
            };
            for &kid in &kids[..n] {
                c.push(8, kid, ContinuousAccumulator::new(1.0));
                pushed += 1;
                assert!(c.estimated_bytes() <= 8 * 1024, "{}", c.estimated_bytes());
            }
        }
        assert!(c.forced_flushes() > 0);
        c.flush_all();
        let rows = drain(&mut c);
        let total: f64 = rows.iter().map(|r| r.2).sum();
        assert_eq!(total, pushed as f64);
        let mut seen = std::collections::HashSet::new();
        assert!(rows.iter().all(|r| seen.insert(r.1)), "no duplicates");
        assert!(
            rows.iter().any(|r| r.0 == 7),
            "complete groups still compact"
        );
    }
}
