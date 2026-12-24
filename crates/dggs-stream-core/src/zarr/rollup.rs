//! Coarser HEALPix and S2 cells built from the finest level of an overlay scan.

use std::collections::HashMap;

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::grid::GridKind;

/// One cell's statistics for one time step, and the area its pixels cover.
pub(super) type Part = (ContinuousAccumulator, f64);

/// A cell some of whose children have arrived.
struct Open {
    /// One entry per time step.
    parts: Vec<Part>,
    /// Children merged so far.
    seen: u64,
}

struct Level {
    res: u8,
    /// Children a cell has at the next finer level kept.
    children: u64,
    /// The cell the last child belonged to. Children mostly arrive together, so most
    /// cells complete here without entering `open`.
    current: Option<(u64, Open)>,
    open: HashMap<u64, Open, CellIdBuildHasher>,
}

/// Merges finished cells of the finest level into each coarser one, which takes the
/// states of its children at the level below. A cell is passed on once all its children
/// have arrived, so only cells at the edge of the scanned area, or at the edge of the
/// data, are held until the end.
pub(super) struct RollUp {
    grid: GridKind,
    /// Weigh each finest cell by its valid share instead of by its pixels.
    equal_area: bool,
    /// Finest first.
    levels: Vec<Level>,
    /// Emptied `Open::parts` for reuse.
    spare: Vec<Vec<Part>>,
}

/// `acc` reweighted to count as the fraction of its cell with valid data, and the whole
/// cell as covered: its mean and second moment stay, its count and sum become areas.
fn valid_share(acc: &ContinuousAccumulator, covered: f64) -> Part {
    let mut share = acc.clone();
    if acc.count > 0.0 {
        let scale = (acc.count / covered).min(1.0) / acc.count;
        share.count *= scale;
        share.sum *= scale;
        share.m2 *= scale;
        share.sum_w2 *= scale * scale;
    }
    (share, 1.0)
}

impl RollUp {
    /// Roll `finest` up into each of `coarser`, distinct levels in any order.
    pub(super) fn new(grid: GridKind, finest: u8, coarser: &[u8], equal_area: bool) -> Self {
        let mut sorted = coarser.to_vec();
        sorted.sort_unstable_by(|a, b| b.cmp(a));
        let mut below = finest;
        let levels = sorted
            .into_iter()
            .map(|res| {
                // Both grids split every cell into 4 per level.
                let children = 1u64 << (2 * (below - res)).min(63);
                below = res;
                Level {
                    res,
                    children,
                    current: None,
                    open: HashMap::default(),
                }
            })
            .collect();
        Self {
            grid,
            equal_area,
            levels,
            spare: Vec::new(),
        }
    }

    /// Add a finished cell of the finest level, once per cell; `emit` receives the
    /// coarser cells this completes.
    pub(super) fn add<'a>(
        &mut self,
        cell: u64,
        parts: impl Iterator<Item = (&'a ContinuousAccumulator, f64)>,
        emit: &mut impl FnMut(u8, u64, &[Part]),
    ) {
        let done = if self.equal_area {
            let parts: Vec<Part> = parts.map(|(acc, area)| valid_share(acc, area)).collect();
            self.merge(0, cell, parts.iter().map(|(acc, area)| (acc, *area)))
        } else {
            self.merge(0, cell, parts)
        };
        if let Some((parent, done)) = done {
            self.complete(0, parent, done, emit);
        }
    }

    /// Emit the cells still waiting for children, which hold all there is of them.
    pub(super) fn finish(&mut self, emit: &mut impl FnMut(u8, u64, &[Part])) {
        for index in 0..self.levels.len() {
            let level = &mut self.levels[index];
            let mut rest: Vec<(u64, Open)> = level.open.drain().collect();
            rest.extend(level.current.take());
            rest.sort_unstable_by_key(|&(cell, _)| cell);
            for (cell, open) in rest {
                self.complete(index, cell, open, emit);
            }
        }
    }

    /// Emit a finished cell of level `index`, and the coarser ones it completes.
    fn complete(
        &mut self,
        mut index: usize,
        mut cell: u64,
        mut open: Open,
        emit: &mut impl FnMut(u8, u64, &[Part]),
    ) {
        loop {
            emit(self.levels[index].res, cell, &open.parts);
            index += 1;
            let next = if index < self.levels.len() {
                self.merge(
                    index,
                    cell,
                    open.parts.iter().map(|(acc, area)| (acc, *area)),
                )
            } else {
                None
            };
            open.parts.clear();
            self.spare.push(open.parts);
            match next {
                Some(done) => (cell, open) = done,
                None => return,
            }
        }
    }

    /// Merge `child` into its parent at level `index`; returns the parent once complete.
    fn merge<'a>(
        &mut self,
        index: usize,
        child: u64,
        parts: impl Iterator<Item = (&'a ContinuousAccumulator, f64)>,
    ) -> Option<(u64, Open)> {
        let level = &mut self.levels[index];
        let parent = self.grid.parent(child, level.res)?;
        if level
            .current
            .as_ref()
            .is_none_or(|(cell, _)| *cell != parent)
        {
            let open = level.open.remove(&parent).unwrap_or_else(|| Open {
                parts: self.spare.pop().unwrap_or_default(),
                seen: 0,
            });
            if let Some((cell, waiting)) = level.current.replace((parent, open)) {
                level.open.insert(cell, waiting);
            }
        }
        let (_, open) = level.current.as_mut()?;
        if open.seen == 0 {
            open.parts
                .extend(parts.map(|(acc, area)| (acc.clone(), area)));
        } else {
            for ((sum, covered), (acc, area)) in open.parts.iter_mut().zip(parts) {
                sum.merge(acc);
                *covered += area;
            }
        }
        open.seen += 1;
        if open.seen == level.children {
            level.current.take()
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_complete_once_with_all_their_children() {
        let grid = GridKind::Healpix;
        // Level-3 cells of two level-1 cells, one of them short of a child.
        let root = |lon: f64| grid.cell_at(10.0, lon, 1).unwrap();
        let (whole, part) = (root(10.0), root(100.0));
        assert_ne!(whole, part);
        let mut cells: Vec<u64> = (-89..90)
            .flat_map(|lat| (0..720).map(move |lon| (f64::from(lat), f64::from(lon) / 2.0)))
            .filter_map(|(lat, lon)| grid.cell_at(lat, lon, 3))
            .filter(|&c| [whole, part].contains(&grid.parent(c, 1).unwrap()))
            .collect();
        cells.sort_unstable();
        cells.dedup();
        assert_eq!(cells.len(), 32);
        let missing = cells
            .iter()
            .rposition(|&c| grid.parent(c, 1) == Some(part))
            .unwrap();
        cells.remove(missing);
        // Interleave the children of different parents.
        let cells: Vec<u64> = (0..5)
            .flat_map(|k| cells.iter().copied().skip(k).step_by(5))
            .collect();

        let mut rollup = RollUp::new(grid, 3, &[1, 2], false);
        let mut early = Vec::new();
        let value = |i: usize| ContinuousAccumulator::new(i as f64);
        for (i, &cell) in cells.iter().enumerate() {
            let acc = value(i);
            rollup.add(cell, [(&acc, 0.5)].into_iter(), &mut |res, cell, parts| {
                early.push((res, cell, parts.to_vec()));
            });
        }
        assert!(early
            .iter()
            .any(|(res, cell, _)| (*res, *cell) == (1, whole)));
        assert!(!early.iter().any(|(_, cell, _)| *cell == part));
        let mut all = early;
        rollup.finish(&mut |res, cell, parts| all.push((res, cell, parts.to_vec())));
        assert_eq!(all.len(), 2 + 8);
        for (res, cell, parts) in all {
            let members: Vec<usize> = (0..cells.len())
                .filter(|&i| grid.parent(cells[i], res) == Some(cell))
                .collect();
            let [(acc, covered)] = &parts[..] else {
                panic!("one step");
            };
            assert_eq!(acc.count, members.len() as f64);
            assert_eq!(acc.sum, members.iter().sum::<usize>() as f64);
            assert_eq!(acc.min, members[0] as f64);
            assert_eq!(*covered, 0.5 * members.len() as f64);
        }
    }
}
