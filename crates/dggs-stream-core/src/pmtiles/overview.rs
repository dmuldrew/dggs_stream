//! Lossless, externally merged overview aggregates. Both parent accumulation and
//! tile grouping spill, so neither retains a whole dataset in memory. Overview
//! zooms are disjoint from detail zooms and are written exactly once per tile.
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use super::{
    mvt::{FeatureProperties, MercatorPoint, MvtLayer, PropertyFilter},
    pyramid::{
        cell_boundary_mercator_for, for_each_cell_tile_mercator, grid_res_for_zoom,
        Wgs84BoundsAccumulator,
    },
    writer::{tile_id_to_zxy, zxy_to_tile_id, PmtilesWriter},
};
use crate::aggregator::multi_horizon::{
    sharded_map::{AccumulatorMerge, ShardedResolutionMap},
    spill::{SpillAccumulator, SpillRuns},
};
use crate::grid::GridKind;

// Each phase holds a bounded map plus merge readers and one accumulator/tile.
pub(super) const BUFFER_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct BufferedMerge<A: SpillAccumulator> {
    map: ShardedResolutionMap<A>,
    runs: SpillRuns<A>,
    budget: usize,
    /// Where to spill, created with the first run.
    directory: Option<PathBuf>,
}

impl<A: SpillAccumulator> BufferedMerge<A> {
    fn new(budget: usize) -> Self {
        Self::new_in(budget, None)
    }

    /// Spill to `directory`, created when the first run is written (the system temp
    /// directory when `None` or if it cannot be created).
    pub(super) fn new_in(budget: usize, directory: Option<&Path>) -> Self {
        let mut map = ShardedResolutionMap::new();
        map.set_eviction_enabled(false);
        Self {
            map,
            runs: SpillRuns::new(usize::MAX, None),
            budget,
            directory: directory.map(Path::to_owned),
        }
    }

    fn push(&mut self, key: u64, value: &A) -> io::Result<()> {
        self.map.merge_borrowed_without_eviction(key, value);
        self.spill_if_full()
    }

    pub(super) fn push_owned(&mut self, key: u64, value: A) -> io::Result<()> {
        self.map.merge_owned_without_eviction(key, value);
        self.spill_if_full()
    }

    fn spill_if_full(&mut self) -> io::Result<()> {
        if self.map.estimated_bytes() >= self.budget {
            if let Some(dir) = self.directory.take() {
                if std::fs::create_dir_all(&dir).is_ok() {
                    self.runs = SpillRuns::new(usize::MAX, Some(&dir));
                }
            }
            self.runs.push_sorted(self.map.take_sorted())?;
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        mut consume: impl FnMut(u64, A) -> io::Result<()>,
    ) -> io::Result<()> {
        if !self.runs.has_spilled() {
            for (key, acc) in self.map.take_sorted() {
                consume(key, acc)?;
            }
        } else {
            self.runs.push_sorted(self.map.take_sorted())?;
            if let Some(mut reader) = self.runs.finish()? {
                while let Some((key, acc)) = reader.next_record()? {
                    consume(key, acc)?;
                }
            }
        }
        Ok(())
    }
}

/// The cells of one tile, in the order in which they were added.
#[derive(Clone)]
pub(super) struct TileCells<A> {
    pub(super) cells: Vec<(u64, A)>,
    /// Heap bytes of the values, kept up to date because the buffer asks for the size
    /// around every insertion: counting them each time is quadratic for a crowded tile.
    value_bytes: usize,
}

impl<A: SpillAccumulator> TileCells<A> {
    pub(super) fn new(id: u64, value: A) -> Self {
        Self {
            value_bytes: value.heap_bytes(),
            cells: vec![(id, value)],
        }
    }
}

impl<A: SpillAccumulator> AccumulatorMerge for TileCells<A> {
    fn merge(&mut self, other: &Self) {
        for (id, value) in &other.cells {
            let value = value.clone();
            self.value_bytes += value.heap_bytes();
            self.cells.push((*id, value));
        }
    }
    fn merge_owned(&mut self, mut other: Self) {
        self.value_bytes += other.value_bytes;
        self.cells.append(&mut other.cells);
    }
    fn heap_bytes(&self) -> usize {
        self.cells.capacity() * size_of::<(u64, A)>() + self.value_bytes
    }
}

impl<A: SpillAccumulator> SpillAccumulator for TileCells<A> {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&(self.cells.len() as u64).to_le_bytes())?;
        for (id, acc) in &self.cells {
            out.write_all(&id.to_le_bytes())?;
            acc.write_state(out)?;
        }
        Ok(())
    }
    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let mut bytes = [0; 8];
        input.read_exact(&mut bytes)?;
        let count = usize::try_from(u64::from_le_bytes(bytes)).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "overview tile length overflow")
        })?;
        if count > limit / size_of::<(u64, A)>() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "overview tile exceeds budget",
            ));
        }
        let mut cells = Vec::new();
        let mut value_bytes = 0;
        for _ in 0..count {
            input.read_exact(&mut bytes)?;
            let value = A::read_state(input, limit)?;
            value_bytes += value.heap_bytes();
            cells.push((u64::from_le_bytes(bytes), value));
        }
        Ok(Self { cells, value_bytes })
    }
}

pub(super) struct Overview<A: SpillAccumulator> {
    grid: GridKind,
    parents: BufferedMerge<A>,
    resolutions: Vec<u8>,
    buffer_bytes: usize,
}

impl<A: SpillAccumulator> Overview<A> {
    pub fn new(grid: GridKind, resolutions: &[u8]) -> Self {
        let mut resolutions = resolutions.to_vec();
        resolutions.sort_unstable();
        resolutions.dedup();
        Self::with_buffer_bytes(grid, resolutions, BUFFER_BYTES)
    }

    fn with_buffer_bytes(grid: GridKind, resolutions: Vec<u8>, buffer_bytes: usize) -> Self {
        Self {
            grid,
            parents: BufferedMerge::new(buffer_bytes),
            resolutions,
            buffer_bytes,
        }
    }

    pub fn push(&mut self, cell_u64: u64, value: &A) -> io::Result<()> {
        // Roll completed parents up one level at a time in `write`. Merging each
        // detail cell directly into every overview level would repeat the same
        // accumulator merge once per level.
        if let Some(&res) = self.resolutions.last() {
            if let Some(parent) = self.grid.parent(cell_u64, res) {
                self.parents.push(parent, value)?;
            }
        }
        Ok(())
    }

    /// Write the overview tiles. Returns the `(cell, zoom)` pairs skipped
    /// because the cell's tile range exceeded
    /// [`MAX_TILE_OPS_PER_CELL_ZOOM`](super::pyramid::MAX_TILE_OPS_PER_CELL_ZOOM),
    /// counted like the tilers' direct-resolution skips.
    pub fn write(
        self,
        zooms: &[u8],
        filter: &PropertyFilter,
        writer: &mut PmtilesWriter,
        bounds: &mut Wgs84BoundsAccumulator,
        properties: impl Fn(u64, u8, &A) -> FeatureProperties,
    ) -> io::Result<usize> {
        let grid = self.grid;
        let mut tiles = BufferedMerge::new(self.buffer_bytes);
        let mut capped = 0;
        let mut current = Some(self.parents);

        // `resolutions` is sorted coarse-to-fine. Each externally merged level
        // is complete before it is rolled into the next coarser parent map.
        for index in (0..self.resolutions.len()).rev() {
            let cell_res = self.resolutions[index];
            let next_res = index.checked_sub(1).map(|i| self.resolutions[i]);
            let mut next = next_res.map(|_| BufferedMerge::new(self.buffer_bytes));
            let level = current.take().expect("overview level present");

            level.finish(|id, acc| {
                if let (Some(next), Some(next_res)) = (next.as_mut(), next_res) {
                    if let Some(parent) = grid.parent(id, next_res) {
                        next.push(parent, &acc)?;
                    }
                }

                let (c_lat, c_lng) = grid.center_lat_lng(id).expect("validated parent");
                let center = MercatorPoint::from_lat_lng(c_lat, c_lng);
                let (vertices, len) =
                    cell_boundary_mercator_for(grid, id).expect("validated parent");
                let mut tile_coords = Vec::new();
                let mut emitted = false;
                for &z in zooms {
                    if grid_res_for_zoom(grid, z) != cell_res {
                        continue;
                    }
                    let before = tile_coords.len();
                    let count = for_each_cell_tile_mercator(center, &vertices[..len], z, |x, y| {
                        tile_coords.push((z, x, y))
                    });
                    if count == 0 {
                        capped += 1;
                    }
                    debug_assert_eq!(tile_coords.len() - before, count);
                    emitted |= count > 0;
                }
                if emitted {
                    bounds.record_cell_for(grid, id);
                }

                let mut acc = Some(acc);
                let last = tile_coords.len().saturating_sub(1);
                for (position, (z, x, y)) in tile_coords.into_iter().enumerate() {
                    let cell_acc = if position == last {
                        acc.take().expect("overview accumulator already moved")
                    } else {
                        acc.as_ref()
                            .expect("overview accumulator already moved")
                            .clone()
                    };
                    tiles.push_owned(zxy_to_tile_id(z, x, y), TileCells::new(id, cell_acc))?;
                }
                Ok(())
            })?;
            current = next;
        }

        tiles.finish(|tile_id, cells| {
            let (z, x, y) = tile_id_to_zxy(tile_id);
            let mut layer = MvtLayer::with_filter(crate::pmtiles::CELL_LAYER_ID, filter.clone());
            for (id, acc) in cells.cells {
                let (vertices, len) =
                    cell_boundary_mercator_for(grid, id).expect("validated parent");
                let cell_res = grid.resolution(id).expect("validated parent");
                layer.add_cell_mercator(
                    id,
                    &vertices[..len],
                    z,
                    x,
                    y,
                    properties(id, cell_res, &acc),
                );
            }
            writer.add_tile(z, x, y, &layer.encode())
        })?;
        Ok(capped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::accumulator::ContinuousAccumulator;

    #[test]
    fn merges_repeated_keys_across_spills_with_bounded_buffer() {
        let mut buffer = BufferedMerge::new(4096);
        for pass in 0..4 {
            for key in 0..1000 {
                buffer
                    .push(key, &ContinuousAccumulator::new(pass as f64))
                    .unwrap();
                assert!(buffer.map.estimated_bytes() < 4096);
            }
        }
        assert!(buffer.runs.runs_written > 1);
        let mut count = 0;
        buffer
            .finish(|key, acc| {
                assert_eq!(key, count);
                assert_eq!(acc.count, 4.0);
                assert_eq!(acc.sum, 6.0);
                assert_eq!(acc.min, 0.0);
                assert_eq!(acc.max, 3.0);
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 1000);
    }

    #[test]
    fn tile_cells_keep_their_size_up_to_date() {
        use crate::pmtiles::mvt::MvtValue;
        let row = |i: u64| {
            let name = MvtValue::String("x".repeat(i as usize));
            FeatureProperties::Generic(vec![("name".to_string().into(), name)])
        };
        let counted = |tile: &TileCells<FeatureProperties>| {
            let values: usize = tile.cells.iter().map(|(_, v)| v.heap_bytes()).sum();
            tile.cells.capacity() * size_of::<(u64, FeatureProperties)>() + values
        };
        let mut tile = TileCells::new(0, row(0));
        for i in 1..20 {
            tile.merge(&TileCells::new(i, row(i)));
            assert_eq!(tile.heap_bytes(), counted(&tile));
        }
        for i in 20..30 {
            tile.merge_owned(TileCells::new(i, row(i)));
            assert_eq!(tile.heap_bytes(), counted(&tile));
        }
        let mut bytes = Vec::new();
        tile.write_state(&mut bytes).unwrap();
        let back = TileCells::read_state(&mut &bytes[..], usize::MAX).unwrap();
        assert_eq!(back.cells.len(), 30);
        assert_eq!(back.heap_bytes(), counted(&back));
    }

    #[test]
    fn tile_spills_preserve_ids_and_categorical_histograms() {
        use crate::aggregator::categorical::CategoricalAccumulator;
        let mut buffer = BufferedMerge::new(2048);
        for id in 0..200_u64 {
            let mut acc = CategoricalAccumulator::new();
            acc.update_weighted((id % 3) as i64, 2.5);
            acc.update_weighted(99, 1.0);
            buffer.push(id % 4, &TileCells::new(id, acc)).unwrap();
            assert!(buffer.map.estimated_bytes() < 2048);
        }
        assert!(buffer.runs.runs_written > 1);
        let mut seen = std::collections::HashSet::new();
        buffer
            .finish(|tile, cells| {
                assert_eq!(cells.cells.len(), 50);
                for (id, acc) in cells.cells {
                    assert_eq!(id % 4, tile);
                    assert!(seen.insert(id));
                    assert_eq!(acc.total_count, 3.5);
                    assert_eq!(acc.majority().0, (id % 3) as i64);
                    assert_eq!(acc.unique_classes(), 2);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(seen.len(), 200);
    }

    #[test]
    fn spilled_intermediate_parents_roll_into_one_coarse_parent() {
        use h3o::{LatLng, Resolution};
        use std::cell::RefCell;
        use std::collections::HashMap;

        let grid = GridKind::H3;
        let coarse = LatLng::new(37.7749, -122.4194)
            .unwrap()
            .to_cell(Resolution::Four);
        assert!(coarse.children(Resolution::Five).count() > 1);
        let children: Vec<_> = coarse.children(Resolution::Eight).collect();
        assert!(children.len() > 100);

        let mut overview = Overview::with_buffer_bytes(grid, vec![0, 1, 2, 3, 4, 5, 6, 7], 2048);
        for &child in &children {
            overview
                .push(child.into(), &ContinuousAccumulator::new(1.0))
                .unwrap();
        }
        assert!(
            overview.parents.runs.runs_written > 0,
            "test must exercise spilled intermediate parents"
        );

        let seen = RefCell::new(HashMap::new());
        let mut writer =
            PmtilesWriter::new(0, 13, [-180.0, -90.0, 180.0, 90.0], String::new()).unwrap();
        let mut bounds = Wgs84BoundsAccumulator::new();
        let zooms: Vec<u8> = (0..=13).collect();
        overview
            .write(
                &zooms,
                &PropertyFilter::all(),
                &mut writer,
                &mut bounds,
                |id, res, acc| {
                    seen.borrow_mut().insert((id, res), acc.count);
                    FeatureProperties::Continuous {
                        cell_id: id,
                        resolution: res,
                        mean: 1.0,
                        sum: acc.sum,
                        stddev: 0.0,
                        count: acc.count,
                        min: 1.0,
                        max: 1.0,
                    }
                },
            )
            .unwrap();

        let coarse_u64 = u64::from(coarse);
        assert_eq!(
            seen.borrow().get(&(coarse_u64, 4)).copied(),
            Some(children.len() as f64),
            "all spilled intermediate parents must roll into the zoom-0 parent"
        );
    }
}
