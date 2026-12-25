//! The tiles of an export: in memory while they fit, sorted on disk past that.
//!
//! A tile can be written once the cells still to come lie south of it. Until then its
//! features wait in memory, and a scan often cannot say how far it has come: blocks that
//! split the columns, cells shared between blocks and tables in no order all keep tiles
//! open. A fine resolution over a wide area then needs many gigabytes. [`ExportTiles`]
//! therefore moves the open tiles' cells to a [`SortedTiles`] once they take more than a
//! limit, and adds the cells that follow there too. The archive is the same either way.
use std::borrow::Cow;
use std::io;
use std::path::{Path, PathBuf};

use super::{
    features::TilePyramidAccumulator,
    mvt::{FeatureProperties, MercatorPoint, MvtFeature, MvtValue, PropertyFilter},
    overview::BUFFER_BYTES,
    pyramid::for_each_cell_tile_mercator,
    sorted_tiles::{split_bands, BaseTiles, SortedTiles, Zooms},
    writer::{zxy_to_tile_id, PmtilesWriter},
};
use crate::grid::GridKind;

/// Open tiles are kept in memory up to about this size.
const OPEN_TILE_BYTES: usize = 256 << 20;
/// Buffer of the cells sorted on disk: every one of a dense resolution passes through it, so
/// it is larger than for the zooms between resolutions, to write and merge fewer runs.
const SORT_BUFFER_BYTES: usize = 64 << 20;

/// The open tiles' cells once they no longer fit in memory.
struct Spilled {
    tiles: SortedTiles,
    /// Tiles written before, ascending: the sorted cells must not write them again.
    written: Vec<u64>,
}

pub(crate) struct ExportTiles {
    grid: GridKind,
    /// By resolution: the zooms it is meant for.
    own: Vec<Zooms>,
    open: TilePyramidAccumulator,
    /// The zooms between two resolutions, which are always sorted.
    gap: SortedTiles,
    spilled: Option<Spilled>,
    limit: usize,
    spill_dir: Option<PathBuf>,
    /// `(cell, zoom)` pairs left out because the cell covers too many tiles.
    pub capped_cells: usize,
}

/// A cell's features and tiles, prepared on a worker (see [`ExportTiles::prepare`]).
pub(crate) struct PreparedCell {
    cell_id: u64,
    features: Vec<((u8, u32, u32), MvtFeature)>,
    own_base: BaseTiles,
    gap_base: BaseTiles,
    properties: FeatureProperties,
    capped: usize,
}

impl ExportTiles {
    /// `bands` holds the zooms each resolution serves, by resolution; a tile is final once
    /// it lies `safety_margin` degrees north of the cells to come. Buffers spill to
    /// `spill_dir` (the system temp directory when `None`).
    pub fn new(
        grid: GridKind,
        bands: &[Zooms],
        safety_margin: f64,
        filter: Option<PropertyFilter>,
        spill_dir: Option<&Path>,
    ) -> Self {
        let (own, gap) = split_bands(grid, bands);
        let mut open = TilePyramidAccumulator::new(safety_margin);
        open.property_filter = filter;
        Self {
            grid,
            own,
            open,
            gap: SortedTiles::new(grid, gap, spill_dir, BUFFER_BYTES),
            spilled: None,
            limit: OPEN_TILE_BYTES,
            spill_dir: spill_dir.map(Path::to_owned),
            capped_cells: 0,
        }
    }

    #[cfg(test)]
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Build what [`Self::add`] stores of a cell, so that workers can share the work.
    pub fn prepare(
        &self,
        cell_id: u64,
        res: u8,
        center: MercatorPoint,
        vertices: &[MercatorPoint],
        properties: FeatureProperties,
    ) -> PreparedCell {
        let mut features = Vec::new();
        let mut capped = 0;
        let mut own_base = BaseTiles::default();
        if let Some(spilled) = &self.spilled {
            own_base = spilled.tiles.base_tiles(res, center, vertices);
        } else if let Some((first, last)) = self.own.get(usize::from(res)).copied().flatten() {
            for zoom in first..=last {
                if for_each_cell_tile_mercator(center, vertices, zoom, |x, y| {
                    let feature = MvtFeature::from_mercator(
                        cell_id,
                        vertices,
                        zoom,
                        x,
                        y,
                        4096,
                        properties.clone(),
                    );
                    features.push(((zoom, x, y), feature));
                }) == 0
                {
                    capped += 1;
                }
            }
        }
        let gap_base = self.gap.base_tiles(res, center, vertices);
        PreparedCell {
            cell_id,
            features,
            capped: capped + own_base.capped + gap_base.capped,
            own_base,
            gap_base,
            properties,
        }
    }

    /// Add prepared cells, in order. They must have been prepared since the last call.
    pub fn add(
        &mut self,
        cells: impl IntoIterator<Item = PreparedCell>,
        writer: &PmtilesWriter,
    ) -> io::Result<()> {
        for cell in cells {
            self.capped_cells += cell.capped;
            for (key, feature) in cell.features {
                self.open.add_op(key, feature, false);
            }
            if let Some(spilled) = &mut self.spilled {
                spilled.push(cell.cell_id, cell.own_base, cell.properties.clone())?;
            }
            self.gap
                .push(cell.cell_id, cell.gap_base, cell.properties)?;
        }
        self.spill_if_full(writer)
    }

    /// Add one cell of a table.
    pub fn add_cell(
        &mut self,
        cell_id: u64,
        res: u8,
        center: MercatorPoint,
        vertices: &[MercatorPoint],
        properties: Vec<(Cow<'static, str>, MvtValue)>,
        writer: &PmtilesWriter,
    ) -> io::Result<()> {
        let gap_base = self.gap.base_tiles(res, center, vertices);
        self.capped_cells += gap_base.capped;
        if !gap_base.is_empty() {
            self.gap
                .push(cell_id, gap_base, properties.clone().into())?;
        }
        if let Some(spilled) = &mut self.spilled {
            let base = spilled.tiles.base_tiles(res, center, vertices);
            self.capped_cells += base.capped;
            return spilled.push(cell_id, base, properties.into());
        }
        if let Some(zooms) = self.own.get(usize::from(res)).copied().flatten() {
            self.open
                .add_cell_mercator_zooms(cell_id, center, vertices, zooms, properties);
        }
        self.spill_if_full(writer)
    }

    /// Write the tiles that no cell south of `lat_horizon` reaches.
    pub fn evict(&mut self, lat_horizon: f64, writer: &mut PmtilesWriter) -> io::Result<()> {
        self.open.evict_and_write_tiles(lat_horizon, writer)?;
        Ok(())
    }

    fn spill_if_full(&mut self, writer: &PmtilesWriter) -> io::Result<()> {
        if self.spilled.is_some() || self.open.open_bytes() <= self.limit {
            return Ok(());
        }
        let mut spilled = Spilled {
            tiles: SortedTiles::new(
                self.grid,
                self.own.clone(),
                self.spill_dir.as_deref(),
                SORT_BUFFER_BYTES.min(self.limit),
            ),
            written: writer.sorted_tile_ids(),
        };
        self.open.tile_eviction_queue.clear();
        for ((z, x, y), layer) in std::mem::take(&mut self.open.tile_buckets) {
            // The tiles below a resolution's first zoom hold no cells that this one lacks.
            if !self.own.iter().flatten().any(|&(first, _)| first == z) {
                continue;
            }
            let tile_id = zxy_to_tile_id(z, x, y);
            spilled.check_open(tile_id)?;
            for feature in layer.features {
                spilled
                    .tiles
                    .push_to(tile_id, feature.id, feature.properties)?;
            }
        }
        self.spilled = Some(spilled);
        Ok(())
    }

    /// Write every tile that is left. Returns the cells left out of a zoom.
    pub fn finish(self, writer: &mut PmtilesWriter) -> io::Result<usize> {
        let filter = self.open.property_filter.clone();
        let capped_cells = self.capped_cells + self.open.capped_cells;
        self.open.flush_all(writer)?;
        if let Some(Spilled { tiles, written }) = self.spilled {
            tiles.write(filter.as_ref(), &written, writer)?;
        }
        self.gap.write(filter.as_ref(), &[], writer)?;
        Ok(capped_cells)
    }
}

impl Spilled {
    /// A cell of a tile that is already in the archive would be lost.
    fn check_open(&self, tile_id: u64) -> io::Result<()> {
        if self.written.binary_search(&tile_id).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a cell arrived after one of its tiles was written",
            ));
        }
        Ok(())
    }

    fn push(
        &mut self,
        cell_id: u64,
        base: BaseTiles,
        properties: FeatureProperties,
    ) -> io::Result<()> {
        if !self.written.is_empty() {
            for &tile_id in base.tile_ids() {
                self.check_open(tile_id)?;
            }
        }
        self.tiles.push(cell_id, base, properties)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pmtiles::pyramid::{cell_boundary_mercator_for, zoom_bands_for_grid_resolutions};

    fn writer() -> PmtilesWriter {
        PmtilesWriter::new(0, 24, [-180.0, -85.0, 180.0, 85.0], String::new()).unwrap()
    }

    struct TestCell {
        id: u64,
        res: u8,
        center: MercatorPoint,
        vertices: Vec<MercatorPoint>,
        lat: f64,
        properties: Vec<(Cow<'static, str>, MvtValue)>,
    }

    /// Cells of two resolutions from north to south, across the antimeridian and at a pole;
    /// repeated cells stay separate features.
    fn cells(grid: GridKind, coarse: u8, fine: u8) -> Vec<TestCell> {
        let mut cells = Vec::new();
        for i in 0..24 {
            let step = f64::from(i) * 0.03;
            for (lat, lng) in [
                (37.0 + step, -122.0),
                (10.0, 179.7 + step),
                (-40.0, -180.0 + step),
                (90.0 - step, 0.0),
            ] {
                let lng = if lng > 180.0 { lng - 360.0 } else { lng };
                for res in [coarse, fine] {
                    let id = grid.cell_at(lat, lng, res).unwrap();
                    let (vertices, len) = cell_boundary_mercator_for(grid, id).unwrap();
                    let (lat, lng) = grid.center_lat_lng(id).unwrap();
                    cells.push(TestCell {
                        id,
                        res,
                        center: MercatorPoint::from_lat_lng(lat, lng),
                        vertices: vertices[..len].to_vec(),
                        lat,
                        properties: Vec::new(),
                    });
                }
            }
        }
        cells.sort_by(|a, b| b.lat.total_cmp(&a.lat));
        for (i, cell) in cells.iter_mut().enumerate() {
            cell.properties = vec![
                ("row".into(), MvtValue::UInt(i as u64)),
                ("name".into(), MvtValue::String(format!("cell {i}"))),
            ];
        }
        cells
    }

    /// The archive is the same as with every feature held in memory, whether tiles move to
    /// disk at once, after some were written, or never, and for cells over the tile limit.
    #[test]
    fn matches_tiles_built_in_memory() {
        for (grid, coarse, fine) in [
            (GridKind::H3, 5, 9),
            (GridKind::H3, 8, 12),
            (GridKind::A5, 7, 11),
            (GridKind::S2, 7, 11),
            (GridKind::Healpix, 7, 11),
        ] {
            let bands = zoom_bands_for_grid_resolutions(grid, (1u32 << coarse) | (1 << fine));
            let cells = cells(grid, coarse, fine);
            let margin = 2.5 * grid.spec().max_cell_radius_deg(coarse);

            let mut direct = TilePyramidAccumulator::new(0.0);
            for cell in &cells {
                direct.add_cell_mercator_zooms(
                    cell.id,
                    cell.center,
                    &cell.vertices,
                    bands[usize::from(cell.res)].unwrap(),
                    cell.properties.clone(),
                );
            }
            let expected_capped = direct.capped_cells;
            if coarse == 8 {
                assert!(expected_capped > 0, "no cell over the limit");
            }
            let mut expected = writer();
            direct.flush_all(&mut expected).unwrap();
            let expected_tiles = expected.tile_count();
            let mut expected_bytes = Vec::new();
            expected.finish_into(&mut expected_bytes).unwrap();

            for (limit, prepared) in [
                (0, true),
                (0, false),
                (60_000, true),
                (60_000, false),
                (usize::MAX, true),
                (usize::MAX, false),
            ] {
                let context = format!("{grid} {coarse} limit {limit} prepared {prepared}");
                let mut out = writer();
                let mut tiles =
                    ExportTiles::new(grid, &bands, margin, None, None).with_limit(limit);
                let mut written_before = None;
                for batch in cells.chunks(4) {
                    if prepared {
                        let ready: Vec<_> = batch
                            .iter()
                            .map(|c| {
                                let properties = c.properties.clone().into();
                                tiles.prepare(c.id, c.res, c.center, &c.vertices, properties)
                            })
                            .collect();
                        tiles.add(ready, &out).unwrap();
                    } else {
                        for c in batch {
                            let properties = c.properties.clone();
                            tiles
                                .add_cell(c.id, c.res, c.center, &c.vertices, properties, &out)
                                .unwrap();
                        }
                    }
                    if tiles.spilled.is_some() {
                        written_before.get_or_insert(out.tile_count());
                        assert_eq!(tiles.open.active_tile_count(), 0, "{context}");
                    }
                    tiles.evict(batch.last().unwrap().lat, &mut out).unwrap();
                }
                match limit {
                    0 => assert_eq!(written_before, Some(0), "{context}"),
                    usize::MAX => assert_eq!(written_before, None, "{context}"),
                    _ => assert!(written_before.is_some(), "{context}: nothing spilled"),
                }
                assert_eq!(
                    tiles.finish(&mut out).unwrap(),
                    expected_capped,
                    "{context}"
                );
                assert_eq!(out.tile_count(), expected_tiles, "{context}");
                let mut bytes = Vec::new();
                out.finish_into(&mut bytes).unwrap();
                assert!(bytes == expected_bytes, "{context}: tiles differ");
            }
        }
    }

    /// The size estimate falls back to zero once every tile is written.
    #[test]
    fn open_bytes_follow_evictions() {
        let bands = zoom_bands_for_grid_resolutions(GridKind::H3, (1 << 5) | (1 << 9));
        let mut tiles = ExportTiles::new(GridKind::H3, &bands, 0.0, None, None);
        let mut out = writer();
        for c in cells(GridKind::H3, 5, 9) {
            tiles
                .add_cell(c.id, c.res, c.center, &c.vertices, c.properties, &out)
                .unwrap();
        }
        assert!(tiles.open.open_bytes() > 0);
        tiles.evict(f64::NEG_INFINITY, &mut out).unwrap();
        assert_eq!(tiles.open.open_bytes(), 0);
    }

    /// A cell that reaches a tile already written is an error, not a silent loss.
    #[test]
    fn late_cells_are_refused_after_spilling() {
        let bands = zoom_bands_for_grid_resolutions(GridKind::H3, 1 << 5);
        let cells = cells(GridKind::H3, 5, 9);
        let c = cells.iter().find(|c| c.res == 5).unwrap();
        let add = |tiles: &mut ExportTiles, out: &PmtilesWriter| {
            tiles.add_cell(c.id, 5, c.center, &c.vertices, c.properties.clone(), out)
        };
        let mut tiles = ExportTiles::new(GridKind::H3, &bands, 0.0, None, None);
        let mut out = writer();
        add(&mut tiles, &out).unwrap();
        tiles.evict(f64::NEG_INFINITY, &mut out).unwrap();
        assert!(out.tile_count() > 0);
        // The same tiles again, now moving to disk.
        tiles.limit = 0;
        assert!(add(&mut tiles, &out).is_err());
    }

    /// The configured directory is created with the first run, and not before.
    #[test]
    fn spill_directory_is_created_when_needed() {
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("new").join("spill");
        let bands = zoom_bands_for_grid_resolutions(GridKind::H3, 1 << 5);
        let cells = cells(GridKind::H3, 5, 9);
        for (limit, spills) in [(usize::MAX, false), (0, true)] {
            let mut tiles =
                ExportTiles::new(GridKind::H3, &bands, 0.0, None, Some(&dir)).with_limit(limit);
            let mut out = writer();
            for c in cells.iter().filter(|c| c.res == 5) {
                let properties = c.properties.clone();
                tiles
                    .add_cell(c.id, 5, c.center, &c.vertices, properties, &out)
                    .unwrap();
            }
            tiles.finish(&mut out).unwrap();
            assert_eq!(dir.is_dir(), spills);
        }
    }

    #[test]
    fn adjacent_resolutions_have_no_gap() {
        let bands = zoom_bands_for_grid_resolutions(GridKind::H3, 0b1110_0000);
        let (own, gap) = split_bands(GridKind::H3, &bands);
        assert!(gap.iter().all(Option::is_none));
        assert_eq!(own, bands);
    }
}
