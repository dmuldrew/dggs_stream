//! Tiles of the zooms between two requested resolutions, built from cells sorted by tile.
//!
//! When resolutions are skipped, the coarser one also serves the zooms up to the next finer
//! one, where a single cell covers up to thousands of tiles. Holding a feature for each of
//! them until the scan has passed the tile takes gigabytes, so [`GapTiles`] keeps the cells
//! instead: each is stored once per tile it touches at the first of those zooms (its base
//! tiles), in a buffer that spills to disk. [`GapTiles::write`] then reads one base tile's
//! cells at a time and walks down the tiles below it, writing them in small batches.
//!
//! Only one resolution serves each of these zooms, so every tile is written exactly once.
use std::io;
use std::path::Path;
use std::sync::Arc;

use rayon::prelude::*;

use super::{
    features::TilePyramidAccumulator,
    mvt::{FeatureProperties, MercatorPoint, MvtLayer, PropertyFilter},
    overview::{BufferedMerge, TileCells, BUFFER_BYTES},
    pyramid::{cell_boundary_mercator_for, cell_tile_span, zooms_for_grid_res, TileSpan},
    writer::{gzip_compress, tile_id_to_zxy, zxy_to_tile_id, PmtilesWriter},
};
use crate::grid::GridKind;

/// Tiles encoded and compressed together: enough to occupy the workers. A tile usually
/// holds a few cells, so the features are bounded too.
const BATCH_TILES: usize = 4096;
const BATCH_FEATURES: usize = 16_384;

/// Inclusive `(first, last)` zooms, or `None` if there are none.
type Zooms = Option<(u8, u8)>;

/// The base tiles of one cell (see [`GapTiles::base_tiles`]).
#[derive(Default)]
pub(crate) struct BaseTiles {
    tile_ids: Vec<u64>,
    /// Zooms left out because the cell covers too many tiles there.
    pub capped: usize,
}

pub(crate) struct GapTiles {
    grid: GridKind,
    /// By resolution: the zooms it is meant for, and those it fills beyond them.
    own: Vec<Zooms>,
    gap: Vec<Zooms>,
    cells: BufferedMerge<TileCells<FeatureProperties>>,
}

/// A cell while the tiles below one of its base tiles are written.
struct Cell {
    id: u64,
    vertices: [MercatorPoint; 10],
    len: usize,
    /// Tiles at each zoom from the base tile's on; it ends where the cell covers too many.
    spans: Vec<TileSpan>,
    properties: FeatureProperties,
}

/// A tile to write: its cells are `cells[i]` for `i` in `members`.
struct Tile {
    key: (u8, u32, u32),
    cells: Arc<Vec<Cell>>,
    members: Vec<u32>,
}

impl GapTiles {
    /// `bands` holds the zooms each resolution serves, by resolution. Buffers spill to
    /// `spill_dir` (the system temp directory when `None`).
    pub fn new(grid: GridKind, bands: &[Zooms], spill_dir: Option<&Path>) -> Self {
        Self::with_buffer_bytes(grid, bands, spill_dir, BUFFER_BYTES)
    }

    fn with_buffer_bytes(
        grid: GridKind,
        bands: &[Zooms],
        spill_dir: Option<&Path>,
        buffer_bytes: usize,
    ) -> Self {
        let (own, gap) = (0u8..)
            .zip(bands)
            .map(|(res, &band)| {
                let Some((first, last)) = band else {
                    return (None, None);
                };
                let own_last = zooms_for_grid_res(grid, res, u8::MAX)
                    .last()
                    .copied()
                    .unwrap_or(last);
                let range = |lo: u8, hi: u8| (lo <= hi).then_some((lo, hi));
                (
                    range(first, last.min(own_last)),
                    range(first.max(own_last + 1), last),
                )
            })
            .unzip();
        Self {
            grid,
            own,
            gap,
            cells: BufferedMerge::new_in(buffer_bytes, spill_dir),
        }
    }

    /// The zooms `res` is meant for, whose tiles the caller builds itself.
    pub fn own_zooms(&self, res: u8) -> Zooms {
        self.own.get(usize::from(res)).copied().flatten()
    }

    /// The tiles under which a cell of resolution `res` has to be stored; none if `res`
    /// fills no further zooms.
    pub fn base_tiles(
        &self,
        res: u8,
        center: MercatorPoint,
        vertices: &[MercatorPoint],
    ) -> BaseTiles {
        let mut base = BaseTiles::default();
        let Some((first, last)) = self.gap.get(usize::from(res)).copied().flatten() else {
            return base;
        };
        for zoom in first..=last {
            match cell_tile_span(center, vertices, zoom) {
                None => base.capped += 1,
                Some(span) if zoom == first => {
                    span.for_each(|x, y| base.tile_ids.push(zxy_to_tile_id(zoom, x, y)));
                }
                Some(_) => {}
            }
        }
        base
    }

    /// Store a cell under its base tiles.
    pub fn push(
        &mut self,
        cell_id: u64,
        base: BaseTiles,
        properties: FeatureProperties,
    ) -> io::Result<()> {
        let mut ids = base.tile_ids.into_iter();
        let Some(last) = ids.next_back() else {
            return Ok(());
        };
        for tile_id in ids {
            self.cells
                .push_owned(tile_id, TileCells(vec![(cell_id, properties.clone())]))?;
        }
        self.cells
            .push_owned(last, TileCells(vec![(cell_id, properties)]))
    }

    /// Add a table's cell to every zoom of its resolution: to `accumulator` for the zooms
    /// the resolution is meant for, and here for the others.
    pub fn add_cell(
        &mut self,
        accumulator: &mut TilePyramidAccumulator,
        cell_id: u64,
        res: u8,
        center: MercatorPoint,
        vertices: &[MercatorPoint],
        properties: Vec<(std::borrow::Cow<'static, str>, super::mvt::MvtValue)>,
    ) -> io::Result<()> {
        let base = self.base_tiles(res, center, vertices);
        accumulator.capped_cells += base.capped;
        if !base.tile_ids.is_empty() {
            self.push(cell_id, base, properties.clone().into())?;
        }
        if let Some(zooms) = self.own_zooms(res) {
            accumulator.add_cell_mercator_zooms(cell_id, center, vertices, zooms, properties);
        }
        Ok(())
    }

    /// Write every tile of the stored cells. Within a tile the cells keep the order in which
    /// they were pushed.
    pub fn write(
        self,
        filter: Option<&PropertyFilter>,
        writer: &mut PmtilesWriter,
    ) -> io::Result<()> {
        let Self {
            grid, gap, cells, ..
        } = self;
        let mut batch: Vec<Tile> = Vec::new();
        let mut batch_features = 0usize;
        cells.finish(|tile_id, stored| {
            let base = tile_id_to_zxy(tile_id);
            let mut last_zoom = base.0;
            let cells: Vec<Cell> = stored
                .0
                .into_iter()
                .map(|(id, properties)| {
                    let (vertices, len) =
                        cell_boundary_mercator_for(grid, id).expect("validated cell");
                    let (lat, lng) = grid.center_lat_lng(id).expect("validated cell");
                    let center = MercatorPoint::from_lat_lng(lat, lng);
                    let res = grid.resolution(id).expect("validated cell");
                    let (_, last) = gap[usize::from(res)].expect("stored cells fill a gap");
                    last_zoom = last_zoom.max(last);
                    Cell {
                        id,
                        vertices,
                        len,
                        // A cell over the limit at one zoom is over it at the finer ones.
                        spans: (base.0..=last)
                            .map_while(|z| cell_tile_span(center, &vertices[..len], z))
                            .collect(),
                        properties,
                    }
                })
                .collect();
            let cells = Arc::new(cells);

            // Depth first, so only the siblings along one path wait on the stack.
            let mut stack = vec![(base, (0..cells.len() as u32).collect::<Vec<u32>>())];
            while let Some((key, members)) = stack.pop() {
                let (z, x, y) = key;
                if z < last_zoom {
                    let depth = usize::from(z + 1 - base.0);
                    for (cx, cy) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
                        let (cx, cy) = (2 * x + cx, 2 * y + cy);
                        let inside: Vec<u32> = members
                            .iter()
                            .copied()
                            .filter(|&i| {
                                let spans = &cells[i as usize].spans;
                                spans.get(depth).is_some_and(|s| s.contains(cx, cy))
                            })
                            .collect();
                        if !inside.is_empty() {
                            stack.push(((z + 1, cx, cy), inside));
                        }
                    }
                }
                batch_features += members.len();
                batch.push(Tile {
                    key,
                    cells: Arc::clone(&cells),
                    members,
                });
                if batch.len() >= BATCH_TILES || batch_features >= BATCH_FEATURES {
                    write_batch(&mut batch, filter, writer)?;
                    batch_features = 0;
                }
            }
            Ok(())
        })?;
        write_batch(&mut batch, filter, writer)
    }
}

/// Encode and compress `batch` in parallel, write it and empty it.
fn write_batch(
    batch: &mut Vec<Tile>,
    filter: Option<&PropertyFilter>,
    writer: &mut PmtilesWriter,
) -> io::Result<()> {
    let compressed: Vec<Vec<u8>> = batch
        .par_iter()
        .map(|tile| {
            let (z, x, y) = tile.key;
            let mut layer = MvtLayer::with_filter(
                crate::pmtiles::CELL_LAYER_ID,
                filter.cloned().unwrap_or_default(),
            );
            for &i in &tile.members {
                let cell = &tile.cells[i as usize];
                layer.add_cell_mercator(
                    cell.id,
                    &cell.vertices[..cell.len],
                    z,
                    x,
                    y,
                    cell.properties.clone(),
                );
            }
            gzip_compress(&layer.encode())
        })
        .collect::<io::Result<_>>()?;
    for (tile, data) in batch.drain(..).zip(compressed) {
        let (z, x, y) = tile.key;
        writer.add_compressed_tile(z, x, y, &data)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pmtiles::mvt::MvtValue;
    use crate::pmtiles::pyramid::zoom_bands_for_grid_resolutions;

    fn archive(writer: PmtilesWriter) -> Vec<u8> {
        let mut out = Vec::new();
        writer.finish_into(&mut out).unwrap();
        out
    }

    fn writer() -> PmtilesWriter {
        PmtilesWriter::new(0, 24, [-180.0, -85.0, 180.0, 85.0], String::new()).unwrap()
    }

    /// The archive is the same as with every tile feature held in memory, including for
    /// cells across the antimeridian, at a pole and over the limit of tiles per zoom.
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
            let mut cells = Vec::new();
            for i in 0..12 {
                let step = f64::from(i) * 0.06;
                for (lat, lng) in [
                    (37.0 + step, -122.0),
                    (10.0, 179.7 + step),
                    (-40.0, -180.0 + step),
                    (90.0 - step, 0.0),
                ] {
                    let lng = if lng > 180.0 { lng - 360.0 } else { lng };
                    cells.push(grid.cell_at(lat, lng, coarse).unwrap());
                }
            }
            let mut direct = TilePyramidAccumulator::new(0.0);
            let mut kept = TilePyramidAccumulator::new(0.0);
            let mut gap = GapTiles::with_buffer_bytes(grid, &bands, None, 4096);
            for (i, &cell) in cells.iter().enumerate() {
                // Repeated cells stay separate features.
                let (vertices, len) = cell_boundary_mercator_for(grid, cell).unwrap();
                let vertices = &vertices[..len];
                let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                let center = MercatorPoint::from_lat_lng(lat, lng);
                let properties = vec![
                    ("row".into(), MvtValue::UInt(i as u64)),
                    ("name".into(), MvtValue::String(format!("cell {i}"))),
                ];
                let zooms = bands[usize::from(coarse)].unwrap();
                direct.add_cell_mercator_zooms(cell, center, vertices, zooms, properties.clone());
                gap.add_cell(&mut kept, cell, coarse, center, vertices, properties)
                    .unwrap();
            }
            assert!(gap.cells.runs_written() > 1, "{grid}: nothing spilled");
            assert!(
                kept.active_tile_count() * 4 < direct.active_tile_count(),
                "{grid}: {} of {} tiles kept in memory",
                kept.active_tile_count(),
                direct.active_tile_count()
            );
            assert_eq!(kept.capped_cells, direct.capped_cells, "{grid}");
            if coarse == 8 {
                assert!(direct.capped_cells > 0, "no cell over the limit");
            }

            let (mut expected, mut actual) = (writer(), writer());
            direct.flush_all(&mut expected).unwrap();
            gap.write(None, &mut actual).unwrap();
            kept.flush_all(&mut actual).unwrap();
            assert_eq!(expected.tile_count(), actual.tile_count(), "{grid}");
            assert!(archive(expected) == archive(actual), "{grid}: tiles differ");
        }
    }

    #[test]
    fn adjacent_resolutions_have_no_gap() {
        let bands = zoom_bands_for_grid_resolutions(GridKind::H3, 0b1110_0000);
        let gap = GapTiles::new(GridKind::H3, &bands, None);
        assert!(gap.gap.iter().all(Option::is_none));
        assert_eq!(gap.own, bands);
    }
}
