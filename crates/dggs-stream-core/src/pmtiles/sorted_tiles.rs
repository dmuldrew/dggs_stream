//! Tiles built from cells sorted by tile, in bounded memory.
//!
//! [`SortedTiles`] stores each cell once per tile it touches at the first zoom that its
//! resolution fills (its base tiles), in a buffer that spills to disk. [`SortedTiles::write`]
//! then reads one base tile's cells at a time and walks down the tiles below it, writing them
//! in small batches.
//!
//! It always builds the zooms between two requested resolutions: there the coarser one fills
//! in, a single cell covers up to thousands of tiles, and holding a feature for each until the
//! scan has passed the tile takes gigabytes. See `export_tiles` for its other use.
//!
//! Resolutions that fill the same zoom must start at that zoom, so every tile is written
//! exactly once.
use std::io;
use std::path::Path;
use std::sync::Arc;

use rayon::prelude::*;

use super::{
    mvt::{encode_layer, FeatureProperties, MercatorPoint, MvtFeature, PropertyFilter},
    overview::{BufferedMerge, TileCells},
    pyramid::{cell_boundary_mercator_for, cell_tile_span, zooms_for_grid_res, TileSpan},
    writer::{gzip_compress, tile_id_to_zxy, zxy_to_tile_id, PmtilesWriter},
};
use crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge;
use crate::grid::GridKind;

/// Tiles encoded and compressed together: enough to occupy the workers. A tile usually
/// holds a few cells, so the features are bounded too.
const BATCH_TILES: usize = 4096;
const BATCH_FEATURES: usize = 16_384;
/// Text in the properties of a batch, which its encoded tiles repeat.
const BATCH_BYTES: usize = 32 << 20;
/// Coordinates per tile side, as in `MvtLayer`.
const TILE_EXTENT: u32 = 4096;

/// Inclusive `(first, last)` zooms, or `None` if there are none.
pub(super) type Zooms = Option<(u8, u8)>;

/// The base tiles of one cell (see [`SortedTiles::base_tiles`]).
#[derive(Default)]
pub(super) struct BaseTiles {
    tile_ids: Vec<u64>,
    /// Zooms left out because the cell covers too many tiles there.
    pub capped: usize,
}

impl BaseTiles {
    pub fn is_empty(&self) -> bool {
        self.tile_ids.is_empty()
    }

    pub fn tile_ids(&self) -> &[u64] {
        &self.tile_ids
    }
}

/// Split the zooms each resolution serves into those it is meant for and those it fills
/// beyond them, up to the next finer resolution.
pub(super) fn split_bands(grid: GridKind, bands: &[Zooms]) -> (Vec<Zooms>, Vec<Zooms>) {
    (0u8..)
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
        .unzip()
}

pub(super) struct SortedTiles {
    grid: GridKind,
    /// The zooms to fill, by resolution.
    zooms: Vec<Zooms>,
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
    property_bytes: usize,
}

/// A tile to write: its cells are `cells[i]` for `i` in `members`.
struct Tile {
    key: (u8, u32, u32),
    cells: Arc<Vec<Cell>>,
    members: Vec<u32>,
}

impl SortedTiles {
    /// `zooms` holds the zooms to fill, by resolution. The buffer spills to `spill_dir` (the
    /// system temp directory when `None`).
    pub fn new(
        grid: GridKind,
        zooms: Vec<Zooms>,
        spill_dir: Option<&Path>,
        buffer_bytes: usize,
    ) -> Self {
        Self {
            grid,
            zooms,
            cells: BufferedMerge::new_in(buffer_bytes, spill_dir),
        }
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
        let Some((first, last)) = self.zooms.get(usize::from(res)).copied().flatten() else {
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
                .push_owned(tile_id, TileCells::new(cell_id, properties.clone()))?;
        }
        self.cells
            .push_owned(last, TileCells::new(cell_id, properties))
    }

    /// Store a cell under one of its base tiles.
    pub fn push_to(
        &mut self,
        tile_id: u64,
        cell_id: u64,
        properties: FeatureProperties,
    ) -> io::Result<()> {
        self.cells
            .push_owned(tile_id, TileCells::new(cell_id, properties))
    }

    /// Write every tile of the stored cells. Within a tile the cells keep the order in which
    /// they were pushed. The tiles in `written`, ascending, are left out.
    pub fn write(
        self,
        filter: Option<&PropertyFilter>,
        written: &[u64],
        writer: &mut PmtilesWriter,
    ) -> io::Result<()> {
        let everything = PropertyFilter::all();
        let filter = filter.unwrap_or(&everything);
        let Self { grid, zooms, cells } = self;
        let mut batch: Vec<Tile> = Vec::new();
        let mut batch_features = 0usize;
        let mut batch_bytes = 0usize;
        cells.finish(|tile_id, stored| {
            let base = tile_id_to_zxy(tile_id);
            let mut last_zoom = base.0;
            let cells: Vec<Cell> = stored
                .cells
                .into_iter()
                .map(|(id, properties)| {
                    let (vertices, len) =
                        cell_boundary_mercator_for(grid, id).expect("validated cell");
                    let (lat, lng) = grid.center_lat_lng(id).expect("validated cell");
                    let center = MercatorPoint::from_lat_lng(lat, lng);
                    let res = grid.resolution(id).expect("validated cell");
                    let (_, last) = zooms[usize::from(res)].expect("stored cells fill zooms");
                    last_zoom = last_zoom.max(last);
                    Cell {
                        id,
                        vertices,
                        len,
                        // A cell over the limit at one zoom is over it at the finer ones.
                        spans: (base.0..=last)
                            .map_while(|z| cell_tile_span(center, &vertices[..len], z))
                            .collect(),
                        property_bytes: properties.heap_bytes(),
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
                if !written.is_empty() && written.binary_search(&zxy_to_tile_id(z, x, y)).is_ok() {
                    continue;
                }
                batch_features += members.len();
                batch_bytes += members
                    .iter()
                    .map(|&i| cells[i as usize].property_bytes)
                    .sum::<usize>();
                batch.push(Tile {
                    key,
                    cells: Arc::clone(&cells),
                    members,
                });
                if batch.len() >= BATCH_TILES
                    || batch_features >= BATCH_FEATURES
                    || batch_bytes >= BATCH_BYTES
                {
                    write_batch(&mut batch, filter, writer)?;
                    batch_features = 0;
                    batch_bytes = 0;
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
    filter: &PropertyFilter,
    writer: &mut PmtilesWriter,
) -> io::Result<()> {
    let compressed: Vec<Vec<u8>> = batch
        .par_iter()
        .map(|tile| {
            let (z, x, y) = tile.key;
            let features = tile.members.iter().map(|&i| {
                let cell = &tile.cells[i as usize];
                let geometry = MvtFeature::from_mercator(
                    cell.id,
                    &cell.vertices[..cell.len],
                    z,
                    x,
                    y,
                    TILE_EXTENT,
                    FeatureProperties::default(),
                );
                (geometry, &cell.properties)
            });
            gzip_compress(&encode_layer(
                crate::pmtiles::CELL_LAYER_ID,
                TILE_EXTENT,
                filter,
                features,
            ))
        })
        .collect::<io::Result<_>>()?;
    for (tile, data) in batch.drain(..).zip(compressed) {
        let (z, x, y) = tile.key;
        writer.add_compressed_tile(z, x, y, &data)?;
    }
    Ok(())
}
