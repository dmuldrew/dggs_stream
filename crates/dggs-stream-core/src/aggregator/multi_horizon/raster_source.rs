//! The raster reader as a [`ChunkSource`]: a mosaic's decoded chunks, in its
//! `chunk_refs` order, with certified bounds on the chunks not yet returned.
//!
//! Each chunk of the source is a *batch* of decoded raster chunks, sized so that the
//! horizon maps can absorb it (see [`RasterChunks::new`]). The bound after a batch is
//! the largest bound of every raster chunk still unread, in the stream's
//! [`EvictionSpace`]: latitude, Albers reference rows or column bands.

use std::sync::Arc;

use super::coordinates::eviction_north_bound;
use super::eviction_space::EvictionSpace;
use crate::error::{DggsStreamError, Result};
use crate::raster::mosaic::MosaicReader;
use crate::raster::prefetch::{MosaicPrefetchItem, PrefetchedMosaicReader};
use crate::source::{ChunkSource, EvictionKey};

/// A mosaic's decoded chunks as a [`ChunkSource`] (see the module docs).
pub struct RasterChunks {
    prefetcher: Option<PrefetchedMosaicReader>,
    mosaic: Arc<MosaicReader>,
    key: EvictionKey,
    /// `suffix_lat[k]`: the northernmost latitude of raster chunks `k..`, `-inf` past
    /// the last. `+inf` for chunks whose bound cannot be certified.
    suffix_lat: Vec<f64>,
    /// Suffix maxima of chunk bounds in the eviction space when it is not latitude.
    suffix_key: Option<Vec<f64>>,
    /// Raster chunks returned so far.
    returned: usize,
    /// Most raster chunks per batch.
    batch_size: usize,
    /// Pixels after which a batch stops.
    batch_pixels: usize,
    /// Nanoseconds spent waiting for the prefetcher.
    wait_ns: u64,
    /// The prefetcher's peak decoded bytes, kept once it has been dropped.
    peak_decoded_bytes: usize,
}

impl RasterChunks {
    /// The chunks of `mosaic`, read by `prefetcher` (none: the source is empty, and
    /// fails if the mosaic has chunks), with bounds in `space`. A batch stops at
    /// `batch_size` raster chunks or once it holds `batch_pixels` pixels.
    pub fn new(
        mosaic: Arc<MosaicReader>,
        prefetcher: Option<PrefetchedMosaicReader>,
        space: &EvictionSpace,
        batch_size: usize,
        batch_pixels: usize,
    ) -> Self {
        // Bounds cover whole chunks and all subpixel offsets. Unknown projected
        // chunks get +infinity; once they are read a later suffix can still
        // become certifiable.
        let n = mosaic.chunk_refs.len();
        let suffix = |bound: &dyn Fn(usize) -> f64| {
            let mut suffix = vec![f64::NEG_INFINITY; n + 1];
            for k in (0..n).rev() {
                suffix[k] = suffix[k + 1].max(bound(k));
            }
            suffix
        };
        let chunk = |k: usize| {
            let reference = mosaic.chunk_refs[k];
            let tile = &mosaic.tiles[reference.tile_idx];
            let bounds = tile.reader.chunk_layout.get_chunk_bounds(
                reference.chunk_idx,
                tile.reader.metadata.width,
                tile.reader.metadata.height,
            );
            (bounds, tile)
        };
        let suffix_lat = suffix(&|k| {
            let (bounds, tile) = chunk(k);
            eviction_north_bound(
                &bounds,
                &tile.reader.metadata.geotransform,
                &tile.crs_transformer,
            )
        });
        let suffix_key = space.uses_custom_keys().then(|| {
            suffix(&|k| {
                let (bounds, tile) = chunk(k);
                space.chunk_bound(
                    &bounds,
                    &tile.reader.metadata.geotransform,
                    &tile.crs_transformer,
                )
            })
        });
        let key = match space {
            EvictionSpace::Latitude => EvictionKey::Latitude,
            EvictionSpace::Rows(_) => EvictionKey::RasterRows,
            EvictionSpace::ColumnBands(_) => EvictionKey::ColumnBands,
        };
        Self {
            prefetcher,
            mosaic,
            key,
            suffix_lat,
            suffix_key,
            returned: 0,
            batch_size: batch_size.max(1),
            batch_pixels,
            wait_ns: 0,
            peak_decoded_bytes: 0,
        }
    }

    /// Whether some chunk suffix has a certified bound, so cells can complete before
    /// the end.
    pub fn bounds_any_suffix(&self) -> bool {
        self.suffix_key
            .as_ref()
            .unwrap_or(&self.suffix_lat)
            .iter()
            .any(|v| v.is_finite())
    }

    /// The northernmost latitude of every raster chunk not yet returned. Equal to
    /// [`ChunkSource::unread_bound`] when keys are latitudes.
    pub fn unread_lat_bound(&self) -> f64 {
        self.suffix_lat[self.returned]
    }

    /// Raster chunks returned so far.
    pub fn returned(&self) -> usize {
        self.returned
    }

    /// Nanoseconds spent waiting for decoded chunks.
    pub fn wait_ns(&self) -> u64 {
        self.wait_ns
    }

    /// The most decoded bytes held at once.
    pub fn peak_decoded_bytes(&self) -> usize {
        self.prefetcher
            .as_ref()
            .map_or(self.peak_decoded_bytes, |p| p.peak_decoded_bytes())
    }

    /// Return a batch's decode buffers to the prefetcher for reuse.
    pub fn recycle(&self, batch: Vec<MosaicPrefetchItem>) {
        if let Some(prefetcher) = &self.prefetcher {
            prefetcher.recycle_batch(
                batch
                    .into_iter()
                    .filter_map(|item| item.ok().map(|(_, _, _, data, _)| data)),
            );
        }
    }

    /// Stop reading: the prefetcher and its decoded chunks are dropped.
    pub fn abort(&mut self) {
        if let Some(prefetcher) = self.prefetcher.take() {
            self.peak_decoded_bytes = prefetcher.peak_decoded_bytes();
        }
    }

    /// Raster chunks for the next batch. The horizon maps hold every cell of a batch
    /// until it is merged, so a batch stops once its chunks reach `batch_pixels`
    /// (about two waves of worker windows, enough to keep every worker busy), or at
    /// `batch_size` chunks. Counting only chunks let batches of large strips or tiles
    /// grow with the worker count, and fine resolutions then spilled. Chunks arrive
    /// in `chunk_refs` order, so the upcoming chunks' sizes are known here, even in
    /// mixed mosaics.
    fn next_batch_len(&self) -> usize {
        let upcoming = self
            .mosaic
            .chunk_refs
            .get(self.returned..)
            .unwrap_or_default();
        let mut pixels = 0usize;
        let mut len = 0;
        for chunk in upcoming.iter().take(self.batch_size) {
            let layout = &self.mosaic.tiles[chunk.tile_idx].reader.chunk_layout;
            pixels = pixels.saturating_add(
                (layout.chunk_width as usize).saturating_mul(layout.chunk_height as usize),
            );
            len += 1;
            if pixels >= self.batch_pixels {
                break;
            }
        }
        len.max(1)
    }
}

impl ChunkSource for RasterChunks {
    type Chunk = Vec<MosaicPrefetchItem>;

    fn eviction_key(&self) -> EvictionKey {
        self.key
    }

    fn next_chunk(&mut self) -> Result<Option<Self::Chunk>> {
        let started = std::time::Instant::now();
        let len = self.next_batch_len();
        let mut items = Vec::with_capacity(len);
        if let Some(prefetcher) = &self.prefetcher {
            prefetcher.drain_chunk_batch_into(&mut items, 1, len);
        }
        self.wait_ns += started.elapsed().as_nanos() as u64;
        if items.is_empty() {
            let total = self.mosaic.chunk_refs.len();
            if self.returned != total {
                self.abort();
                return Err(DggsStreamError::StreamFailed(format!(
                    "Prefetch ended after {} of {} chunks",
                    self.returned, total
                )));
            }
            self.abort();
            return Ok(None);
        }
        let next_returned = self.returned.saturating_add(items.len());
        if next_returned > self.mosaic.chunk_refs.len() {
            self.abort();
            return Err(DggsStreamError::StreamFailed(format!(
                "Prefetch yielded {next_returned} chunks, expected at most {}",
                self.mosaic.chunk_refs.len()
            )));
        }
        self.returned = next_returned;
        Ok(Some(items))
    }

    fn unread_bound(&self) -> f64 {
        self.suffix_key
            .as_ref()
            .map_or(self.suffix_lat[self.returned], |suffix| {
                suffix[self.returned]
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raster::geotiff::GeoTiffStreamReader;
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    /// A 256×256 Gray8 GeoTIFF from 38°N, 0.001° pixels, in 32-row strips.
    fn write_strips(path: &std::path::Path) {
        const GEOKEYS: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
        let file = std::fs::File::create(path).unwrap();
        let mut encoder = TiffEncoder::new(std::io::BufWriter::new(file)).unwrap();
        let mut image = encoder.new_image::<colortype::Gray8>(256, 256).unwrap();
        image.rows_per_strip(32).unwrap();
        let encoder = image.encoder();
        encoder
            .write_tag(
                Tag::ModelTiepointTag,
                &[0.0, 0.0, 0.0, -122.0, 38.0, 0.0][..],
            )
            .unwrap();
        encoder
            .write_tag(Tag::ModelPixelScaleTag, &[0.001, 0.001, 0.0][..])
            .unwrap();
        encoder
            .write_tag(Tag::Unknown(34735), &GEOKEYS[..])
            .unwrap();
        image.write_data(&[1u8; 256 * 256]).unwrap();
    }

    fn mosaic() -> (tempfile::NamedTempFile, Arc<MosaicReader>) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        write_strips(tmp.path());
        let reader = GeoTiffStreamReader::open(tmp.path()).unwrap();
        let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());
        (tmp, mosaic)
    }

    #[test]
    fn batches_cover_every_chunk_with_falling_bounds() {
        let (_tmp, mosaic) = mosaic();
        let total = mosaic.chunk_refs.len();
        assert_eq!(total, 8);
        let prefetcher = PrefetchedMosaicReader::spawn(Arc::clone(&mosaic), 4);
        // Two 32-row strips (2 × 8,192 pixels) per batch.
        let mut source = RasterChunks::new(
            Arc::clone(&mosaic),
            Some(prefetcher),
            &EvictionSpace::Latitude,
            8,
            2 * 256 * 32,
        );
        assert_eq!(source.eviction_key(), EvictionKey::Latitude);
        assert!(source.bounds_any_suffix());
        let mut bound = source.unread_bound();
        assert!(bound >= 38.0, "{bound}");
        let mut seen = 0;
        while let Some(batch) = source.next_chunk().unwrap() {
            assert!(batch.len() <= 2);
            seen += batch.len();
            assert_eq!(source.returned(), seen);
            let next = source.unread_bound();
            assert!(next <= bound, "bounds never rise: {next} after {bound}");
            assert_eq!(next, source.unread_lat_bound());
            if seen < total {
                // The unread strips start at most a pixel or so north of their top row.
                let top = 38.0 - 0.001 * 32.0 * seen as f64;
                assert!(next >= top - 1e-9 && next < top + 0.01, "{next} vs {top}");
            }
            bound = next;
            for item in &batch {
                assert!(item.is_ok());
            }
            source.recycle(batch);
        }
        assert_eq!(seen, total);
        assert_eq!(source.unread_bound(), f64::NEG_INFINITY);
    }

    #[test]
    fn a_source_that_stops_early_fails() {
        let (_tmp, mosaic) = mosaic();
        let mut source = RasterChunks::new(mosaic, None, &EvictionSpace::Latitude, 8, 1);
        let err = source.next_chunk().unwrap_err().to_string();
        assert!(err.contains("Prefetch ended after 0 of 8 chunks"), "{err}");
    }
}
