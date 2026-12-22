//! Processing of one prefetched batch: sampling windows, horizon merge, eviction and spill.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::eviction_space::CellKeys;
use super::super::partition::PartialCell;
use super::super::sharded_map::AccumulatorMerge;
use super::super::walker::WalkContext;
use super::pipeline::{
    run_pipelined, run_serial, spill_resolution, CellMaps, MergeTarget, WindowJob, WindowJobs,
};
use super::{HorizonStreamKernel, MultiHorizonStreamer};
use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::sampling::{SamplePoint, SamplingPattern};
use crate::error::{DggsStreamError, Result};
use crate::raster::mosaic::{MosaicReader, TileOwner};
use crate::raster::prefetch::MosaicPrefetchItem;
use crate::raster::RasterChunk;

/// The tiles, `among` those given, that may take samples of the window `chunk` of `tile`.
fn window_rivals(
    mosaic: &MosaicReader,
    tile: usize,
    chunk: &RasterChunk,
    sampling: &SamplingPattern,
    among: Option<&[usize]>,
) -> Vec<usize> {
    let extent = |offset: u32, len: u32, at: fn(&SamplePoint) -> f64| {
        let (lo, hi) = sampling
            .points
            .iter()
            .map(at)
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), d| {
                (lo.min(d), hi.max(d))
            });
        let first = f64::from(offset);
        (first + lo, first + f64::from(len.max(1) - 1) + hi)
    };
    let cols = extent(chunk.col_offset, chunk.width, |p| p.dx);
    let rows = extent(chunk.row_offset, chunk.height, |p| p.dy);
    mosaic.rivals(tile, cols, rows, among)
}

impl<K: HorizonStreamKernel> MultiHorizonStreamer<K> {
    /// Emit one final cell. In sorted EOF order siblings are contiguous, so a
    /// parent's group is decomposed as soon as the stream moves past it.
    pub(super) fn emit_final(&mut self, res_idx: usize, key: u64, acc: K::Accumulator) {
        if let Some(partition) = &mut self.partition {
            if !partition.classifier.is_interior(key) {
                // Other partitions may hold samples of this cell: hand its state on
                // unfiltered, since only the merged state can be filtered.
                let bytes = size_of::<PartialCell<K::Accumulator>>() + acc.heap_bytes();
                partition.partials.push_sized(
                    PartialCell {
                        resolution: self.resolution_u8s[res_idx],
                        cell_id: key,
                        accumulator: acc,
                    },
                    bytes,
                );
                return;
            }
        }
        if self.compactor.is_enabled() && self.finishing {
            let parent = self.grid.immediate_parent(key).map(|(_, p)| p);
            if parent != self.compaction_parent {
                if let Some(previous) = self.compaction_parent {
                    self.compactor
                        .flush_parent(previous, &self.kernel, &mut self.output_buffer);
                }
                self.compaction_parent = parent;
            }
        }
        self.compactor.push_cell(
            &self.kernel,
            self.resolution_u8s[res_idx],
            key,
            acc,
            &mut self.output_buffer,
        );
    }

    pub(super) fn spill_resolution(&mut self, index: usize) -> Result<()> {
        spill_resolution(
            &mut self.resolution_shards,
            &mut self.spill_runs,
            &mut self.metrics,
            index,
        )
    }

    /// Aggregate a batch's windows into the horizon maps.
    ///
    /// Windows run on long-lived workers that take jobs as they become free,
    /// so no worker waits for a wave's slowest window. Each job fills its own
    /// map set, and the calling thread merges the sets strictly in window
    /// order while later windows still run, so results do not depend on
    /// timing. At most `worker_maps.len()` sets are in flight; a set returns
    /// to the pool once merged. Cells new to a horizon map get their eviction
    /// keys (a cell-boundary computation each) from the workers too, as extra
    /// jobs, and the keys are queued in creation order at the end of the
    /// batch, before any eviction can need them.
    pub(super) fn process_batch(&mut self, items: &mut [MosaicPrefetchItem]) -> Result<()> {
        let mosaic = &*self.mosaic;
        let jobs = WindowJobs::new(
            items,
            mosaic,
            self.worker_pixels,
            &mut self.metrics.decoded_bytes,
        )?;
        let job_count = jobs.len();
        if job_count == 0 {
            return Ok(());
        }
        let mut band_presence = HashMap::new();
        let mut masks = HashMap::new();
        // The tiles that may take samples of each chunk; its windows narrow them further.
        let mut rivals = HashMap::new();
        for item in items.iter().flatten() {
            let (tile, index, bounds, _, overlap) = item;
            let reader = &mosaic.tiles[*tile].reader;
            if *overlap {
                let found = window_rivals(mosaic, *tile, bounds, &self.sampling, None);
                if !found.is_empty() {
                    rivals.insert((*tile, *index), found);
                }
            }
            let slots = usize::from(reader.metadata.samples_per_pixel);
            if reader.is_planar() && reader.physical_chunks_present(*index) < slots as u64 {
                let present: Vec<_> = (0..slots)
                    .map(|slot| reader.band_chunk_present(*index, slot))
                    .collect();
                band_presence.insert((*tile, *index), present);
            }
            if reader.has_internal_mask() && !reader.is_sparse_chunk(*index) {
                if let Some(mask) = reader.read_mask(*bounds, &mut self.mask_cache)? {
                    masks.insert((*tile, *index), mask);
                }
            }
        }
        let mut free = std::mem::take(&mut self.worker_maps);
        let new_cells = std::mem::take(&mut self.new_cell_buffer);
        let key_chunks = std::mem::take(&mut self.key_chunk_buffer);
        let map_sets = free.len();
        let set_budget = self.worker_budget / map_sets.max(1);
        let Self {
            kernel,
            grid,
            resolutions,
            resolution_u8s,
            sampling,
            bbox,
            apply_scale_offset,
            emit_nodata,
            histogram_bins,
            run_profile,
            nodata,
            eviction_space,
            resolution_shards,
            spill_runs,
            compactor,
            metrics,
            peak_active_bytes,
            accumulator_limit,
            map_budget,
            pool,
            worker_tasks,
            transform_failure_counter,
            finished_sets,
            ..
        } = self;
        let run_profile = run_profile.as_deref();
        let (kernel, mosaic, grid, resolutions, resolution_u8s, sampling, eviction_space) = (
            &*kernel,
            mosaic,
            *grid,
            &*resolutions,
            &*resolution_u8s,
            &*sampling,
            &*eviction_space,
        );
        let (active, peak) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let run_window = |job: WindowJob<'_>, maps: &mut CellMaps<K::Accumulator>| {
            peak.fetch_max(
                active.fetch_add(1, Ordering::Relaxed) + 1,
                Ordering::Relaxed,
            );
            let (tile_idx, index, chunk, samples, stride, _) = &job;
            let tile = &mosaic.tiles[*tile_idx];
            let rivals = rivals
                .get(&(*tile_idx, *index))
                .map_or_else(Vec::new, |among| {
                    window_rivals(mosaic, *tile_idx, chunk, sampling, Some(among))
                });
            let scope = super::super::profile::WorkerScope::new();
            // Telemetry is per window: one check here, clock reads only when asked for.
            let timer = run_profile.map(|_| crate::run_profile::PhaseTimer::start());
            let start = std::time::Instant::now();
            let window = WalkContext {
                chunk,
                grid,
                resolutions,
                resolution_u8s,
                crs: &tile.crs_transformer,
                gt: &tile.reader.metadata.geotransform,
                sampling,
                bbox: *bbox,
                stride: *stride,
                samples_per_pixel: tile.reader.metadata.samples_per_pixel,
                owner: TileOwner::new(mosaic, *tile_idx, &rivals),
                band_scaling: if *apply_scale_offset {
                    &tile.reader.metadata.band_scaling
                } else {
                    &[]
                },
                mask: masks.get(&(*tile_idx, *index)),
                band_presence: band_presence.get(&(*tile_idx, *index)).map(Vec::as_slice),
                alpha_sample: tile.reader.metadata.alpha_sample,
                emit_nodata: *emit_nodata,
                histogram_bins: histogram_bins.as_deref(),
            };
            kernel.process_window(
                &window,
                *samples,
                nodata.or(tile.reader.metadata.nodata),
                maps,
            );
            active.fetch_sub(1, Ordering::Relaxed);
            if let (Some(profile), Some(timer)) = (run_profile, timer) {
                use crate::run_profile::{Counter, Phase};
                timer.stop(profile, Phase::Kernel);
                let pixels = u64::from(chunk.width) * u64::from(chunk.height);
                profile.count(Counter::PixelsRead, pixels);
                if !cfg!(feature = "stream-profile") {
                    let samples = pixels * sampling.points.len() as u64;
                    let (crs_ns, index_ns) = estimate_sample_costs(&window);
                    profile.add(Phase::KernelCrs, (crs_ns * samples as f64) as u64, None);
                    profile.add(Phase::KernelIndex, (index_ns * samples as f64) as u64, None);
                }
            }
            (scope.snapshot(), start.elapsed().as_nanos() as u64)
        };
        let compute_keys = |cells: &[(usize, u64)]| -> Vec<CellKeys> {
            cells
                .iter()
                .map(|&(_, cell)| eviction_space.cell_keys_for(grid, cell))
                .collect()
        };
        let compactor_bytes = compactor.estimated_bytes();
        let mut target = MergeTarget {
            shards: resolution_shards,
            spill_runs,
            metrics,
            peak_active_bytes,
            failure_counter: transform_failure_counter.as_ref(),
            compactor_bytes,
            accumulator_limit: *accumulator_limit,
            map_budget: *map_budget,
            set_budget,
            map_sets,
            new_cells,
            key_chunks,
        };

        // Execution policy: a Rayon worker waiting on a join steals unrelated
        // tasks from its own pool, which deadlocks if such a task needs a lock
        // the caller holds (e.g. a shared streamer mutex). So callers on a
        // Rayon worker either hand the batch to the dedicated pool through a
        // helper OS thread, which blocks without stealing, or, with no
        // dedicated pool, run it serially.
        let t = std::time::Instant::now();
        target.metrics.waves += 1;
        let workers = (*worker_tasks).min(job_count);
        // A panic unwinds past the restore at the end of this function, and the
        // sets it held (in flight or being merged) are lost with it. Catch it,
        // refill the pool and resume, so a caught panic does not leave the
        // streamer with fewer map sets (or none) for later batches.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &*pool {
            // One window (or one worker) gains nothing from the pipeline;
            // running it here saves the channels and task spawns.
            _ if workers <= 1 => {
                run_serial(jobs, &mut free, &run_window, &compute_keys, &mut target)
            }
            Some(p) if p.current_thread_index().is_some() => {
                target.metrics.serial_waves += 1;
                run_serial(jobs, &mut free, &run_window, &compute_keys, &mut target)
            }
            Some(p) if rayon::current_thread_index().is_some() => {
                target.metrics.bridged_waves += 1;
                std::thread::scope(|s| {
                    s.spawn(|| {
                        p.in_place_scope(|scope| {
                            run_pipelined(
                                scope,
                                workers,
                                jobs,
                                &mut free,
                                &run_window,
                                &compute_keys,
                                &mut target,
                                finished_sets,
                            )
                        })
                    })
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
            }
            Some(p) => p.in_place_scope(|scope| {
                run_pipelined(
                    scope,
                    workers,
                    jobs,
                    &mut free,
                    &run_window,
                    &compute_keys,
                    &mut target,
                    finished_sets,
                )
            }),
            None if rayon::current_thread_index().is_some() => {
                target.metrics.serial_waves += 1;
                run_serial(jobs, &mut free, &run_window, &compute_keys, &mut target)
            }
            None => rayon::in_place_scope(|scope| {
                run_pipelined(
                    scope,
                    workers,
                    jobs,
                    &mut free,
                    &run_window,
                    &compute_keys,
                    &mut target,
                    finished_sets,
                )
            }),
        }));
        let result = match outcome {
            Ok(result) => result,
            Err(panic) => {
                free.iter_mut().flatten().for_each(HashMap::clear);
                free.resize_with(map_sets, || {
                    (0..resolution_u8s.len())
                        .map(|_| HashMap::with_hasher(CellIdBuildHasher))
                        .collect()
                });
                self.worker_maps = free;
                std::panic::resume_unwind(panic);
            }
        };
        let kernel_ns = t.elapsed().as_nanos() as u64;
        let MergeTarget {
            shards,
            mut key_chunks,
            mut new_cells,
            ..
        } = target;
        // Queue eviction keys in the order the cells were created, so pop
        // order (ties included) does not depend on which worker finished first.
        if result.is_ok() {
            key_chunks.sort_unstable_by_key(|(chunk, _, _)| *chunk);
            for (_, cells, keys) in key_chunks.drain(..) {
                for ((res, cell), keys) in cells.into_iter().zip(keys) {
                    shards[res].push_eviction(cell, keys);
                }
            }
        }
        key_chunks.clear();
        new_cells.clear();
        let metrics = &mut self.metrics;
        metrics.peak_concurrent_jobs = metrics
            .peak_concurrent_jobs
            .max(peak.load(Ordering::Relaxed));
        metrics.kernel_wall_ns += kernel_ns;
        self.worker_maps = free;
        self.new_cell_buffer = new_cells;
        self.key_chunk_buffer = key_chunks;
        result?;
        self.kernel.finish_batch()?;
        let failures = self.metrics.worker.transform_failures;
        if self.strict_transforms && failures > 0 {
            return Err(DggsStreamError::TransformFailures(failures));
        }
        Ok(())
    }
}

/// Nanoseconds one sample of `window` costs to transform to WGS84 and to index at every
/// resolution, timed on a few pixel centers spread over the window. Only run for a scan
/// with a runtime profile; the scan itself often does better per sample (row caches,
/// runs of pixels sharing a cell), so these are upper estimates.
fn estimate_sample_costs(window: &WalkContext<'_>) -> (f64, f64) {
    const PROBES: u32 = 16;
    let chunk = window.chunk;
    let mut located = [(0.0f64, 0.0f64); PROBES as usize];
    let mut found = 0usize;
    // One untimed pass first: the scan's own samples run with warm caches.
    for i in 0..PROBES {
        let t = (f64::from(i) + 0.5) / f64::from(PROBES);
        let col = f64::from(chunk.col_offset) + t * f64::from(chunk.width);
        let row = f64::from(chunk.row_offset) + t * f64::from(chunk.height);
        let (x, y) = window.gt.pixel_to_coord(col, row);
        if let Ok((lon, lat)) = window.crs.transform_point(x, y) {
            for &res in window.resolution_u8s {
                std::hint::black_box(window.grid.cell_at(lat, lon, res));
            }
        }
    }
    let start = std::time::Instant::now();
    for i in 0..PROBES {
        let t = (f64::from(i) + 0.5) / f64::from(PROBES);
        let col = f64::from(chunk.col_offset) + t * f64::from(chunk.width);
        let row = f64::from(chunk.row_offset) + t * f64::from(chunk.height);
        let (x, y) = window.gt.pixel_to_coord(col, row);
        if let Ok((lon, lat)) = window.crs.transform_point(x, y) {
            located[found] = (lon, lat);
            found += 1;
        }
    }
    let crs_ns = start.elapsed().as_nanos() as f64 / f64::from(PROBES);
    if found == 0 {
        return (crs_ns, 0.0);
    }
    let start = std::time::Instant::now();
    for &(lon, lat) in &located[..found] {
        for &res in window.resolution_u8s {
            std::hint::black_box(window.grid.cell_at(lat, lon, res));
        }
    }
    (crs_ns, start.elapsed().as_nanos() as f64 / found as f64)
}
