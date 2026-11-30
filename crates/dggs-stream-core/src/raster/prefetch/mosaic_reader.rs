//! Background decode orchestration for latitude-interleaved raster mosaics.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use tiff::decoder::DecodingResult;

use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::ChunkDecoder;
use crate::raster::mosaic::MosaicReader;
use crate::raster::remote_prefetch::RemoteChunkPrefetchQueue;
use crate::raster::RasterChunk;

use super::budget::{decoded_buffer_bytes, DecodeBudget};
use super::cache::{next_tile_uses, DecoderCache, MAX_OPEN_DECODERS_PER_WORKER};
use super::ordered_queue::OrderedPrefetchQueue;
use super::worker::WorkerPanicGuard;

/// Item yielded by the mosaic prefetch worker: (tile_idx, chunk_idx, bounds, data, has_overlap)
pub type MosaicPrefetchItem = Result<(usize, u32, RasterChunk, DecodingResult, bool)>;

/// Multi-file mosaic prefetcher providing globally latitude-interleaved chunk decoding
/// with byte-budgeted buffer reuse and single-hop bounded in-order queueing.
///
/// Every buffer delivered through the queue must be returned with
/// [`PrefetchedMosaicReader::recycle_batch`]; with a finite decode budget an
/// unreturned buffer stays charged until the reader is dropped.
pub struct PrefetchedMosaicReader {
    queue: Arc<OrderedPrefetchQueue<MosaicPrefetchItem>>,
    budget: Arc<DecodeBudget>,
    #[cfg(any(test, feature = "test-hooks"))]
    decoder_opens: Arc<AtomicUsize>,
    _remote_queue: Option<Arc<RemoteChunkPrefetchQueue>>,
    _worker_handles: Vec<JoinHandle<()>>,
}

impl Drop for PrefetchedMosaicReader {
    fn drop(&mut self) {
        self.queue.close();
        self.budget.close();
        if let Some(ref rq) = self._remote_queue {
            rq.cancel();
        }
        for handle in self._worker_handles.drain(..) {
            let _ = handle.join();
        }
    }
}

impl PrefetchedMosaicReader {
    /// Spawn background prefetch thread pool for mosaic ingestion
    pub fn spawn(mosaic: Arc<MosaicReader>, buffer_capacity: usize) -> Self {
        let default_workers = if mosaic.tiles.iter().any(|t| t.reader.is_remote()) {
            4
        } else if mosaic.chunk_refs.len() <= 4 {
            1
        } else {
            thread::available_parallelism()
                .map(|p| (p.get().saturating_sub(2)).clamp(4, 12))
                .unwrap_or(6)
        };
        let capacity = buffer_capacity.max((default_workers * 128).max(1024));
        Self::spawn_with_workers(mosaic, capacity, default_workers)
    }

    /// Spawn background prefetch workers with an explicit worker thread count
    pub fn spawn_with_workers(
        mosaic: Arc<MosaicReader>,
        buffer_capacity: usize,
        num_workers: usize,
    ) -> Self {
        Self::spawn_with_fetch_workers(
            mosaic,
            buffer_capacity,
            num_workers,
            crate::raster::remote_prefetch::DEFAULT_PREFETCH_WORKERS,
        )
    }

    /// Spawn with explicit decode and remote-fetch worker counts.
    pub fn spawn_with_fetch_workers(
        mosaic: Arc<MosaicReader>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
    ) -> Self {
        Self::spawn_with_budget(
            mosaic,
            buffer_capacity,
            num_workers,
            fetch_workers,
            usize::MAX,
        )
    }

    /// Spawn with explicit worker counts and a byte budget covering every
    /// decoded buffer this reader owns or has delivered and not yet recycled.
    pub fn spawn_with_budget(
        mosaic: Arc<MosaicReader>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
        decode_budget_bytes: usize,
    ) -> Self {
        Self::spawn_with_profile(
            mosaic,
            buffer_capacity,
            num_workers,
            fetch_workers,
            decode_budget_bytes,
            None,
        )
    }

    /// [`Self::spawn_with_budget`] that also records fetch and decode time, chunks and
    /// decoded bytes into `profile` (one update per chunk).
    pub fn spawn_with_profile(
        mosaic: Arc<MosaicReader>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
        decode_budget_bytes: usize,
        profile: Option<Arc<crate::run_profile::RunProfile>>,
    ) -> Self {
        let remote_config = crate::raster::remote_prefetch::RemotePrefetchConfig {
            num_workers: fetch_workers,
            ..Default::default()
        };
        let remote_queue =
            RemoteChunkPrefetchQueue::spawn_mosaic(&mosaic, Some(remote_config)).map(Arc::new);
        let total_jobs = mosaic.chunk_refs.len();
        #[cfg(any(test, feature = "test-hooks"))]
        let decoder_opens = Arc::new(AtomicUsize::new(0));
        let queue = Arc::new(OrderedPrefetchQueue::new(
            buffer_capacity.max(16),
            total_jobs,
        ));
        let budget = Arc::new(DecodeBudget::new(
            decode_budget_bytes,
            buffer_capacity.max(16),
        ));

        if total_jobs == 0 {
            return Self {
                queue,
                budget,
                _remote_queue: remote_queue,
                _worker_handles: Vec::new(),
                #[cfg(any(test, feature = "test-hooks"))]
                decoder_opens,
            };
        }

        let next_uses = if mosaic.tiles.len() > MAX_OPEN_DECODERS_PER_WORKER {
            next_tile_uses(&mosaic.chunk_refs, mosaic.tiles.len())
        } else {
            Arc::from([])
        };
        let next_job_idx = Arc::new(AtomicUsize::new(0));
        let actual_workers = num_workers.max(1).min(total_jobs);
        let mut handles = Vec::with_capacity(actual_workers);

        for _ in 0..actual_workers {
            let worker_mosaic = Arc::clone(&mosaic);
            let worker_job_idx = Arc::clone(&next_job_idx);
            let worker_queue = Arc::clone(&queue);
            let worker_budget = Arc::clone(&budget);
            let worker_remote_queue = remote_queue.clone();
            let worker_next_uses = Arc::clone(&next_uses);
            let worker_profile = profile.clone();
            #[cfg(any(test, feature = "test-hooks"))]
            let worker_decoder_opens = Arc::clone(&decoder_opens);

            let handle = thread::spawn(move || {
                let q = Arc::clone(&worker_queue);
                let b = Arc::clone(&worker_budget);
                let _panic_guard = WorkerPanicGuard {
                    on_panic: Some(move || {
                        b.close();
                        q.fail(Err(DggsStreamError::InvalidParameter(
                            "Mosaic decode worker panicked during chunk decompression".to_string(),
                        )));
                    }),
                };

                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut decoders: DecoderCache<ChunkDecoder<'_>> =
                        DecoderCache::new(MAX_OPEN_DECODERS_PER_WORKER, worker_next_uses);

                    loop {
                        if worker_queue.is_closed() {
                            break;
                        }
                        let job_id = worker_job_idx.fetch_add(1, Ordering::Relaxed);
                        if job_id >= worker_mosaic.chunk_refs.len() {
                            break;
                        }
                        let chunk_ref = worker_mosaic.chunk_refs[job_id];
                        let tile_idx = chunk_ref.tile_idx;
                        let chunk_idx = chunk_ref.chunk_idx;
                        let has_overlap = chunk_ref.has_overlap;

                        let reader = &worker_mosaic.tiles[tile_idx].reader;
                        let Some((recycled_buf, charged)) =
                            worker_budget.acquire(job_id, reader.decoded_chunk_bytes())
                        else {
                            break;
                        };
                        let decoder = match decoders.get_or_try_open(tile_idx, job_id, || {
                            let decoder = reader.open_decoder()?;
                            #[cfg(any(test, feature = "test-hooks"))]
                            worker_decoder_opens.fetch_add(1, Ordering::Relaxed);
                            Ok::<_, DggsStreamError>(decoder)
                        }) {
                            Ok(d) => d,
                            Err(e) => {
                                worker_budget.settle(charged, 0);
                                worker_budget.close();
                                worker_queue.fail(Err(e));
                                return;
                            }
                        };

                        // Telemetry is per chunk: two clock reads around each stage.
                        let timer = worker_profile
                            .as_ref()
                            .map(|_| crate::run_profile::PhaseTimer::start());
                        let prefetched_bytes = worker_remote_queue
                            .as_ref()
                            .filter(|_| !reader.is_planar())
                            .map(|q| q.get_chunk_payload(tile_idx, chunk_idx))
                            .transpose()
                            .map(Option::flatten);
                        let timer = match (worker_profile.as_deref(), timer) {
                            (Some(profile), Some(timer)) => {
                                if worker_remote_queue.is_some() {
                                    timer.stop(profile, crate::run_profile::Phase::Fetch);
                                }
                                Some(crate::run_profile::PhaseTimer::start())
                            }
                            _ => None,
                        };

                        let item = prefetched_bytes
                            .and_then(|payload| {
                                decoder.read_worker_chunk(
                                    chunk_idx,
                                    payload.as_deref(),
                                    recycled_buf,
                                    worker_remote_queue.as_deref().map(|q| (q, tile_idx)),
                                )
                            })
                            .map(|(bounds, data)| (tile_idx, chunk_idx, bounds, data, has_overlap));
                        let actual = item
                            .as_ref()
                            .map_or(0, |(_, _, _, data, _)| decoded_buffer_bytes(data));
                        if let (Some(profile), Some(timer)) = (worker_profile.as_deref(), timer) {
                            use crate::run_profile::{Counter, Phase};
                            timer.stop(profile, Phase::Decode);
                            profile
                                .count(Counter::Chunks, reader.physical_chunks_present(chunk_idx));
                            profile.count(Counter::DecodedBytes, actual as u64);
                        }
                        worker_budget.settle(charged, actual);

                        if !worker_queue.push(job_id, item) {
                            worker_budget.settle(actual, 0);
                            break;
                        }
                    }
                }));

                if let Err(payload) = res {
                    let msg = crate::error::panic_payload_to_string(payload);
                    worker_budget.close();
                    worker_queue.fail(Err(DggsStreamError::InvalidParameter(format!(
                        "Mosaic decode worker panicked during chunk decompression: {msg}"
                    ))));
                }
            });
            handles.push(handle);
        }

        Self {
            queue,
            budget,
            _remote_queue: remote_queue,
            _worker_handles: handles,
            #[cfg(any(test, feature = "test-hooks"))]
            decoder_opens,
        }
    }

    /// Successful decoder opens, exposed only for cache regression tests.
    #[doc(hidden)]
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn decoder_open_count(&self) -> usize {
        self.decoder_opens.load(Ordering::Relaxed)
    }

    /// Return processed decoding buffers for reuse, releasing their budget
    /// charge when the idle pool is full.
    pub fn recycle_batch(&self, buffers: impl IntoIterator<Item = DecodingResult>) {
        for buf in buffers {
            self.budget.recycle(buf);
        }
    }

    /// Highest decoded-buffer bytes charged at once, including idle buffers.
    pub fn peak_decoded_bytes(&self) -> usize {
        self.budget.peak_bytes()
    }

    /// Decoded-buffer bytes currently charged, including idle buffers.
    pub fn decoded_bytes_in_use(&self) -> usize {
        self.budget.used_bytes()
    }

    /// Pull next prefetched chunk
    pub fn next_chunk(&self) -> Option<MosaicPrefetchItem> {
        self.queue.next()
    }

    /// Pull next batch of ready chunks directly into `batch`
    pub fn drain_chunk_batch_into(
        &self,
        batch: &mut Vec<MosaicPrefetchItem>,
        min_batch: usize,
        max_batch: usize,
    ) -> usize {
        self.queue.drain_into(batch, min_batch, max_batch)
    }

    /// Pull next batch of ready chunks (pulls up to `max_batch` chunks or until EOF)
    pub fn next_chunk_batch(&self, max_batch: usize) -> Vec<MosaicPrefetchItem> {
        let mut batch = Vec::with_capacity(max_batch);
        self.drain_chunk_batch_into(&mut batch, 1, max_batch);
        batch
    }
}
