//! Background decode orchestration for one raster stream.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use tiff::decoder::DecodingResult;

use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::remote_prefetch::RemoteChunkPrefetchQueue;
use crate::raster::RasterChunk;

use super::budget::decoded_buffer_bytes;
use super::buffer_pool::DecodingBufferPool;
use super::ordered_queue::OrderedPrefetchQueue;
use super::worker::WorkerPanicGuard;

/// Item yielded by the chunk prefetch worker
pub type PrefetchItem = Result<(u32, RasterChunk, DecodingResult)>;

/// Asynchronous double-buffered chunk prefetcher that reuses persistent decoders
/// across one or more background threads with lock-free buffer pooling and bounded in-order delivery.
pub struct PrefetchedChunkReader {
    queue: Arc<OrderedPrefetchQueue<PrefetchItem>>,
    buffer_pool: Arc<DecodingBufferPool>,
    _remote_queue: Option<Arc<RemoteChunkPrefetchQueue>>,
    _worker_handles: Vec<JoinHandle<()>>,
}

impl Drop for PrefetchedChunkReader {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(ref rq) = self._remote_queue {
            rq.cancel();
        }
        for handle in self._worker_handles.drain(..) {
            let _ = handle.join();
        }
    }
}

impl PrefetchedChunkReader {
    /// Spawn a background prefetch thread pool with hardware-scaled worker count.
    /// Uses persistent decoders per worker thread to avoid IFD header re-parsing.
    pub fn spawn(
        reader: GeoTiffStreamReader,
        chunk_indices: Vec<u32>,
        buffer_capacity: usize,
    ) -> Self {
        let default_workers = if reader.is_remote() {
            4
        } else if chunk_indices.len() <= 4 {
            1
        } else {
            thread::available_parallelism()
                .map(|p| (p.get().saturating_sub(2)).clamp(4, 12))
                .unwrap_or(6)
        };
        let capacity = buffer_capacity.max((default_workers * 128).max(1024));
        Self::spawn_with_workers(reader, chunk_indices, capacity, default_workers)
    }

    /// Spawn background prefetch workers with an explicit worker thread count.
    pub fn spawn_with_workers(
        reader: GeoTiffStreamReader,
        chunk_indices: Vec<u32>,
        buffer_capacity: usize,
        num_workers: usize,
    ) -> Self {
        Self::spawn_with_profile(
            reader,
            chunk_indices,
            buffer_capacity,
            num_workers,
            crate::raster::remote_prefetch::DEFAULT_PREFETCH_WORKERS,
            None,
        )
    }

    /// [`Self::spawn_with_workers`] with an explicit remote-fetch worker count and
    /// optional [`RunProfile`](crate::run_profile::RunProfile) telemetry per chunk.
    pub fn spawn_with_profile(
        reader: GeoTiffStreamReader,
        chunk_indices: Vec<u32>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
        profile: Option<Arc<crate::run_profile::RunProfile>>,
    ) -> Self {
        let remote_queue = if reader.is_remote() {
            let remote_config = crate::raster::remote_prefetch::RemotePrefetchConfig {
                num_workers: fetch_workers,
                ..Default::default()
            };
            RemoteChunkPrefetchQueue::spawn_single(&reader, &chunk_indices, Some(remote_config))
                .map(Arc::new)
        } else {
            None
        };

        let total_jobs = chunk_indices.len();
        let queue = Arc::new(OrderedPrefetchQueue::new(
            buffer_capacity.max(16),
            total_jobs,
        ));
        let buffer_pool = Arc::new(DecodingBufferPool::new(buffer_capacity.max(16)));

        if total_jobs == 0 {
            return Self {
                queue,
                buffer_pool,
                _remote_queue: remote_queue,
                _worker_handles: Vec::new(),
            };
        }

        let chunk_indices = Arc::new(chunk_indices);
        let next_job_idx = Arc::new(AtomicUsize::new(0));
        let actual_workers = num_workers.max(1).min(total_jobs);
        let mut handles = Vec::with_capacity(actual_workers);

        for _ in 0..actual_workers {
            let worker_reader = reader.clone();
            let worker_indices = Arc::clone(&chunk_indices);
            let worker_job_idx = Arc::clone(&next_job_idx);
            let worker_queue = Arc::clone(&queue);
            let worker_buffer_pool = Arc::clone(&buffer_pool);
            let worker_remote_queue = remote_queue.clone();
            let worker_profile = profile.clone();

            let handle = thread::spawn(move || {
                let q = Arc::clone(&worker_queue);
                let _panic_guard = WorkerPanicGuard {
                    on_panic: Some(move || {
                        q.fail(Err(DggsStreamError::InvalidParameter(
                            "Decode worker panicked during chunk decompression".to_string(),
                        )));
                    }),
                };

                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut decoder = match worker_reader.open_decoder() {
                        Ok(d) => d,
                        Err(e) => {
                            worker_queue.fail(Err(e));
                            return;
                        }
                    };

                    loop {
                        if worker_queue.is_closed() {
                            break;
                        }
                        let job_id = worker_job_idx.fetch_add(1, Ordering::Relaxed);
                        if job_id >= worker_indices.len() {
                            break;
                        }
                        let chunk_idx = worker_indices[job_id];
                        let recycled_buf = worker_buffer_pool.pop();
                        let timer = worker_profile
                            .as_ref()
                            .map(|_| crate::run_profile::PhaseTimer::start());
                        let prefetched_bytes = worker_remote_queue
                            .as_ref()
                            .filter(|_| !worker_reader.is_planar())
                            .map(|q| q.get_chunk_payload(0, chunk_idx))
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
                                    worker_remote_queue.as_deref().map(|q| (q, 0)),
                                )
                            })
                            .map(|(bounds, data)| (chunk_idx, bounds, data));
                        if let (Some(profile), Some(timer)) = (worker_profile.as_deref(), timer) {
                            use crate::run_profile::{Counter, Phase};
                            timer.stop(profile, Phase::Decode);
                            profile.count(
                                Counter::Chunks,
                                worker_reader.physical_chunks_present(chunk_idx),
                            );
                            if let Ok((_, _, ref data)) = item {
                                profile.count(
                                    Counter::DecodedBytes,
                                    decoded_buffer_bytes(data) as u64,
                                );
                            }
                        }

                        if !worker_queue.push(job_id, item) {
                            break;
                        }
                    }
                }));

                if let Err(payload) = res {
                    let msg = crate::error::panic_payload_to_string(payload);
                    worker_queue.fail(Err(DggsStreamError::InvalidParameter(format!(
                        "Decode worker panicked during chunk decompression: {msg}"
                    ))));
                }
            });
            handles.push(handle);
        }

        Self {
            queue,
            buffer_pool,
            _remote_queue: remote_queue,
            _worker_handles: handles,
        }
    }

    /// Return a single decoded buffer back to the worker pool for zero-allocation reuse.
    pub fn recycle(&self, buf: DecodingResult) {
        self.buffer_pool.push(buf);
    }

    /// Return processed decoding buffers back to the worker pool for zero-allocation reuse
    pub fn recycle_batch(&self, buffers: impl IntoIterator<Item = DecodingResult>) {
        for buf in buffers {
            self.buffer_pool.push(buf);
        }
    }

    /// Pull the next prefetched chunk (blocks if next chunk is still decoding)
    pub fn next_chunk(&self) -> Option<PrefetchItem> {
        self.queue.next()
    }

    /// Pull next batch of ready chunks directly into `batch`.
    pub fn drain_chunk_batch_into(
        &self,
        batch: &mut Vec<PrefetchItem>,
        min_batch: usize,
        max_batch: usize,
    ) -> usize {
        self.queue.drain_into(batch, min_batch, max_batch)
    }

    /// Pull next batch of ready chunks (pulls up to `max_batch` chunks or until EOF)
    pub fn next_chunk_batch(&self, max_batch: usize) -> Vec<PrefetchItem> {
        let mut batch = Vec::with_capacity(max_batch);
        self.drain_chunk_batch_into(&mut batch, 1, max_batch);
        batch
    }
}
