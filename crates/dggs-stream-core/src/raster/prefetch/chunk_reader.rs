//! Background decode orchestration for one raster stream.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use tiff::decoder::DecodingResult;

use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::remote_prefetch::RemoteChunkPrefetchQueue;
use crate::raster::RasterChunk;

use super::budget::{decoded_buffer_bytes, DecodeBudget};
use super::ordered_queue::OrderedPrefetchQueue;
use super::worker::WorkerPanicGuard;

/// Item yielded by the chunk prefetch worker
pub type PrefetchItem = Result<(u32, RasterChunk, DecodingResult)>;

/// Decoded chunk delivered by [`PrefetchedChunkReader::next_chunk_classified`].
#[derive(Debug)]
pub(crate) enum PrefetchedChunk {
    /// Decoded buffer charged to the decode budget until recycled or released.
    Data(DecodingResult),
    /// Decoded chunk verified to contain only NoData for the reader's configured
    /// NoData filter; its buffer was already recycled on the decode worker thread.
    AllNoData,
}

/// Classified item yielded by [`PrefetchedChunkReader::next_chunk_classified`].
pub(crate) type ClassifiedPrefetchItem = Result<(u32, RasterChunk, PrefetchedChunk)>;

fn has_valid_single_band_stride(bounds: &RasterChunk, data: &DecodingResult) -> bool {
    let samples_len = match data {
        DecodingResult::U8(v) => v.len(),
        DecodingResult::U16(v) => v.len(),
        DecodingResult::U32(v) => v.len(),
        DecodingResult::U64(v) => v.len(),
        DecodingResult::I8(v) => v.len(),
        DecodingResult::I16(v) => v.len(),
        DecodingResult::I32(v) => v.len(),
        DecodingResult::I64(v) => v.len(),
        DecodingResult::F32(v) => v.len(),
        DecodingResult::F64(v) => v.len(),
        DecodingResult::F16(v) => v.len(),
    };
    let width = bounds.width as usize;
    let height = bounds.height as usize;
    let Some(min_len) = width.checked_mul(height) else {
        return false;
    };
    let row_stride = samples_len.checked_div(height).unwrap_or(width).max(width);
    samples_len >= min_len && (height == 0 || (height - 1) * row_stride + width <= samples_len)
}

fn into_prefetch_item(item: ClassifiedPrefetchItem) -> PrefetchItem {
    item.and_then(|(idx, bounds, chunk)| match chunk {
        PrefetchedChunk::Data(data) => Ok((idx, bounds, data)),
        PrefetchedChunk::AllNoData => Err(DggsStreamError::StreamFailed(
            "all-NoData chunk pulled via unclassified next_chunk".into(),
        )),
    })
}

/// Asynchronous double-buffered chunk prefetcher that reuses persistent decoders
/// across one or more background threads with byte-budgeted buffer reuse and bounded
/// in-order delivery.
///
/// With a finite decode budget ([`Self::spawn_with_budget`]) every buffer delivered
/// through the queue must be returned with [`Self::recycle`] (or uncharged with
/// [`Self::release`] when it is dropped instead); an unreturned buffer stays charged
/// until the reader is dropped.
pub struct PrefetchedChunkReader {
    queue: Arc<OrderedPrefetchQueue<ClassifiedPrefetchItem>>,
    budget: Arc<DecodeBudget>,
    nodata_filter: Option<Option<f64>>,
    _remote_queue: Option<Arc<RemoteChunkPrefetchQueue>>,
    _worker_handles: Vec<JoinHandle<()>>,
}

impl Drop for PrefetchedChunkReader {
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
        Self::spawn_with_budget(
            reader,
            chunk_indices,
            buffer_capacity,
            num_workers,
            fetch_workers,
            usize::MAX,
            profile,
        )
    }

    /// [`Self::spawn_with_profile`] with a byte budget covering every decoded buffer
    /// this reader is decoding, has queued, has delivered and not yet had returned, or
    /// keeps idle for reuse. Workers reserve each chunk's decoded size in job order
    /// before decoding; a chunk larger than the whole budget is decoded only when no
    /// other buffer is charged.
    pub fn spawn_with_budget(
        reader: GeoTiffStreamReader,
        chunk_indices: Vec<u32>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
        decode_budget_bytes: usize,
        profile: Option<Arc<crate::run_profile::RunProfile>>,
    ) -> Self {
        Self::spawn_with_budget_and_nodata(
            reader,
            chunk_indices,
            buffer_capacity,
            num_workers,
            fetch_workers,
            decode_budget_bytes,
            profile,
            None,
        )
    }

    /// [`Self::spawn_with_budget`] with optional worker-side all-NoData detection for
    /// single-band native chunks. When `nodata_filter` is `Some(nodata)`, decode workers
    /// scan each decoded buffer while it is hot in cache, immediately recycle all-NoData
    /// buffers, and queue [`PrefetchedChunk::AllNoData`] instead.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_budget_and_nodata(
        reader: GeoTiffStreamReader,
        chunk_indices: Vec<u32>,
        buffer_capacity: usize,
        num_workers: usize,
        fetch_workers: usize,
        decode_budget_bytes: usize,
        profile: Option<Arc<crate::run_profile::RunProfile>>,
        nodata_filter: Option<Option<f64>>,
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
        let budget = Arc::new(DecodeBudget::new(
            decode_budget_bytes,
            buffer_capacity.max(16),
        ));
        let expected_bytes = reader.decoded_chunk_bytes();

        if total_jobs == 0 {
            return Self {
                queue,
                budget,
                nodata_filter,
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
            let worker_budget = Arc::clone(&budget);
            let worker_remote_queue = remote_queue.clone();
            let worker_profile = profile.clone();

            let handle = thread::spawn(move || {
                let q = Arc::clone(&worker_queue);
                let b = Arc::clone(&worker_budget);
                let _panic_guard = WorkerPanicGuard {
                    on_panic: Some(move || {
                        b.close();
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
                        let Some((recycled_buf, charged)) =
                            worker_budget.acquire(job_id, expected_bytes)
                        else {
                            break;
                        };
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

                        let actual_bytes = item
                            .as_ref()
                            .map_or(0, |(_, _, data)| decoded_buffer_bytes(data));

                        let (classified, recycled_nodata) = match (item, nodata_filter) {
                            (Ok((idx, bounds, data)), Some(nodata))
                                if has_valid_single_band_stride(&bounds, &data)
                                    && crate::aggregator::nodata::is_decoding_result_all_nodata(
                                        &data, nodata,
                                    ) =>
                            {
                                (Ok((idx, bounds, PrefetchedChunk::AllNoData)), Some(data))
                            }
                            (Ok((idx, bounds, data)), _) => {
                                (Ok((idx, bounds, PrefetchedChunk::Data(data))), None)
                            }
                            (Err(err), _) => (Err(err), None),
                        };

                        if let (Some(profile), Some(timer)) = (worker_profile.as_deref(), timer) {
                            use crate::run_profile::{Counter, Phase};
                            timer.stop(profile, Phase::Decode);
                            profile.count(
                                Counter::Chunks,
                                worker_reader.physical_chunks_present(chunk_idx),
                            );
                            if actual_bytes > 0 {
                                profile.count(Counter::DecodedBytes, actual_bytes as u64);
                            }
                        }

                        worker_budget.settle(charged, actual_bytes);
                        if let Some(buf) = recycled_nodata {
                            worker_budget.recycle(buf);
                        }

                        if !worker_queue.push(job_id, classified) {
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
            budget,
            nodata_filter,
            _remote_queue: remote_queue,
            _worker_handles: handles,
        }
    }

    /// Return a delivered buffer for reuse (it stays charged while idle).
    pub fn recycle(&self, buf: DecodingResult) {
        self.budget.recycle(buf);
    }

    /// Return delivered buffers for reuse.
    pub fn recycle_batch(&self, buffers: impl IntoIterator<Item = DecodingResult>) {
        for buf in buffers {
            self.budget.recycle(buf);
        }
    }

    /// Uncharge a delivered buffer of `bytes` that the caller drops instead of
    /// returning it with [`Self::recycle`].
    pub fn release(&self, bytes: usize) {
        self.budget.release(bytes);
    }

    /// Charge `bytes` held outside the queue to the decode budget; see
    /// [`DecodeBudget::charge`]. Return them with [`Self::release`].
    pub fn charge(&self, bytes: usize) {
        self.budget.charge(bytes);
    }

    /// Bytes the decode budget allows.
    pub fn decode_budget_limit(&self) -> usize {
        self.budget.limit()
    }

    /// Decoded-buffer bytes charged now.
    pub fn charged_decoded_bytes(&self) -> usize {
        self.budget.used_bytes()
    }

    /// Highest decoded-buffer bytes charged at once.
    pub fn peak_decoded_bytes(&self) -> usize {
        self.budget.peak_bytes()
    }

    /// Configured worker-side all-NoData filter, if enabled.
    pub(crate) fn nodata_filter(&self) -> Option<Option<f64>> {
        self.nodata_filter
    }

    /// Pull the next classified chunk (blocks if next chunk is still decoding).
    pub(crate) fn next_chunk_classified(&self) -> Option<ClassifiedPrefetchItem> {
        self.queue.next()
    }

    /// Pull the next prefetched chunk (blocks if next chunk is still decoding)
    pub fn next_chunk(&self) -> Option<PrefetchItem> {
        self.queue.next().map(into_prefetch_item)
    }

    /// Pull next batch of ready chunks directly into `batch`.
    pub fn drain_chunk_batch_into(
        &self,
        batch: &mut Vec<PrefetchItem>,
        min_batch: usize,
        max_batch: usize,
    ) -> usize {
        let mut classified = Vec::with_capacity(max_batch);
        let pulled = self.queue.drain_into(&mut classified, min_batch, max_batch);
        batch.extend(classified.into_iter().map(into_prefetch_item));
        pulled
    }

    /// Pull next batch of ready chunks (pulls up to `max_batch` chunks or until EOF)
    pub fn next_chunk_batch(&self, max_batch: usize) -> Vec<PrefetchItem> {
        let mut batch = Vec::with_capacity(max_batch);
        self.drain_chunk_batch_into(&mut batch, 1, max_batch);
        batch
    }
}
