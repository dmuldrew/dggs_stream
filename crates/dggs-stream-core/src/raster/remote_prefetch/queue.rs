//! Remote prefetch queue planning, workers, cancellation, and consumer retrieval.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use rustc_hash::FxHashMap;

use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::http_range::RemoteHttpSource;
use crate::raster::mosaic::MosaicReader;

use super::state::{
    publish_error, range_bytes, Budget, BudgetCharge, JobState, PrefetchedChunk, ResponseBuffer,
};
use super::types::{coalesce_chunk_ranges, ChunkLocation, CoalescedRange, RemotePrefetchConfig};

/// Parallel asynchronous prefetch queue managing concurrent HTTP Range requests
pub struct RemoteChunkPrefetchQueue {
    total_jobs: usize,
    scheduled_chunks: Arc<FxHashMap<(usize, u32), usize>>,
    error: Arc<Mutex<Option<String>>>,
    shutdown: Arc<AtomicBool>,
    budget: Arc<Budget>,
    _worker_handles: Vec<JoinHandle<()>>,
}

// Planar chunks use physical TIFF indices as queue keys. Group only adjacent
// selected payloads, so coalescing cannot bridge an unselected data plane.
fn planar_ranges(
    reader: &GeoTiffStreamReader,
    tile: usize,
    indices: impl Iterator<Item = u32>,
    max_bytes: u64,
) -> Vec<CoalescedRange> {
    let (Some(source), Some(info)) = (reader.remote_source(), reader.chunk_info.as_ref()) else {
        return Vec::new();
    };
    let mut locations = Vec::new();
    for index in indices.filter(|&index| index < reader.chunk_layout.total_chunks) {
        for physical in reader.physical_chunks(index) {
            let offset = info.chunk_offsets[physical as usize];
            let length = info.chunk_bytes[physical as usize];
            if offset != 0
                && length != 0
                && offset
                    .checked_add(length)
                    .is_some_and(|end| end <= source.total_size)
                && !source.has_cached_chunk(offset, length)
            {
                locations.push(ChunkLocation {
                    tile_idx: tile,
                    chunk_idx: physical,
                    offset,
                    length,
                });
            }
        }
    }
    locations.sort_unstable_by_key(|chunk| chunk.offset);
    coalesce_chunk_ranges(&locations, 0, max_bytes)
}

impl RemoteChunkPrefetchQueue {
    /// Spawn background prefetch queue for a single remote GeoTIFF reader.
    ///
    /// Returns `None` when there is nothing to prefetch: a local reader, one without
    /// chunk offsets, or a remote file whose server ignored `Range` and sent the whole
    /// body at open time (its reads are already served from memory). Read chunks from
    /// `reader` directly in that case.
    pub fn spawn_single(
        reader: &GeoTiffStreamReader,
        chunk_indices: &[u32],
        config: Option<RemotePrefetchConfig>,
    ) -> Option<Self> {
        let remote_source = reader.remote_source()?;
        // Servers that ignore Range headers hand us the whole file at probe
        // time; reads are served from memory, so prefetch buys nothing and
        // its range requests would fail.
        if remote_source.is_complete_file() {
            return None;
        }
        let info = reader.chunk_info.as_ref()?;
        let cfg = config.unwrap_or_default();

        if reader.is_planar() {
            let ranges = planar_ranges(
                reader,
                0,
                chunk_indices.iter().copied(),
                cfg.max_range_bytes,
            );
            return (!ranges.is_empty())
                .then(|| Self::spawn_internal(vec![Some(remote_source.clone())], ranges, cfg));
        }
        let mut locations = Vec::with_capacity(chunk_indices.len());
        for &chunk_idx in chunk_indices {
            let idx = chunk_idx as usize;
            if let (Some(&offset), Some(&length)) =
                (info.chunk_offsets.get(idx), info.chunk_bytes.get(idx))
            {
                locations.push(ChunkLocation {
                    tile_idx: 0,
                    chunk_idx,
                    offset,
                    length,
                });
            }
        }

        if locations.is_empty() {
            return None;
        }

        let coalesced = coalesce_chunk_ranges(&locations, cfg.max_gap_bytes, cfg.max_range_bytes);
        if coalesced.is_empty() {
            return None;
        }
        let sources = vec![Some(Arc::clone(remote_source))];
        Some(Self::spawn_internal(sources, coalesced, cfg))
    }

    /// Spawn background prefetch queue for a mosaic containing remote tiles.
    ///
    /// Returns `None` when no tile needs prefetching: every tile is local or a remote
    /// file already held in memory (see [`Self::spawn_single`]).
    pub fn spawn_mosaic(
        mosaic: &MosaicReader,
        config: Option<RemotePrefetchConfig>,
    ) -> Option<Self> {
        let mut has_remote = false;
        let mut sources = Vec::with_capacity(mosaic.tiles.len());

        for tile in &mosaic.tiles {
            match tile.reader.remote_source() {
                // Whole file is already in memory; reads serve from the cache,
                // so skip it like a local tile.
                Some(src) if src.is_complete_file() => sources.push(None),
                Some(src) => {
                    has_remote = true;
                    sources.push(Some(Arc::clone(src)));
                }
                None => sources.push(None),
            }
        }

        if !has_remote {
            return None;
        }

        let cfg = config.unwrap_or_default();
        let mut locations = Vec::with_capacity(mosaic.chunk_refs.len());

        let mut planar_indices = vec![Vec::new(); mosaic.tiles.len()];
        for chunk_ref in &mosaic.chunk_refs {
            let tile_idx = chunk_ref.tile_idx;
            if sources[tile_idx].is_none() {
                continue; // Skip local tiles, they stream zero-copy from mmap
            }

            let reader = &mosaic.tiles[tile_idx].reader;
            if reader.is_planar() {
                planar_indices[tile_idx].push(chunk_ref.chunk_idx);
                continue;
            }
            if let Some(ref info) = reader.chunk_info {
                let idx = chunk_ref.chunk_idx as usize;
                if let (Some(&offset), Some(&length)) =
                    (info.chunk_offsets.get(idx), info.chunk_bytes.get(idx))
                {
                    locations.push(ChunkLocation {
                        tile_idx,
                        chunk_idx: chunk_ref.chunk_idx,
                        offset,
                        length,
                    });
                }
            }
        }

        let mut coalesced =
            coalesce_chunk_ranges(&locations, cfg.max_gap_bytes, cfg.max_range_bytes);
        for (tile, indices) in planar_indices.into_iter().enumerate() {
            if !indices.is_empty() {
                coalesced.extend(planar_ranges(
                    &mosaic.tiles[tile].reader,
                    tile,
                    indices.into_iter(),
                    cfg.max_range_bytes,
                ));
            }
        }
        if coalesced.is_empty() {
            return None;
        }
        Some(Self::spawn_internal(sources, coalesced, cfg))
    }

    fn spawn_internal(
        sources: Vec<Option<Arc<RemoteHttpSource>>>,
        ranges: Vec<CoalescedRange>,
        config: RemotePrefetchConfig,
    ) -> Self {
        let total_jobs = ranges.len();
        let mut scheduled_chunks = FxHashMap::default();
        for (job, range) in ranges.iter().enumerate() {
            for &(chunk_idx, _, _) in &range.chunk_slices {
                scheduled_chunks.insert((range.tile_idx, chunk_idx), job);
            }
        }

        let budget = Arc::new(Budget::default());
        {
            let mut state = budget.lock();
            state.remaining = scheduled_chunks.keys().copied().collect();
            state.jobs = vec![JobState::Pending; total_jobs];
            state.requested = vec![0; total_jobs];
        }
        let scheduled_chunks = Arc::new(scheduled_chunks);
        let error = Arc::new(Mutex::new(None));
        let shutdown = Arc::new(AtomicBool::new(false));

        let sources_arc = Arc::new(sources);
        let ranges_arc = Arc::new(ranges);

        let num_workers = config.num_workers.clamp(1, 32).min(total_jobs);
        let queue_capacity = config.queue_capacity.max(16);
        let max_bytes = config.max_buffered_bytes;

        let mut handles = Vec::with_capacity(num_workers);

        for _ in 0..num_workers {
            let sources = Arc::clone(&sources_arc);
            let ranges = Arc::clone(&ranges_arc);
            let budget = Arc::clone(&budget);
            let scheduled = Arc::clone(&scheduled_chunks);
            let err_holder = Arc::clone(&error);
            let term = Arc::clone(&shutdown);

            let handle = thread::spawn(move || {
                struct HttpWorkerPanicGuard {
                    budget: Arc<Budget>,
                    err_holder: Arc<Mutex<Option<String>>>,
                }
                impl Drop for HttpWorkerPanicGuard {
                    fn drop(&mut self) {
                        if thread::panicking() {
                            publish_error(
                                &self.budget,
                                &self.err_holder,
                                "HTTP prefetch worker panicked".to_string(),
                            );
                        }
                    }
                }

                let _panic_guard = HttpWorkerPanicGuard {
                    budget: Arc::clone(&budget),
                    err_holder: Arc::clone(&err_holder),
                };

                let claim = || -> Option<(usize, BudgetCharge)> {
                    let mut state = budget.lock();
                    loop {
                        if term.load(Ordering::SeqCst) || state.remaining.is_empty() {
                            return None;
                        }
                        while state.next_job < ranges.len()
                            && state.jobs[state.next_job] != JobState::Pending
                        {
                            state.next_job += 1;
                        }
                        let demand = state.demanded.front().copied();
                        let job = demand
                            .or_else(|| (state.next_job < ranges.len()).then_some(state.next_job));
                        let Some(job) = job else {
                            // Stay alive to service later requests for evicted ranges.
                            state = budget
                                .condvar
                                .wait(state)
                                .unwrap_or_else(PoisonError::into_inner);
                            continue;
                        };
                        let need = range_bytes(&ranges[job]);
                        // With nothing held, take the range even if it alone
                        // exceeds the budget; otherwise it could never run.
                        let fits = state.held_bytes == 0
                            || (need <= max_bytes.saturating_sub(state.held_bytes)
                                && state.ready.len() < queue_capacity);
                        if fits {
                            if demand.is_some() {
                                state.demanded.pop_front();
                            }
                            state.jobs[job] = JobState::InFlight;
                            state.held_bytes += need;
                            state.peak_held_bytes = state.peak_held_bytes.max(state.held_bytes);
                            let charge = BudgetCharge {
                                budget: Arc::downgrade(&budget),
                                bytes: need,
                            };
                            return Some((job, charge));
                        }
                        if demand.is_some() {
                            let mut evicted = Vec::new();
                            for (key, chunk) in std::mem::take(&mut state.ready) {
                                let buffered_job = scheduled[&key];
                                if state.requested[buffered_job] == 0 {
                                    state.jobs[buffered_job] = JobState::Evicted;
                                    evicted.push(chunk);
                                } else {
                                    state.ready.insert(key, chunk);
                                }
                            }
                            if !evicted.is_empty() {
                                // Releasing a response takes the budget lock.
                                drop(state);
                                drop(evicted);
                                state = budget.lock();
                                continue;
                            }
                        }
                        state = budget
                            .condvar
                            .wait(state)
                            .unwrap_or_else(PoisonError::into_inner);
                    }
                };

                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    while let Some((job, charge)) = claim() {
                        let range = &ranges[job];
                        let source = match sources.get(range.tile_idx).and_then(|s| s.as_ref()) {
                            Some(s) => s,
                            None => {
                                // Nothing to fetch; still count the range as finished.
                                drop(charge);
                                budget.lock().jobs[job] = JobState::Finished;
                                budget.condvar.notify_all();
                                continue;
                            }
                        };

                        match source.fetch_range(range.start_offset, range.end_offset) {
                            Ok(bytes) => {
                                let data_len = bytes.len();
                                let buffer = Arc::new(ResponseBuffer {
                                    bytes,
                                    _charge: charge,
                                });
                                let chunks: Vec<((usize, u32), PrefetchedChunk)> = range
                                    .chunk_slices
                                    .iter()
                                    .filter(|&&(_, start, len)| start + len <= data_len)
                                    .map(|&(chunk_idx, start, len)| {
                                        let chunk = PrefetchedChunk {
                                            buffer: Arc::clone(&buffer),
                                            start,
                                            len,
                                        };
                                        ((range.tile_idx, chunk_idx), chunk)
                                    })
                                    .collect();
                                // From here only the chunks own the response, so
                                // its bytes are released as soon as the last one
                                // is dropped (or now, outside any lock, if none).
                                drop(buffer);
                                let mut unused = Vec::new();
                                let mut state = budget.lock();
                                for (key, chunk) in chunks {
                                    if scheduled[&key] == job
                                        && state.remaining.contains(&key)
                                        && !state.ready.contains_key(&key)
                                    {
                                        state.ready.insert(key, chunk);
                                    } else {
                                        unused.push(chunk);
                                    }
                                }
                                state.jobs[job] = JobState::Finished;
                                drop(state);
                                drop(unused);
                                budget.condvar.notify_all();
                            }
                            Err(e) => {
                                drop(charge);
                                publish_error(&budget, &err_holder, e.to_string());
                                break;
                            }
                        }
                    }
                }));

                if let Err(payload) = res {
                    let msg = crate::error::panic_payload_to_string(payload);
                    publish_error(
                        &budget,
                        &err_holder,
                        format!("HTTP prefetch worker panicked: {msg}"),
                    );
                }
            });

            handles.push(handle);
        }

        Self {
            total_jobs,
            scheduled_chunks,
            error,
            shutdown,
            budget,
            _worker_handles: handles,
        }
    }

    /// Retrieve a downloaded chunk payload, blocking until available or error occurs.
    /// Removes the chunk from the ready map to maintain bounded memory footprint.
    /// Requests may arrive in any order. Unrequested responses can be evicted to
    /// admit a requested range, and fetched again if subsequently requested.
    /// Drop previously returned chunks before waiting for more budget.
    pub fn get_chunk_payload(
        &self,
        tile_idx: usize,
        chunk_idx: u32,
    ) -> Result<Option<PrefetchedChunk>> {
        let key = (tile_idx, chunk_idx);
        let Some(&job) = self.scheduled_chunks.get(&key) else {
            return Ok(None);
        };

        let mut state = self.budget.lock();
        state.requested[job] += 1;
        if state.remaining.contains(&key)
            && matches!(state.jobs[job], JobState::Pending | JobState::Evicted)
            && !state.demanded.contains(&job)
        {
            state.demanded.push_back(job);
            self.budget.condvar.notify_all();
        }
        let result = loop {
            if let Some(payload) = state.ready.remove(&key) {
                state.remaining.remove(&key);
                break Ok(Some(payload));
            }
            if !state.remaining.contains(&key) {
                break Ok(None);
            }

            if let Ok(err_guard) = self.error.lock() {
                if let Some(ref e) = *err_guard {
                    break Err(DggsStreamError::InvalidParameter(e.clone()));
                }
            }

            if self.shutdown.load(Ordering::Relaxed) {
                break Ok(None);
            }

            if state.jobs[job] == JobState::Finished {
                break Ok(None);
            }

            state = self
                .budget
                .condvar
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        };
        state.requested[job] -= 1;
        drop(state);
        self.budget.condvar.notify_all();
        result
    }

    /// Non-blocking check for a ready chunk payload
    pub fn try_get_chunk_payload(
        &self,
        tile_idx: usize,
        chunk_idx: u32,
    ) -> Option<PrefetchedChunk> {
        let key = (tile_idx, chunk_idx);
        let mut state = self.budget.lock();
        let payload = state.ready.remove(&key);
        if payload.is_some() {
            state.remaining.remove(&key);
        }
        drop(state);
        self.budget.condvar.notify_all();
        payload
    }

    /// Returns true if the specified chunk was scheduled for remote prefetching
    pub fn is_chunk_scheduled(&self, tile_idx: usize, chunk_idx: u32) -> bool {
        self.scheduled_chunks.contains_key(&(tile_idx, chunk_idx))
    }

    /// Total jobs planned for this queue
    pub fn total_jobs(&self) -> usize {
        self.total_jobs
    }

    /// Response bytes currently held: requests in flight plus fetched
    /// responses still referenced by untaken chunks or by callers.
    pub fn held_bytes(&self) -> u64 {
        self.budget.lock().held_bytes
    }

    /// Highest [`Self::held_bytes`] observed so far.
    pub fn peak_held_bytes(&self) -> u64 {
        self.budget.lock().peak_held_bytes
    }

    /// Explicitly signal cancellation, unblocking any waiting consumers or workers.
    pub fn cancel(&self) {
        let state = self.budget.lock();
        self.shutdown.store(true, Ordering::SeqCst);
        drop(state);
        self.budget.condvar.notify_all();
    }
}

impl Drop for RemoteChunkPrefetchQueue {
    fn drop(&mut self) {
        self.cancel();
        for handle in self._worker_handles.drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_terminal_updates_hold_queue_state_lock() {
        for cancel in [false, true] {
            let queue = Arc::new(RemoteChunkPrefetchQueue::spawn_internal(
                vec![],
                vec![],
                RemotePrefetchConfig::default(),
            ));
            // The check-to-wait gap is only accessible through this private mutex.
            let state = queue.budget.lock();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let worker_queue = Arc::clone(&queue);
            let worker = thread::spawn(move || {
                started_tx.send(()).unwrap();
                if cancel {
                    worker_queue.cancel();
                } else {
                    publish_error(
                        &worker_queue.budget,
                        &worker_queue.error,
                        "fetch failed".to_string(),
                    );
                }
                done_tx.send(()).unwrap();
            });
            started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let early = done_rx.recv_timeout(Duration::from_millis(200));
            let error_before_unlock = queue.error.lock().unwrap().clone();
            let shutdown_before_unlock = queue.shutdown.load(Ordering::SeqCst);
            drop(state);
            if early.is_err() {
                done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            worker.join().unwrap();
            assert!(matches!(
                early,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ));
            assert_eq!(error_before_unlock, None);
            assert!(!shutdown_before_unlock);
            if cancel {
                assert!(queue.shutdown.load(Ordering::SeqCst));
            } else {
                assert_eq!(queue.error.lock().unwrap().as_deref(), Some("fetch failed"));
            }
        }
    }

    #[test]
    fn test_unscheduled_chunk_fast_path_returns_none() {
        let ranges = vec![CoalescedRange {
            tile_idx: 0,
            start_offset: 1000,
            end_offset: 4999,
            chunk_slices: vec![(1, 0, 4000)],
        }];

        let queue = RemoteChunkPrefetchQueue::spawn_internal(
            vec![None], // No network source needed for unscheduled query
            ranges,
            RemotePrefetchConfig::default(),
        );

        // Chunk 1 is scheduled
        assert!(queue.is_chunk_scheduled(0, 1));
        // Chunk 0 (e.g. zero-length sparse chunk) was not scheduled
        assert!(!queue.is_chunk_scheduled(0, 0));
        // Local tile chunk on tile 1 was not scheduled
        assert!(!queue.is_chunk_scheduled(1, 0));

        // get_chunk_payload must return Ok(None) immediately without blocking
        assert_eq!(queue.get_chunk_payload(0, 0).unwrap(), None);
        assert_eq!(queue.get_chunk_payload(1, 0).unwrap(), None);
        assert_eq!(queue.try_get_chunk_payload(0, 0), None);
        assert_eq!(queue.try_get_chunk_payload(1, 0), None);
    }
}
