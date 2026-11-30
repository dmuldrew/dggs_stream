//! Shared byte budget, response ownership, and terminal-state primitives.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Deref;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};

use rustc_hash::{FxHashMap, FxHashSet};

use super::types::CoalescedRange;

/// Queue state shared by workers, consumers and live response buffers.
#[derive(Default)]
pub(super) struct Budget {
    pub(super) state: Mutex<BudgetState>,
    /// Signalled when bytes or chunk slots are released, or on cancellation.
    pub(super) condvar: Condvar,
}

#[derive(Default)]
pub(super) struct BudgetState {
    /// Bytes reserved by requests in flight plus fetched responses still alive.
    pub(super) held_bytes: u64,
    pub(super) peak_held_bytes: u64,
    pub(super) ready: FxHashMap<(usize, u32), PrefetchedChunk>,
    pub(super) remaining: FxHashSet<(usize, u32)>,
    pub(super) jobs: Vec<JobState>,
    pub(super) requested: Vec<usize>,
    pub(super) demanded: VecDeque<usize>,
    /// Next speculative range; explicit consumer requests take priority.
    pub(super) next_job: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum JobState {
    Pending,
    InFlight,
    Finished,
    Evicted,
}

impl Budget {
    pub(super) fn lock(&self) -> MutexGuard<'_, BudgetState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn release(&self, bytes: u64) {
        let mut state = self.lock();
        state.held_bytes = state.held_bytes.saturating_sub(bytes);
        drop(state);
        self.condvar.notify_all();
    }
}

/// Bytes charged to a [`Budget`], released when dropped.
pub(super) struct BudgetCharge {
    // Ready chunks live in BudgetState, so a strong reference would cycle.
    pub(super) budget: Weak<Budget>,
    pub(super) bytes: u64,
}

impl Drop for BudgetCharge {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.upgrade() {
            budget.release(self.bytes);
        }
    }
}

/// One fetched (possibly coalesced) HTTP response, shared by every chunk
/// sliced from it; its size stays charged until the last slice is dropped.
pub(super) struct ResponseBuffer {
    pub(super) bytes: Vec<u8>,
    pub(super) _charge: BudgetCharge,
}

/// A prefetched chunk: a slice of a shared response buffer.
///
/// Dereferences to the chunk's bytes and is cheap to clone. The whole
/// response stays allocated, and counted against
/// [`RemotePrefetchConfig::max_buffered_bytes`][crate::raster::remote_prefetch::RemotePrefetchConfig::max_buffered_bytes], while any chunk sliced from
/// it is alive, so drop chunks once they are decoded.
#[derive(Clone)]
pub struct PrefetchedChunk {
    pub(super) buffer: Arc<ResponseBuffer>,
    pub(super) start: usize,
    pub(super) len: usize,
}

impl PrefetchedChunk {
    /// Length of the shared response this chunk was sliced from.
    pub fn response_len(&self) -> usize {
        self.buffer.bytes.len()
    }
}

impl Deref for PrefetchedChunk {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buffer.bytes[self.start..self.start + self.len]
    }
}

impl AsRef<[u8]> for PrefetchedChunk {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl PartialEq for PrefetchedChunk {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for PrefetchedChunk {}

impl fmt::Debug for PrefetchedChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefetchedChunk")
            .field("len", &self.len)
            .field("response_len", &self.response_len())
            .finish()
    }
}

/// Bytes requested for a range (`end_offset` is inclusive).
pub(super) fn range_bytes(range: &CoalescedRange) -> u64 {
    range.end_offset - range.start_offset + 1
}

pub(super) fn publish_error(budget: &Budget, error: &Mutex<Option<String>>, message: String) {
    // Serialize terminal predicate updates with the consumer's check and wait.
    let state = budget.lock();
    if let Ok(mut error) = error.lock() {
        if error.is_none() {
            *error = Some(message);
        }
    }
    drop(state);
    budget.condvar.notify_all();
}
