//! Stream lifecycle state management and output record buffering.
//!
//! Provides explicit latched state transitions:
//! - `Running`: normal operation, accepting chunks and yielding records.
//! - `Finished`: stream successfully reached EOF, all chunks processed and all horizons drained.
//! - `Failed(String)`: stream encountered an unrecoverable failure (e.g. corrupt TIFF chunk,
//!   prefetch truncation). The failure reason is latched, and subsequent read attempts return
//!   the exact latched error rather than mistaking failure for normal EOF.

use std::collections::VecDeque;

use crate::error::{DggsStreamError, Result};

/// Latched lifecycle state of a streaming pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamState {
    Running,
    Finished,
    Failed(String),
}

/// Thread-safe / controller-managed lifecycle state machine with latched failure semantics.
#[derive(Debug, Clone)]
pub struct StreamLifecycle {
    state: StreamState,
}

impl StreamLifecycle {
    /// Create a new lifecycle tracker in the `Running` state.
    pub fn new() -> Self {
        Self {
            state: StreamState::Running,
        }
    }

    /// Check if the stream is currently active (neither finished nor failed).
    ///
    /// Returns:
    /// - `Ok(true)` if running
    /// - `Ok(false)` if finished
    /// - `Err(DggsStreamError::StreamFailed)` if latched in failure
    pub fn ensure_runnable(&self) -> Result<bool> {
        match &self.state {
            StreamState::Running => Ok(true),
            StreamState::Finished => Ok(false),
            StreamState::Failed(reason) => Err(DggsStreamError::StreamFailed(reason.clone())),
        }
    }

    /// Transition to `Failed` state and return the corresponding `DggsStreamError::StreamFailed`.
    ///
    /// If already failed, preserves the original failure reason.
    pub fn latch_failure(&mut self, reason: String) -> DggsStreamError {
        match &self.state {
            StreamState::Failed(existing) => DggsStreamError::StreamFailed(existing.clone()),
            _ => {
                self.state = StreamState::Failed(reason.clone());
                DggsStreamError::StreamFailed(reason)
            }
        }
    }

    /// Transition to `Finished` state if currently `Running`.
    pub fn mark_finished(&mut self) {
        if self.state == StreamState::Running {
            self.state = StreamState::Finished;
        }
    }

    /// Returns `true` if the stream completed successfully.
    pub fn is_finished(&self) -> bool {
        matches!(self.state, StreamState::Finished)
    }

    /// Returns `true` if the stream is in a failed state.
    pub fn is_failed(&self) -> bool {
        matches!(self.state, StreamState::Failed(_))
    }

    /// Returns the failure reason if the stream failed.
    pub fn failure_reason(&self) -> Option<&str> {
        match &self.state {
            StreamState::Failed(r) => Some(r.as_str()),
            _ => None,
        }
    }
}

impl Default for StreamLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

/// Buffer for holding completed output records awaiting consumer pickup.
///
/// It also keeps a latitude bound on the records it holds, by epoch: a producer that
/// knows every record it will push from now on lies south of some latitude calls
/// [`Self::start_epoch`] with it, and [`Self::south_bound`] is the largest bound of an
/// epoch with records still buffered. Records pushed before the first epoch are
/// unbounded.
#[derive(Debug)]
pub struct OutputBuffer<R> {
    records: VecDeque<(R, usize)>,
    estimated_bytes: usize,
    /// Records ever pushed and popped.
    pushed: u64,
    popped: u64,
    /// Closed epochs with records left: `(pushed count at its end, bound)`.
    epochs: VecDeque<(u64, f64)>,
    /// The bound of the records pushed since the last epoch closed.
    open_bound: f64,
}

impl<R> OutputBuffer<R> {
    /// Create a new empty output buffer with pre-allocated capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            records: VecDeque::with_capacity(capacity),
            estimated_bytes: 0,
            pushed: 0,
            popped: 0,
            epochs: VecDeque::new(),
            open_bound: f64::INFINITY,
        }
    }

    /// Close the current epoch: records pushed from now on lie south of `bound`.
    pub fn start_epoch(&mut self, bound: f64) {
        let open_start = self.epochs.back().map_or(self.popped, |&(end, _)| end);
        if self.pushed > open_start.max(self.popped) {
            self.epochs.push_back((self.pushed, self.open_bound));
        }
        self.open_bound = bound;
    }

    /// The largest bound of an epoch whose records are still buffered, `-inf` when
    /// none are.
    pub fn south_bound(&self) -> f64 {
        let open_start = self.epochs.back().map_or(self.popped, |&(end, _)| end);
        let open = if self.pushed > open_start.max(self.popped) {
            self.open_bound
        } else {
            f64::NEG_INFINITY
        };
        self.epochs.iter().map(|&(_, b)| b).fold(open, f64::max)
    }

    /// Push an output record onto the back of the buffer.
    pub fn push(&mut self, record: R) {
        self.push_sized(record, size_of::<R>());
    }

    /// Account for dynamic accumulator state as well as the record itself.
    pub fn push_sized(&mut self, record: R, bytes: usize) {
        self.estimated_bytes += bytes;
        self.records.push_back((record, bytes));
        self.pushed += 1;
    }

    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    /// Number of records currently buffered.
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Returns true if no records are buffered.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Pop the next completed record from the front of the buffer.
    pub fn pop_front(&mut self) -> Option<R> {
        self.records.pop_front().map(|(record, bytes)| {
            self.estimated_bytes -= bytes;
            self.popped += 1;
            while self
                .epochs
                .front()
                .is_some_and(|&(end, _)| end <= self.popped)
            {
                self.epochs.pop_front();
            }
            record
        })
    }

    /// Clear all records in the buffer.
    pub fn clear(&mut self) {
        self.records.clear();
        self.estimated_bytes = 0;
        self.popped = self.pushed;
        self.epochs.clear();
    }

    /// Drain up to `max_rows` records into a vector.
    pub fn take_batch(&mut self, max_rows: usize) -> Vec<R> {
        let n = max_rows.min(self.records.len());
        let mut batch = Vec::with_capacity(n);
        for _ in 0..n {
            if let Some(r) = self.pop_front() {
                batch.push(r);
            }
        }
        batch
    }

    /// Drain up to `max_rows` records directly into a closure with zero intermediate allocation.
    pub fn drain_into<F>(&mut self, max_rows: usize, mut consumer: F) -> usize
    where
        F: FnMut(usize, R),
    {
        let n = max_rows.min(self.records.len());
        for i in 0..n {
            if let Some(r) = self.pop_front() {
                consumer(i, r);
            }
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::OutputBuffer;

    #[test]
    fn south_bound_follows_the_epochs_still_buffered() {
        let mut b = OutputBuffer::with_capacity(4);
        assert_eq!(b.south_bound(), f64::NEG_INFINITY);
        b.push(1);
        // Records from before the first epoch are unbounded.
        assert_eq!(b.south_bound(), f64::INFINITY);
        b.start_epoch(50.0);
        b.push(2);
        b.push(3);
        b.start_epoch(40.0);
        b.push(4);
        assert_eq!(b.south_bound(), f64::INFINITY);
        assert_eq!(b.pop_front(), Some(1));
        assert_eq!(b.south_bound(), 50.0);
        b.pop_front();
        b.pop_front();
        assert_eq!(b.south_bound(), 40.0);
        // An epoch without records adds nothing.
        b.start_epoch(30.0);
        assert_eq!(b.south_bound(), 40.0);
        b.pop_front();
        assert_eq!(b.south_bound(), f64::NEG_INFINITY);
        b.push(5);
        assert_eq!(b.south_bound(), 30.0);
        b.clear();
        assert_eq!(b.south_bound(), f64::NEG_INFINITY);
    }
}
