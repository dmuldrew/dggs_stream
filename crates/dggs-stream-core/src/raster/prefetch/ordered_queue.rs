//! Bounded in-order delivery queue for background decode results.

use std::sync::{Condvar, Mutex};

struct OrderedQueueState<T> {
    slots: Vec<Option<T>>,
    next_read: usize,
    closed: bool,
    terminal_item: Option<T>,
    #[cfg(any(test, feature = "test-hooks"))]
    blocked_job: Option<usize>,
}

/// High-throughput, zero-allocation bounded ring buffer that delivers parallel background chunk
/// decompression results to the aggregator in strict sequence order without an intermediate collector thread.
pub struct OrderedPrefetchQueue<T> {
    capacity: usize,
    total_jobs: usize,
    state: Mutex<OrderedQueueState<T>>,
    not_empty: Condvar,
    not_full: Condvar,
    #[cfg(any(test, feature = "test-hooks"))]
    producer_blocked: Condvar,
}

impl<T> OrderedPrefetchQueue<T> {
    pub fn new(capacity: usize, total_jobs: usize) -> Self {
        let cap = capacity.max(16);
        let mut slots = Vec::with_capacity(cap);
        for _ in 0..cap {
            slots.push(None);
        }
        Self {
            capacity: cap,
            total_jobs,
            state: Mutex::new(OrderedQueueState {
                slots,
                next_read: 0,
                closed: false,
                terminal_item: None,
                #[cfg(any(test, feature = "test-hooks"))]
                blocked_job: None,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            producer_blocked: Condvar::new(),
        }
    }

    /// Worker deposits completed decompressed chunk at `job_id`. Blocks if workers are >= `capacity`
    /// ahead of the consumer, enforcing backpressure. Returns false if closed.
    pub fn push(&self, job_id: usize, item: T) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while job_id >= guard.next_read + self.capacity && !guard.closed {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                guard.blocked_job = Some(job_id);
                self.producer_blocked.notify_all();
            }
            guard = self.not_full.wait(guard).unwrap_or_else(|e| e.into_inner());
            #[cfg(any(test, feature = "test-hooks"))]
            {
                guard.blocked_job = None;
            }
        }
        if guard.closed {
            return false;
        }
        let slot_idx = job_id % self.capacity;
        guard.slots[slot_idx] = Some(item);
        if job_id == guard.next_read {
            self.not_empty.notify_all();
        }
        true
    }

    /// Test handshake for single-producer schedules. The observer cannot acquire
    /// state until the producer atomically releases it in `not_full.wait()`.
    /// Available to other crates' tests through the `test-hooks` feature.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn wait_for_blocked_job(&self, job_id: usize) -> bool {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .producer_blocked
            .wait_timeout_while(guard, std::time::Duration::from_secs(2), |state| {
                state.blocked_job != Some(job_id)
            })
            .unwrap_or_else(|e| e.into_inner());
        guard.blocked_job == Some(job_id)
    }

    /// Signal that prefetching is closed, unblocking all waiting workers and consumers.
    pub fn close(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.closed = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    /// Check whether the queue has been closed (e.g. cancelled early).
    pub fn is_closed(&self) -> bool {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.closed
    }

    /// Deliver a terminal error even if earlier jobs have not filled their slots.
    /// Closing alone could otherwise hide the error behind a missing earlier job.
    pub fn fail(&self, item: T) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.closed {
            guard.terminal_item = Some(item);
            guard.closed = true;
        }
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    /// Pull next batch of ready chunks directly into `batch`. Drains contiguous sequence-ordered chunks
    /// under a single mutex lock.
    pub fn drain_into(&self, batch: &mut Vec<T>, min_batch: usize, max_batch: usize) -> usize {
        self.drain_into_mapped(batch, min_batch, max_batch, std::convert::identity)
    }

    pub(super) fn drain_into_mapped<U>(
        &self,
        batch: &mut Vec<U>,
        min_batch: usize,
        max_batch: usize,
        map: impl Fn(T) -> U,
    ) -> usize {
        let initial_len = batch.len();
        let target_min = initial_len.saturating_add(min_batch.max(1));
        let target_max = initial_len.saturating_add(max_batch.max(min_batch));

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());

        // 1. Wait until at least 1 chunk is ready, or all jobs finished, or closed with no slot
        while guard.next_read < self.total_jobs
            && guard.slots[guard.next_read % self.capacity].is_none()
            && !guard.closed
        {
            guard = self
                .not_empty
                .wait(guard)
                .unwrap_or_else(|e| e.into_inner());
        }

        if let Some(item) = guard.terminal_item.take() {
            guard.next_read = self.total_jobs;
            batch.push(map(item));
            return batch.len() - initial_len;
        }

        if guard.next_read >= self.total_jobs
            || (guard.closed && guard.slots[guard.next_read % self.capacity].is_none())
        {
            return 0;
        }

        // 2. Drain contiguous available items up to target_max
        let mut drained_any = false;
        while batch.len() < target_max && guard.next_read < self.total_jobs {
            let slot_idx = guard.next_read % self.capacity;
            if let Some(item) = guard.slots[slot_idx].take() {
                batch.push(map(item));
                guard.next_read += 1;
                drained_any = true;
            } else {
                break;
            }
        }

        // 3. If below target_min and more jobs remain, wait for additional chunks
        while batch.len() < target_min && guard.next_read < self.total_jobs && !guard.closed {
            while guard.next_read < self.total_jobs
                && guard.slots[guard.next_read % self.capacity].is_none()
                && !guard.closed
            {
                // Publish capacity released during this drain before sleeping.
                self.not_full.notify_all();
                guard = self
                    .not_empty
                    .wait(guard)
                    .unwrap_or_else(|e| e.into_inner());
            }
            if guard.next_read < self.total_jobs {
                let slot_idx = guard.next_read % self.capacity;
                if let Some(item) = guard.slots[slot_idx].take() {
                    batch.push(map(item));
                    guard.next_read += 1;
                    drained_any = true;
                } else {
                    break;
                }
            }
        }

        if let Some(item) = guard.terminal_item.take() {
            guard.next_read = self.total_jobs;
            batch.push(map(item));
        }

        if drained_any {
            self.not_full.notify_all();
        }

        batch.len() - initial_len
    }

    /// Pull the next single prefetched chunk (blocks if next chunk is still decoding)
    pub fn next(&self) -> Option<T> {
        let mut batch = Vec::with_capacity(1);
        if self.drain_into(&mut batch, 1, 1) > 0 {
            batch.pop()
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn terminal_error_does_not_wait_for_missing_earlier_jobs() {
        let queue = Arc::new(OrderedPrefetchQueue::new(16, 100));
        let (tx, rx) = std::sync::mpsc::channel();
        let consumer_queue = Arc::clone(&queue);
        let consumer = thread::spawn(move || {
            let mut batch = Vec::new();
            consumer_queue.drain_into(&mut batch, 16, 32);
            tx.send(batch).unwrap();
        });
        queue.push(5, Ok::<_, &str>(5));
        queue.fail(Err("decoder could not open"));
        let result = rx.recv_timeout(Duration::from_secs(2));
        // Also unblock the consumer if this regresses, so a failed test leaves no waiter.
        queue.close();
        consumer.join().unwrap();
        assert_eq!(result.unwrap(), vec![Err("decoder could not open")]);
        assert!(queue.next().is_none());
        assert!(!queue.push(0, Ok(0)));
    }

    #[test]
    fn test_ordered_prefetch_queue_sequential() {
        let queue = Arc::new(OrderedPrefetchQueue::new(16, 50));
        let q = Arc::clone(&queue);
        let producer = thread::spawn(move || {
            for i in 0..50 {
                assert!(q.push(i, format!("item_{}", i)));
            }
        });
        for i in 0..50 {
            let item = queue.next().expect("Expected item");
            assert_eq!(item, format!("item_{}", i));
        }
        assert!(queue.next().is_none());
        producer.join().unwrap();
    }

    #[test]
    fn test_ordered_prefetch_queue_batch_draining() {
        let queue = Arc::new(OrderedPrefetchQueue::new(16, 100));
        let q = Arc::clone(&queue);
        let producer = thread::spawn(move || {
            for i in 0..100 {
                assert!(q.push(i, i * 10));
            }
        });
        let mut collected = Vec::new();
        let mut batch = Vec::new();
        while queue.drain_into(&mut batch, 5, 10) > 0 {
            collected.append(&mut batch);
        }
        producer.join().unwrap();
        assert_eq!(collected.len(), 100);
        for (idx, &val) in collected.iter().enumerate() {
            assert_eq!(val, idx * 10);
        }
    }

    #[test]
    fn test_ordered_prefetch_queue_reverse_insertion() {
        let queue = Arc::new(OrderedPrefetchQueue::new(16, 16));
        let q_clone = Arc::clone(&queue);

        // Push in reverse order in a background thread
        let handle = thread::spawn(move || {
            for i in (0..16).rev() {
                assert!(q_clone.push(i, i));
            }
        });

        // Drain from main thread - must come out in strictly ascending order 0..16
        let mut collected = Vec::new();
        for _ in 0..16 {
            collected.push(queue.next().unwrap());
        }
        handle.join().unwrap();

        assert_eq!(collected, (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn test_ordered_prefetch_queue_chaotic_multithreaded() {
        // 16 producer threads pushing 10,000 items in chaotic non-sequential order
        let num_items = 10_000;
        let num_producers = 16;
        let queue = Arc::new(OrderedPrefetchQueue::new(64, num_items));
        let next_job = Arc::new(AtomicUsize::new(0));

        let mut producer_handles = Vec::new();
        for worker_id in 0..num_producers {
            let q = Arc::clone(&queue);
            let job_counter = Arc::clone(&next_job);
            producer_handles.push(thread::spawn(move || {
                loop {
                    let job_id = job_counter.fetch_add(1, Ordering::Relaxed);
                    if job_id >= num_items {
                        break;
                    }
                    // Introduce chaotic jitter / preemption
                    let jitter = (job_id * 17 + worker_id * 31) % 10;
                    if jitter == 0 {
                        thread::yield_now();
                    } else if jitter == 1 {
                        thread::sleep(Duration::from_micros(10));
                    }
                    assert!(q.push(job_id, job_id as u64));
                }
            }));
        }

        // Consumer drains using a variety of batch sizes
        let mut received = Vec::with_capacity(num_items);
        let mut batch = Vec::new();
        let mut batch_size_cycle = 1;
        while received.len() < num_items {
            let min_b = batch_size_cycle;
            let max_b = batch_size_cycle * 2;
            let drained = queue.drain_into(&mut batch, min_b, max_b);
            if drained > 0 {
                received.append(&mut batch);
            }
            batch_size_cycle = (batch_size_cycle % 15) + 1;
        }

        for h in producer_handles {
            h.join().unwrap();
        }

        assert_eq!(received.len(), num_items);
        for (expected, actual) in received.iter().enumerate() {
            assert_eq!(
                *actual, expected as u64,
                "Queue must maintain strict sequence order"
            );
        }
    }

    #[test]
    fn test_ordered_prefetch_queue_backpressure_saturation() {
        let capacity = 16;
        let total_jobs = 100;
        let queue = Arc::new(OrderedPrefetchQueue::new(capacity, total_jobs));
        let q_clone = Arc::clone(&queue);

        let pushed_count = Arc::new(AtomicUsize::new(0));
        let p_count = Arc::clone(&pushed_count);

        let producer_handle = thread::spawn(move || {
            for i in 0..total_jobs {
                assert!(q_clone.push(i, i));
                p_count.fetch_add(1, Ordering::SeqCst);
            }
        });

        // Sleep briefly to give producer time to saturate capacity
        thread::sleep(Duration::from_millis(50));

        // Capacity is 16. The producer cannot advance beyond capacity (16 items) ahead of consumer (next_read = 0).
        let count_before_drain = pushed_count.load(Ordering::SeqCst);
        assert!(
            count_before_drain <= capacity,
            "Backpressure failed: pushed {} items but capacity is {}",
            count_before_drain,
            capacity
        );

        // Consumer drains 8 items
        let mut batch = Vec::new();
        queue.drain_into(&mut batch, 8, 8);
        assert_eq!(batch.len(), 8);

        // Allow producer to unblock and push 8 more items
        thread::sleep(Duration::from_millis(50));
        let count_after_drain = pushed_count.load(Ordering::SeqCst);
        assert!(
            count_after_drain >= count_before_drain,
            "Producer should resume after draining"
        );
        assert!(
            count_after_drain <= 8 + capacity,
            "Producer cannot exceed next_read + capacity"
        );

        // Drain the rest
        while queue.drain_into(&mut batch, 1, 32) > 0 {
            batch.clear();
        }

        producer_handle.join().unwrap();
        assert_eq!(pushed_count.load(Ordering::SeqCst), total_jobs);
    }

    #[test]
    fn test_ordered_prefetch_queue_early_close() {
        let capacity = 16;
        let total_jobs = 1000;
        let queue = Arc::new(OrderedPrefetchQueue::new(capacity, total_jobs));

        let num_workers = 4;
        let mut handles = Vec::new();
        let unblocked = Arc::new(AtomicUsize::new(0));

        for w in 0..num_workers {
            let q = Arc::clone(&queue);
            let unb = Arc::clone(&unblocked);
            handles.push(thread::spawn(move || {
                for i in (w..total_jobs).step_by(num_workers) {
                    if !q.push(i, i) {
                        unb.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                }
            }));
        }

        // Read a few items
        let _ = queue.next();
        let _ = queue.next();

        // Close early
        queue.close();

        // All producer threads should terminate cleanly without deadlock
        for h in handles {
            h.join().unwrap();
        }

        // Subsequent drain returns 0 once remaining buffer slots are empty
        let mut batch = Vec::new();
        while queue.drain_into(&mut batch, 1, 10) > 0 {
            batch.clear();
        }
        assert_eq!(queue.drain_into(&mut batch, 1, 10), 0);
    }

    #[test]
    fn test_ordered_prefetch_queue_drain_exceeding_capacity_deadlock_prevention() {
        // Reproduce the missing-wakeup schedule:
        // Capacity is 16; jobs 0-15 occupy the ring.
        // Producer attempts job 16 and sleeps on not_full.
        // Consumer calls drain_into(..., 17, 17), removes 16 items, then sleeps on not_empty.
        // Producer must be notified to publish job 16 without deadlocking.
        let capacity = 16;
        let total_jobs = 20;
        let queue = Arc::new(OrderedPrefetchQueue::new(capacity, total_jobs));

        // Deterministically saturate the ring with jobs 0..15 on the current thread
        for i in 0..capacity {
            assert!(queue.push(i, i));
        }

        let p_queue = Arc::clone(&queue);
        let producer = thread::spawn(move || {
            for i in capacity..total_jobs {
                if !p_queue.push(i, i) {
                    break;
                }
            }
        });

        // Observe the actual condition-variable wait, not elapsed wall time.
        let blocked = queue.wait_for_blocked_job(capacity);
        if !blocked {
            queue.close();
            producer.join().unwrap();
            panic!("producer did not block at ring capacity");
        }

        // Consumer calls drain_into in a thread with timeout protection against regression hangs
        let (tx_drain, rx_drain) = std::sync::mpsc::channel();
        let c_queue = Arc::clone(&queue);
        let consumer = thread::spawn(move || {
            let mut batch = Vec::new();
            let count = c_queue.drain_into(&mut batch, 17, 17);
            tx_drain.send((count, batch)).unwrap();
        });

        let drain_res = rx_drain.recv_timeout(Duration::from_secs(2));

        // Cleanup: unblock any waiters in case of regression so test suite never hangs
        queue.close();

        consumer.join().unwrap();
        producer.join().unwrap();
        let (drained, batch) = drain_res.expect("drain_into deadlocked while waiting for job 16");
        assert_eq!(drained, 17);
        assert_eq!(batch.len(), 17);
        for (i, &val) in batch.iter().enumerate() {
            assert_eq!(val, i);
        }
    }
}
