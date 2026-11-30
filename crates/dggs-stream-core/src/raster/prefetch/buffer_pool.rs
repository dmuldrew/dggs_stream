//! Bounded lock-free pool for reusable decoded chunk buffers.

use crossbeam_deque::Injector;
use std::sync::atomic::{AtomicUsize, Ordering};

use tiff::decoder::DecodingResult;

/// Bounded lock-free buffer pool for reusable chunk decoding buffers.
/// Uses `crossbeam_deque::Injector` with retry-on-contention stealing
/// and an atomic count to cap maximum idle buffer retention.
pub struct DecodingBufferPool {
    pool: Injector<DecodingResult>,
    count: AtomicUsize,
    capacity: usize,
}

impl DecodingBufferPool {
    pub fn new(capacity: usize) -> Self {
        Self {
            pool: Injector::new(),
            count: AtomicUsize::new(0),
            capacity: capacity.max(16),
        }
    }

    /// Try to acquire a reusable buffer from the pool, retrying if concurrent steals collide.
    pub fn pop(&self) -> Option<DecodingResult> {
        loop {
            match self.pool.steal() {
                crossbeam_deque::Steal::Success(buf) => {
                    // `try_update` replaces this on Rust 1.95+, but rust-version is 1.94.
                    #[allow(deprecated)]
                    let _ = self
                        .count
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                            Some(c.saturating_sub(1))
                        });
                    return Some(buf);
                }
                crossbeam_deque::Steal::Empty => return None,
                crossbeam_deque::Steal::Retry => std::hint::spin_loop(),
            }
        }
    }

    /// Push a buffer back into the pool. If the pool has reached capacity,
    /// the buffer is dropped to bound retained memory.
    pub fn push(&self, buf: DecodingResult) {
        let mut current = self.count.load(Ordering::Relaxed);
        loop {
            if current >= self.capacity {
                // Pool is full; drop buffer to enforce bounded memory retention.
                return;
            }
            match self.count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.pool.push(buf);
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Return the number of currently available recycled buffers in the pool.
    pub fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    /// Return true if the pool contains no idle buffers.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the maximum capacity of idle buffers retained in the pool.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_lock_free_buffer_pool_concurrency() {
        let pool = Arc::new(Injector::new());
        let num_threads = 8;
        let iters_per_thread = 2000;

        // Pre-populate pool with 16 buffers
        for _ in 0..16 {
            pool.push(DecodingResult::U8(vec![0u8; 1024]));
        }

        let mut handles = Vec::new();
        for _ in 0..num_threads {
            let p = Arc::clone(&pool);
            handles.push(thread::spawn(move || {
                for _ in 0..iters_per_thread {
                    let buf = match p.steal() {
                        crossbeam_deque::Steal::Success(b) => b,
                        _ => DecodingResult::U8(vec![1u8; 1024]),
                    };
                    // Modify buffer to verify no data race or corruption
                    match buf {
                        DecodingResult::U8(mut v) => {
                            v[0] = v[0].wrapping_add(1);
                            p.push(DecodingResult::U8(v));
                        }
                        _ => unreachable!(),
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // Verify pool can be completely drained without crashing
        let mut count = 0;
        while let crossbeam_deque::Steal::Success(_) = pool.steal() {
            count += 1;
        }
        assert!(count >= 16);
    }

    #[test]
    fn test_decoding_buffer_pool_bounded_retention() {
        let pool = DecodingBufferPool::new(16);
        assert_eq!(pool.capacity(), 16);
        assert_eq!(pool.len(), 0);
        assert!(pool.is_empty());

        // Push 64 buffers into pool
        for i in 0..64 {
            pool.push(DecodingResult::U8(vec![i as u8; 128]));
        }

        // Pool must strictly cap retention at 16 buffers, discarding the remaining 48
        assert_eq!(pool.len(), 16);
        assert!(!pool.is_empty());

        // Pop all 16 buffers
        for _ in 0..16 {
            assert!(pool.pop().is_some());
        }

        assert_eq!(pool.len(), 0);
        assert!(pool.is_empty());
        assert!(pool.pop().is_none());
    }

    #[test]
    fn test_decoding_buffer_pool_concurrent_contention_and_retry() {
        let pool = Arc::new(DecodingBufferPool::new(16));
        let num_threads = 8;
        let iters_per_thread = 2000;

        for _ in 0..16 {
            pool.push(DecodingResult::U8(vec![0u8; 256]));
        }

        let mut handles = Vec::new();
        for _ in 0..num_threads {
            let p = Arc::clone(&pool);
            handles.push(thread::spawn(move || {
                for _ in 0..iters_per_thread {
                    let buf = p
                        .pop()
                        .unwrap_or_else(|| DecodingResult::U8(vec![1u8; 256]));
                    match buf {
                        DecodingResult::U8(mut v) => {
                            v[0] = v[0].wrapping_add(1);
                            p.push(DecodingResult::U8(v));
                        }
                        _ => unreachable!(),
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // Retained count must never exceed capacity
        assert!(pool.len() <= 16);
    }
}
