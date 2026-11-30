//! Panic containment shared by background decode workers.

use std::thread;

/// Guard that invokes a callback if dropped while thread is panicking
pub(super) struct WorkerPanicGuard<F: FnOnce()> {
    pub(super) on_panic: Option<F>,
}

impl<F: FnOnce()> Drop for WorkerPanicGuard<F> {
    fn drop(&mut self) {
        if thread::panicking() {
            if let Some(f) = self.on_panic.take() {
                f();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raster::prefetch::OrderedPrefetchQueue;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_worker_panic_guard_alone_fails_queue() {
        let capacity = 16;
        let total_jobs = 50;
        let queue: Arc<OrderedPrefetchQueue<Result<usize, String>>> =
            Arc::new(OrderedPrefetchQueue::new(capacity, total_jobs));

        let q = Arc::clone(&queue);
        let handle = thread::spawn(move || {
            let guard_q = Arc::clone(&q);
            let _panic_guard = WorkerPanicGuard {
                on_panic: Some(move || {
                    guard_q.fail(Err("panic guard triggered".to_string()));
                }),
            };
            panic!("unhandled panic");
        });

        // The thread panicked, so join() is Err
        assert!(handle.join().is_err());

        // Consumer must NOT hang in drain_into; it should immediately get the terminal error!
        let mut batch = Vec::new();
        let count = queue.drain_into(&mut batch, 1, 10);
        assert_eq!(count, 1);
        assert_eq!(batch[0], Err("panic guard triggered".to_string()));
    }

    #[test]
    fn test_worker_panic_with_catch_unwind_unblocks_drain_into() {
        let capacity = 16;
        let total_jobs = 100;
        let queue: Arc<OrderedPrefetchQueue<Result<usize, String>>> =
            Arc::new(OrderedPrefetchQueue::new(capacity, total_jobs));

        let q = Arc::clone(&queue);
        let handle = thread::spawn(move || {
            let guard_q = Arc::clone(&q);
            let _panic_guard = WorkerPanicGuard {
                on_panic: Some(move || {
                    guard_q.fail(Err("panic guard triggered".to_string()));
                }),
            };

            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                assert!(q.push(0, Ok(0)));
                assert!(q.push(1, Ok(1)));
                panic!("intentional test panic in decode worker");
            }));

            // `.err()` rather than `if let Err(..)`: the closure always panics, and newer
            // compilers infer its return type as `!`, which makes `Err(..)` irrefutable.
            if let Some(payload) = res.err() {
                let msg = crate::error::panic_payload_to_string(payload);
                q.fail(Err(format!("Decode worker panicked: {msg}")));
            }
        });

        let _ = handle.join();

        let mut batch = Vec::new();
        let drained = queue.drain_into(&mut batch, 1, 10);
        assert_eq!(drained, 1);
        assert_eq!(
            batch[0],
            Err("Decode worker panicked: intentional test panic in decode worker".to_string())
        );
    }
}
