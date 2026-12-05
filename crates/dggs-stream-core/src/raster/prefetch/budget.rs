//! Byte accounting and ordered admission for decoded chunk buffers.

use std::sync::{Condvar, Mutex};

use tiff::decoder::DecodingResult;

/// Allocated bytes of a decoded chunk buffer.
pub fn decoded_buffer_bytes(buf: &DecodingResult) -> usize {
    fn cap<T>(v: &Vec<T>) -> usize {
        v.capacity() * size_of::<T>()
    }
    match buf {
        DecodingResult::U8(v) => cap(v),
        DecodingResult::U16(v) => cap(v),
        DecodingResult::U32(v) => cap(v),
        DecodingResult::U64(v) => cap(v),
        DecodingResult::I8(v) => cap(v),
        DecodingResult::I16(v) => cap(v),
        DecodingResult::I32(v) => cap(v),
        DecodingResult::I64(v) => cap(v),
        DecodingResult::F16(v) => cap(v),
        DecodingResult::F32(v) => cap(v),
        DecodingResult::F64(v) => cap(v),
    }
}

struct BudgetState {
    used: usize,
    peak: usize,
    /// Next job allowed to reserve. Grants follow job order, so the job the
    /// ordered queue is waiting for never waits behind later jobs.
    next_job: usize,
    closed: bool,
    idle: Vec<DecodingResult>,
}

/// Byte budget for decoded chunk buffers: those being decoded, waiting in
/// the ordered queue, held by the consumer, and idle for reuse.
///
/// A worker reserves its chunk's expected size before decoding, in job
/// order, then settles to the buffer's actual allocation. It reuses an idle
/// buffer only if that buffer holds the reservation. The consumer must
/// return every delivered buffer through [`DecodeBudget::recycle`]; idle
/// buffers stay charged until reused or evicted for a waiting reservation.
/// A chunk larger than the whole budget is admitted only when no other
/// decoded buffer is outstanding.
pub struct DecodeBudget {
    limit: usize,
    idle_capacity: usize,
    state: Mutex<BudgetState>,
    changed: Condvar,
}

impl DecodeBudget {
    pub fn new(limit: usize, idle_capacity: usize) -> Self {
        Self {
            limit,
            idle_capacity,
            state: Mutex::new(BudgetState {
                used: 0,
                peak: 0,
                next_job: 0,
                closed: false,
                idle: Vec::new(),
            }),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BudgetState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Reserve `need` bytes for `job_id`, blocking until it is that job's turn
    /// and the bytes fit. Returns an idle buffer to decode into, if any, and
    /// the bytes charged. `None` once closed.
    pub fn acquire(&self, job_id: usize, need: usize) -> Option<(Option<DecodingResult>, usize)> {
        let mut state = self.lock();
        while state.next_job != job_id && !state.closed {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        // Reuse only a buffer that holds `need` bytes: decoding into a smaller one would
        // grow it past the reservation (`Vec::resize` may double its capacity). A smaller
        // one is freed instead.
        let mut buffer = state.idle.pop();
        if let Some(small) = buffer.take_if(|b| decoded_buffer_bytes(b) < need) {
            state.used -= decoded_buffer_bytes(&small);
            drop(small);
        }
        let credit = buffer.as_ref().map_or(0, decoded_buffer_bytes);
        let extra = need.saturating_sub(credit);
        loop {
            if state.closed {
                state.used -= credit;
                return None;
            }
            let others = state.used - credit;
            if state.used.saturating_add(extra) <= self.limit || others == 0 {
                break;
            }
            match state.idle.pop() {
                Some(evicted) => state.used -= decoded_buffer_bytes(&evicted),
                None => state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner()),
            }
        }
        state.used += extra;
        state.peak = state.peak.max(state.used);
        state.next_job += 1;
        self.changed.notify_all();
        Some((buffer, credit + extra))
    }

    /// Replace a reservation of `charged` bytes with the decoded buffer's
    /// actual allocation (`0` when decoding produced no buffer).
    pub fn settle(&self, charged: usize, actual: usize) {
        let mut state = self.lock();
        state.used = state.used - charged + actual;
        state.peak = state.peak.max(state.used);
        if actual < charged {
            self.changed.notify_all();
        }
    }

    /// Return a delivered buffer: keep it idle for reuse, or free it.
    pub fn recycle(&self, buffer: DecodingResult) {
        let bytes = decoded_buffer_bytes(&buffer);
        let mut state = self.lock();
        if state.closed || state.idle.len() >= self.idle_capacity {
            state.used -= bytes;
            drop(state);
            drop(buffer);
        } else {
            state.idle.push(buffer);
        }
        // Waiters may now proceed or evict the idle buffer.
        self.changed.notify_all();
    }

    /// Uncharge a delivered buffer that the consumer drops instead of recycling
    /// (for example, one still shared when its cache entry is evicted).
    pub fn release(&self, bytes: usize) {
        let mut state = self.lock();
        state.used = state.used.saturating_sub(bytes);
        drop(state);
        self.changed.notify_all();
    }

    /// Charge `bytes` the consumer holds outside the queue (for example, a window read
    /// without the prefetcher). Reservations wait until [`Self::release`] returns them,
    /// so the consumer must release them before waiting for the next chunk.
    pub fn charge(&self, bytes: usize) {
        let mut state = self.lock();
        state.used = state.used.saturating_add(bytes);
        state.peak = state.peak.max(state.used);
    }

    /// Wake and refuse all waiting and future reservations.
    pub fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        let idle = std::mem::take(&mut state.idle);
        state.used -= idle.iter().map(decoded_buffer_bytes).sum::<usize>();
        drop(state);
        self.changed.notify_all();
    }

    /// Bytes currently charged.
    pub fn used_bytes(&self) -> usize {
        self.lock().used
    }

    /// Highest charge observed.
    pub fn peak_bytes(&self) -> usize {
        self.lock().peak
    }

    /// Configured limit in bytes.
    pub fn limit(&self) -> usize {
        self.limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    fn f32_buffer(len: usize) -> DecodingResult {
        DecodingResult::F32(vec![0.0; len])
    }

    #[test]
    fn charges_hold_back_reservations_until_released() {
        let budget = DecodeBudget::new(100, 0);
        budget.charge(80);
        assert_eq!((budget.used_bytes(), budget.peak_bytes()), (80, 80));
        // 30 more would pass the limit while the charge is held.
        thread::scope(|s| {
            let waiter = s.spawn(|| budget.acquire(0, 30).map(|(_, charged)| charged));
            thread::sleep(Duration::from_millis(20));
            assert!(!waiter.is_finished());
            budget.release(80);
            assert_eq!(waiter.join().unwrap(), Some(30));
        });
        assert_eq!(budget.used_bytes(), 30);
    }

    #[test]
    fn decode_budget_blocks_until_recycle_and_grants_in_job_order() {
        let budget = Arc::new(DecodeBudget::new(100, 16));
        let (_, charged0) = budget.acquire(0, 60).unwrap();
        budget.settle(charged0, 60);

        // Job 2 cannot overtake job 1, and job 1 does not fit yet.
        let order = Arc::new(Mutex::new(Vec::new()));
        let spawn = |job: usize| {
            let (budget, order) = (Arc::clone(&budget), Arc::clone(&order));
            thread::spawn(move || {
                let (_, charged) = budget.acquire(job, 60).unwrap();
                order.lock().unwrap().push(job);
                charged
            })
        };
        let second = spawn(2);
        let first = spawn(1);
        thread::sleep(Duration::from_millis(50));
        assert!(order.lock().unwrap().is_empty());
        assert_eq!(budget.used_bytes(), 60);

        // Returning job 0's buffer frees room for job 1 only.
        budget.settle(60, 0);
        let charged1 = first.join().unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(*order.lock().unwrap(), vec![1]);
        budget.settle(charged1, 0);
        second.join().unwrap();
        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        assert!(budget.peak_bytes() <= 100);
    }

    #[test]
    fn decode_budget_admits_oversized_chunk_alone() {
        let budget = DecodeBudget::new(10, 16);
        let (_, charged) = budget.acquire(0, 1000).unwrap();
        assert_eq!(charged, 1000);
        budget.settle(charged, 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn decode_budget_reuses_and_evicts_idle_buffers() {
        let budget = DecodeBudget::new(1000, 16);
        let decode = |job: usize| {
            let (reused, charged) = budget.acquire(job, 400).unwrap();
            let buf = reused.unwrap_or_else(|| f32_buffer(100));
            budget.settle(charged, decoded_buffer_bytes(&buf));
            buf
        };
        let first = decode(0);
        budget.recycle(first);
        // Idle buffers stay charged until reused or evicted.
        assert_eq!(budget.used_bytes(), 400);

        // Reuse credits the idle buffer against the reservation.
        let first = decode(1);
        assert_eq!(budget.used_bytes(), 400);
        let second = decode(2);
        assert_eq!(budget.used_bytes(), 800);
        budget.recycle(first);
        budget.recycle(second);
        assert_eq!(budget.used_bytes(), 800);

        // An idle buffer smaller than the reservation is freed, not reused (decoding
        // would grow it past the reservation); the other is evicted rather than blocking.
        let (reused, charged) = budget.acquire(3, 700).unwrap();
        assert!(reused.is_none());
        assert_eq!((charged, budget.used_bytes()), (700, 700));
        budget.settle(charged, 0);
        assert!(budget.peak_bytes() <= 1000);

        // One that holds the reservation is reused, credited at its full size.
        let buf = decode(4);
        budget.recycle(buf);
        let (reused, charged) = budget.acquire(5, 300).unwrap();
        assert!(reused.is_some());
        assert_eq!((charged, budget.used_bytes()), (400, 400));
    }

    #[test]
    fn decode_budget_close_unblocks_waiters() {
        let budget = Arc::new(DecodeBudget::new(10, 16));
        let (_, charged) = budget.acquire(0, 10).unwrap();
        budget.settle(charged, 10);
        let waiter = {
            let budget = Arc::clone(&budget);
            thread::spawn(move || budget.acquire(1, 10).is_none())
        };
        let later = {
            let budget = Arc::clone(&budget);
            thread::spawn(move || budget.acquire(2, 1).is_none())
        };
        thread::sleep(Duration::from_millis(20));
        budget.close();
        assert!(waiter.join().unwrap());
        assert!(later.join().unwrap());
    }
}
