use std::sync::atomic::{AtomicU64, Ordering};

/// All workers may send any of the first [`Self::WIDTH`] unsent requests.
/// The high bits hold the oldest unsent request number. The low
/// [`Self::WIDTH`] bits record which of those requests have already been
/// sent. Both change together in one atomic update.
///
/// A completed read waits in the fetcher of the worker that asked for it,
/// and that worker sends it on only between its other jobs. While the
/// workers holding all of the first requests are busy, every other worker
/// has nothing to send, so the width has to cover more requests than a few
/// busy workers hold.
#[derive(Default)]
pub(crate) struct ReleaseOrder(AtomicU64);

impl ReleaseOrder {
    const WIDTH: u32 = 32;

    pub(super) fn release_limit(&self) -> usize {
        let first = self.0.load(Ordering::Acquire) >> Self::WIDTH;
        first as usize + Self::WIDTH as usize
    }

    /// If B and C pass A, sending A opens the next three positions at once.
    /// Mark the request only after the downstream queue has accepted it.
    pub(super) fn sent(&self, request_number: usize) {
        let mut state = self.0.load(Ordering::Acquire);
        loop {
            let first = state >> Self::WIDTH;
            let offset = request_number as u64 - first;
            let mask = (1 << Self::WIDTH) - 1;
            let sent = (state & mask) | (1 << offset);
            let advance = sent.trailing_ones();
            let next = ((first + u64::from(advance)) << Self::WIDTH) | (sent >> advance);
            match self
                .0
                .compare_exchange_weak(state, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    if advance > 0 {
                        dispatch::waker::waker_set().notify_all();
                    }
                    return;
                }
                Err(current) => state = current,
            }
        }
    }
}
