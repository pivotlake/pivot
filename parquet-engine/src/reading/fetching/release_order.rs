use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::types::requests::RowGroupBuffer;

/// All workers may send any of the first [`Self::WIDTH`] unsent requests.
/// The high bits of `window` hold the oldest unsent request number. The low
/// [`Self::WIDTH`] bits record which of those requests have already been
/// sent. Both change together in one atomic update.
///
/// A completed read waits here, and whichever worker runs out of other jobs
/// sends it on. One worker asks for many requests in a row and gets to send
/// only between its other jobs. If a read waited with the worker that asked
/// for it, every other worker would have nothing to send while the worker
/// holding the first requests is busy.
///
/// A worker is out of jobs for a moment far more often than the workers
/// together run out of rows to work on, and decoding a read takes much less
/// than encoding its rows. So a read is sent only while the rows in work are
/// few enough: the rows of the reads sent on that are still being decoded,
/// and the rows of the output columns being encoded. The rows the reader of
/// the scan holds until the rest of their output group arrives are not in
/// work, since only more reads complete that group.
pub(crate) struct ReleaseOrder {
    window: AtomicU64,
    rows_in_work: AtomicUsize,
    /// No read is sent while this many rows are in work.
    most_rows_in_work: usize,
    /// The completed reads that wait to be sent, by request number.
    waiting_reads: Mutex<BTreeMap<usize, RowGroupBuffer>>,
    /// The lowest request number in `waiting_reads`, or `usize::MAX` when it
    /// holds none. A worker reads it to find out, without taking the lock,
    /// that there is nothing to send.
    oldest_waiting_request: AtomicUsize,
}

impl ReleaseOrder {
    const WIDTH: u32 = 32;

    pub(crate) fn new(most_rows_in_work: usize) -> Self {
        Self {
            window: AtomicU64::new(0),
            rows_in_work: AtomicUsize::new(0),
            most_rows_in_work,
            waiting_reads: Mutex::new(BTreeMap::new()),
            oldest_waiting_request: AtomicUsize::new(usize::MAX),
        }
    }

    /// Whether the oldest completed read may be sent now.
    fn has_read_to_send(&self) -> bool {
        self.rows_in_work.load(Ordering::Acquire) < self.most_rows_in_work
            && self.oldest_waiting_request.load(Ordering::Acquire) < self.release_limit()
    }

    /// Rows have started to be encoded.
    pub(crate) fn rows_entered_work(&self, rows: usize) {
        self.rows_in_work.fetch_add(rows, Ordering::AcqRel);
    }

    /// Rows have been decoded, or have been encoded.
    pub(crate) fn rows_left_work(&self, rows: usize) {
        self.rows_in_work.fetch_sub(rows, Ordering::AcqRel);
        if self.has_read_to_send() {
            dispatch::waker::worker_waker().notify_one_waiting();
        }
    }

    fn release_limit(&self) -> usize {
        let first = self.window.load(Ordering::Acquire) >> Self::WIDTH;
        first as usize + Self::WIDTH as usize
    }

    /// Keep a completed read until a worker may send it.
    pub(super) fn hold(&self, read: RowGroupBuffer) {
        let request_number = read.metadata.request_number;
        let mut waiting_reads = self.waiting_reads.lock().unwrap();
        waiting_reads.insert(request_number, read);
        let oldest = *waiting_reads.first_key_value().unwrap().0;
        self.oldest_waiting_request.store(oldest, Ordering::Release);
        drop(waiting_reads);
        // The worker that completed the read may have other jobs, and a
        // worker without any may be asleep.
        if self.has_read_to_send() {
            dispatch::waker::worker_waker().notify_one_waiting();
        }
    }

    /// The oldest completed read, if it is one of the requests that may be
    /// sent and the rows in work leave room for its rows. The caller sends
    /// it and then calls [`sent`](Self::sent).
    pub(super) fn take_next_to_send(&self) -> Option<RowGroupBuffer> {
        if !self.has_read_to_send() {
            return None;
        }
        let mut waiting_reads = self.waiting_reads.lock().unwrap();
        let oldest = waiting_reads.first_entry()?;
        if *oldest.key() >= self.release_limit() {
            return None;
        }
        let read = oldest.remove();
        let next_oldest = waiting_reads
            .first_key_value()
            .map_or(usize::MAX, |(&request_number, _)| request_number);
        self.oldest_waiting_request
            .store(next_oldest, Ordering::Release);
        self.rows_entered_work(read.metadata.count_selected_rows());
        Some(read)
    }

    /// Whether a completed read still waits to be sent.
    pub(super) fn holds_reads(&self) -> bool {
        self.oldest_waiting_request.load(Ordering::Acquire) != usize::MAX
    }

    /// If B and C pass A, sending A opens the next three positions at once.
    /// Mark the request only after the downstream queue has accepted it.
    pub(super) fn sent(&self, request_number: usize) {
        let mut state = self.window.load(Ordering::Acquire);
        loop {
            let first = state >> Self::WIDTH;
            let offset = request_number as u64 - first;
            let mask = (1 << Self::WIDTH) - 1;
            let sent = (state & mask) | (1 << offset);
            let advance = sent.trailing_ones();
            let next = ((first + u64::from(advance)) << Self::WIDTH) | (sent >> advance);
            match self.window.compare_exchange_weak(
                state,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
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
