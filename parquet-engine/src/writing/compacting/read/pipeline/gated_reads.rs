//! What the compacter, the gates and the cutters share about the reads.
//!
//! A *read* is one column of one input row group. The compacter requests
//! it once, and the pipeline fetches the column's chunk of that row group
//! whole. Its pages then wait, compressed, for a
//! [`DecompressGate`](super::decompress_gate::DecompressGate) to let them
//! on, and its rows wait, as decompressed pages, for a
//! [`ReleasedRowsCutter`](super::released_rows_cutter::ReleasedRowsCutter)
//! to cut them. The gate and the cutter run on the compaction worker,
//! where the compacter runs: a release then waits for no other worker, which
//! may be in the middle of encoding a leaf.
//!
//! Each read has three marks here, each one number:
//!
//! - Its *released* rows ([`GatedReads::release_rows_before`]): every row
//!   before the mark may be decompressed, and cut for the decoders once
//!   the memory budget has room for it. Only the compacter writes it.
//! - Its *required* rows ([`GatedReads::require_rows_before`]): the output
//!   cannot go on without the rows before the mark, so they are cut
//!   whatever the budget says. Only the compacter writes it.
//! - Its *cut* rows ([`GatedReads::record_rows_cut`]): every row before
//!   the mark was cut for the decoders. Only the read's cutter writes it.
//!   The compacter releases more rows of a read only once the rows it
//!   released before are cut, so that pages are not decompressed further
//!   ahead than the budget lets them be used.
//!
//! The compacter tells the gate and the cutter which read it moved a mark
//! of (see [`ReadRequests`](super::super::input::read_requests::ReadRequests)),
//! and they look at that read only.
//!
//! The `DecompressGate`s report back how many compressed bytes they have
//! let through.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use crate::reading::DECODE_RANGE_ROWS;
use crate::types::metadata::QueryRowGroupMetadata;

/// How many rows of a sort column are released, and cut for the decoders,
/// at a time. The merge compares the keys of the same rows of every sort
/// column, so the rows of each are cut into ranges of the same rows, in
/// whatever order their pages and releases arrive. Keys are held until
/// their rows are merged and sent on, which is long when many files are
/// merged together, so the ranges are short: each of their arrays keeps
/// the block of memory it was built in.
pub(crate) const SORT_KEY_RANGE_ROWS: u32 = 2048;

/// The reads of a compaction, as the compacter, the gates and the cutters
/// share them.
pub(crate) struct GatedReads {
    /// How many columns the table has.
    column_count: usize,
    /// For each column of the table, whether the files are sorted by it.
    is_sort_column: Vec<bool>,
    /// For each row group, how many of its reads have rows that are not
    /// cut for the decoders yet.
    uncut_reads_per_row_group: Vec<AtomicUsize>,
    /// For each read, the row of its row group before which every row is
    /// released. Only the compacter writes it.
    released_rows_end: Vec<AtomicU32>,
    /// For each read, the row of its row group before which the output
    /// cannot go on without every row: they are cut for the decoders
    /// whatever the memory budget says. Only the compacter writes it.
    required_rows_end: Vec<AtomicU32>,
    /// For each read, the row of its row group before which every row was
    /// cut for the decoders. Only the read's cutter writes it.
    cut_rows_end: Vec<AtomicU32>,
    /// The compressed size of every page that no longer waits compressed
    /// at a `DecompressGate`.
    let_through_compressed_bytes: AtomicUsize,
    /// The compressed size of every page of a requested chunk that has
    /// reached the `DecompressGate`.
    arrived_compressed_bytes: AtomicUsize,
}

impl GatedReads {
    /// `sort_columns` are the table columns the files are sorted by.
    /// The reads of each of `column_count` columns of each of
    /// `row_group_count` row groups, none released yet.
    pub(crate) fn new(
        row_group_count: usize,
        column_count: usize,
        sort_columns: &[usize],
    ) -> Arc<Self> {
        Arc::new(Self {
            column_count,
            is_sort_column: (0..column_count)
                .map(|column| sort_columns.contains(&column))
                .collect(),
            uncut_reads_per_row_group: (0..row_group_count)
                .map(|_| AtomicUsize::new(column_count))
                .collect(),
            released_rows_end: (0..row_group_count * column_count)
                .map(|_| AtomicU32::new(0))
                .collect(),
            required_rows_end: (0..row_group_count * column_count)
                .map(|_| AtomicU32::new(0))
                .collect(),
            cut_rows_end: (0..row_group_count * column_count)
                .map(|_| AtomicU32::new(0))
                .collect(),
            let_through_compressed_bytes: AtomicUsize::new(0),
            arrived_compressed_bytes: AtomicUsize::new(0),
        })
    }

    /// The number of the read of table column `column` of the row group
    /// at `row_group` in the table's list of row groups.
    pub(crate) fn index_read(&self, row_group: usize, column: usize) -> usize {
        row_group * self.column_count + column
    }

    /// The row group, by its place in the table's list of row groups, and
    /// the table column that `read` is of.
    pub(crate) fn find_row_group_and_column(&self, read: usize) -> (usize, usize) {
        (read / self.column_count, read % self.column_count)
    }

    /// The number of the read that `metadata` is carried by.
    pub(crate) fn find_read_index(&self, metadata: &QueryRowGroupMetadata) -> usize {
        let read_key = metadata.read_key();
        let column = read_key
            .column
            .expect("every read of a compaction names its column");
        self.index_read(read_key.row_group_index, column)
    }

    /// Let every row of `read` before `rows_end` be decompressed, now or
    /// once its pages have been fetched, and cut for the decoders once the
    /// memory budget has room. The gate and the cutter look at the read
    /// again once they are told of the release.
    pub(crate) fn release_rows_before(&self, read: usize, rows_end: u32) {
        self.released_rows_end[read].store(rows_end, Ordering::SeqCst);
    }

    /// Have every row of `read` before `rows_end` cut for the decoders
    /// whatever the memory budget says: the output cannot go on without
    /// those rows. Returns whether that is news.
    pub(crate) fn require_rows_before(&self, read: usize, rows_end: u32) -> bool {
        self.required_rows_end[read].fetch_max(rows_end, Ordering::SeqCst) < rows_end
    }

    /// Whether the output cannot go on without row `row` of `read`.
    pub(crate) fn is_row_required(&self, read: usize, row: u32) -> bool {
        row < self.required_rows_end[read].load(Ordering::SeqCst)
    }

    /// Record that every row of `read` before `rows_end` was cut for the
    /// decoders.
    pub(crate) fn record_rows_cut(&self, read: usize, rows_end: u32) {
        self.cut_rows_end[read].store(rows_end, Ordering::SeqCst);
    }

    /// The row of `read` before which every row was cut for the decoders.
    pub(crate) fn find_cut_rows_end(&self, read: usize) -> u32 {
        self.cut_rows_end[read].load(Ordering::SeqCst)
    }

    /// The most rows of `read` that are cut into one range for the
    /// decoders: [`SORT_KEY_RANGE_ROWS`] of a sort column, and as many as a
    /// scan decodes in one go of any other.
    pub(crate) fn find_range_rows(&self, read: usize) -> u32 {
        match self.is_sort_column[read % self.column_count] {
            true => SORT_KEY_RANGE_ROWS,
            false => DECODE_RANGE_ROWS,
        }
    }

    /// Record that every row of `read` was cut for the decoders. Returns
    /// whether it was the last read of its row group of which that was
    /// still to happen: nothing will read the row group's bytes again.
    pub(crate) fn record_read_cut(&self, read: usize) -> bool {
        let uncut_reads = &self.uncut_reads_per_row_group[read / self.column_count];
        uncut_reads.fetch_sub(1, Ordering::AcqRel) == 1
    }

    /// The row of `read` before which every row is released.
    pub(crate) fn find_released_rows_end(&self, read: usize) -> u32 {
        self.released_rows_end[read].load(Ordering::SeqCst)
    }

    /// Whether row `row` of `read` is released.
    pub(crate) fn is_row_released(&self, read: usize, row: u32) -> bool {
        row < self.released_rows_end[read].load(Ordering::SeqCst)
    }

    /// Record that a page of `compressed_bytes` no longer waits at a
    /// `DecompressGate`: the gate let it through, or asked for it again
    /// because a row of it was released.
    pub(crate) fn record_page_let_through(&self, compressed_bytes: usize) {
        self.let_through_compressed_bytes
            .fetch_add(compressed_bytes, Ordering::Relaxed);
    }

    /// The compressed size of every page that no longer waits compressed
    /// at a `DecompressGate`.
    pub(crate) fn count_compressed_bytes_let_through(&self) -> usize {
        self.let_through_compressed_bytes.load(Ordering::Relaxed)
    }

    /// Record that a page of `compressed_bytes` of a requested chunk has
    /// reached the `DecompressGate`: it is no longer on its way from its
    /// file.
    pub(crate) fn record_page_arrived(&self, compressed_bytes: usize) {
        self.arrived_compressed_bytes
            .fetch_add(compressed_bytes, Ordering::Relaxed);
    }

    /// The compressed size of every page of a requested chunk that has
    /// reached the `DecompressGate`.
    pub(crate) fn count_compressed_bytes_arrived(&self) -> usize {
        self.arrived_compressed_bytes.load(Ordering::Relaxed)
    }
}
