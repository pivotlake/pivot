//! What the input files of a compaction share to get their columns read.
//!
//! An [`InputFile`](super::input_file::InputFile) fetches, decompresses and
//! decodes nothing itself. It asks through the [`ReadRequests`]: a request
//! for a column chunk goes into the pipeline's request queue, and a release
//! of rows goes to the gates and the cutters (see [`GatedReads`]). A
//! requested chunk is counted here against the compaction's one
//! [`MemoryBudget`]; what the released rows hold is counted where they are
//! cut.

use std::sync::Arc;
use std::sync::mpsc;

use dispatch::ChannelInputSender;

use crate::ParquetTable;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::writing::compacting::read::pipeline::gated_reads::GatedReads;

/// The requests and releases of every input file.
pub(crate) struct ReadRequests {
    table: Arc<ParquetTable>,
    /// The queue the requests for column chunks go into.
    request_sender: ChannelInputSender<QueryRowGroupMetadata>,
    pub(crate) gated_reads: Arc<GatedReads>,
    pub(crate) memory_budget: Arc<MemoryBudget>,
    /// The compressed size of every chunk requested so far.
    requested_compressed_bytes: usize,
    /// The most compressed bytes that may be requested and not yet let
    /// through to be decompressed, once a chunk fetched ahead is among
    /// them.
    fetch_ahead_bytes: usize,
    /// The most compressed bytes that may be on their way from the files,
    /// requested and not yet at the `DecompressGate`, once a chunk fetched
    /// ahead is among them.
    most_bytes_on_their_way: usize,
    /// Tells each worker's `DecompressGate` the number of each read that
    /// rows were released of.
    released_reads_to_gates: Vec<mpsc::Sender<usize>>,
    /// Tells each worker's `ReleasedRowsCutter` the number of each read
    /// that rows were released of or became required of.
    released_reads_to_cutters: Vec<mpsc::Sender<usize>>,
    /// Whether a gate or a cutter was told of a read since the workers
    /// were last woken.
    has_told_workers_of_reads: bool,
}

impl ReadRequests {
    /// Nothing requested yet of the files of `table`. Requests go to the
    /// pipeline through `request_sender`, which must have room for one
    /// request per column of every row group of the table. Chunks are
    /// fetched ahead within `fetch_ahead_bytes` (see
    /// [`has_room_to_fetch_ahead`](Self::has_room_to_fetch_ahead)), and
    /// only while no more than `most_bytes_on_their_way` are on their way
    /// from the files.
    ///
    /// Returned with the requests, for each of `worker_count` workers:
    /// what its gate, and what its cutter, is told through of the reads
    /// whose marks move.
    pub(crate) fn new(
        table: Arc<ParquetTable>,
        gated_reads: Arc<GatedReads>,
        memory_budget: Arc<MemoryBudget>,
        request_sender: ChannelInputSender<QueryRowGroupMetadata>,
        fetch_ahead_bytes: usize,
        most_bytes_on_their_way: usize,
        worker_count: usize,
    ) -> (Self, Vec<mpsc::Receiver<usize>>, Vec<mpsc::Receiver<usize>>) {
        let (released_reads_to_gates, released_reads_of_gates) =
            (0..worker_count).map(|_| mpsc::channel()).unzip();
        let (released_reads_to_cutters, released_reads_of_cutters) =
            (0..worker_count).map(|_| mpsc::channel()).unzip();
        let read_requests = Self {
            requested_compressed_bytes: 0,
            fetch_ahead_bytes,
            most_bytes_on_their_way,
            released_reads_to_gates,
            released_reads_to_cutters,
            has_told_workers_of_reads: false,
            table,
            request_sender,
            gated_reads,
            memory_budget,
        };
        (
            read_requests,
            released_reads_of_gates,
            released_reads_of_cutters,
        )
    }

    /// Request the chunk of table column `column` of the row group at
    /// `row_group` in the table's list of row groups, which is
    /// `compressed_bytes` in the file. The pipeline fetches it whole, and
    /// its size is counted as held from here on.
    pub(crate) fn request_column(
        &mut self,
        row_group: usize,
        column: usize,
        compressed_bytes: usize,
    ) {
        self.requested_compressed_bytes += compressed_bytes;
        self.memory_budget.add(compressed_bytes);
        let request =
            QueryRowGroupMetadata::new_of_column(&self.table, row_group, column, RowSelection::All);
        self.request_sender
            .try_send(request)
            .unwrap_or_else(|_| panic!("the request queue has room for every read"));
    }

    /// Whether a chunk of `compressed_bytes` may be requested before its
    /// rows are to be decoded.
    ///
    /// It may while all of these hold:
    ///
    /// - The memory budget has room for it.
    /// - With it, the compressed bytes that were requested and not yet let
    ///   through to be decompressed stay within the limit on fetching
    ///   ahead. Those bytes are on their way from the files or wait at the
    ///   `DecompressGate`.
    /// - With it, the bytes on their way from the files stay within what
    ///   the files' medium delivers in the time one read takes, and within
    ///   the bytes let through so far, or nothing is on its way. The pool
    ///   keeps a block for every byte from the moment it is asked for.
    ///   Bytes asked for beyond what can arrive meanwhile would only hold
    ///   those blocks for longer. And when the read starts, the budget is
    ///   empty and would let all of them be asked for at once, on top of
    ///   which the first rows are then decoded: so fetching ahead grows
    ///   with what the read has let through, and the chunks its first rows
    ///   need are requested as those rows are released.
    pub(crate) fn has_room_to_fetch_ahead(&self, compressed_bytes: usize) -> bool {
        let let_through_bytes = self.gated_reads.count_compressed_bytes_let_through();
        let waiting_bytes = self.requested_compressed_bytes - let_through_bytes;
        let bytes_on_their_way =
            self.requested_compressed_bytes - self.gated_reads.count_compressed_bytes_arrived();
        let most_bytes_on_their_way = self.most_bytes_on_their_way.min(let_through_bytes);
        let has_room_on_the_way = bytes_on_their_way == 0
            || bytes_on_their_way + compressed_bytes <= most_bytes_on_their_way;
        waiting_bytes + compressed_bytes <= self.fetch_ahead_bytes
            && has_room_on_the_way
            && self.memory_budget.has_room_for(compressed_bytes)
    }

    /// Let every row before `rows_end` of table column `column` of the row
    /// group at `row_group` be decompressed, and cut for the decoders once
    /// the memory budget has room. Every worker's gate and cutter are told
    /// of the read: the compacter does not know which of them hold its
    /// pages. They look at it once their workers are woken (see
    /// [`wake_workers_told_of_reads`](Self::wake_workers_told_of_reads)).
    ///
    /// A gate or cutter that has finished is told nothing more: it holds
    /// no page of any read by then.
    pub(crate) fn release_rows_before(&mut self, row_group: usize, column: usize, rows_end: u32) {
        let read = self.gated_reads.index_read(row_group, column);
        self.gated_reads.release_rows_before(read, rows_end);
        for released_reads in &self.released_reads_to_gates {
            let _ = released_reads.send(read);
        }
        for released_reads in &self.released_reads_to_cutters {
            let _ = released_reads.send(read);
        }
        self.has_told_workers_of_reads = true;
    }

    /// Have every row before `rows_end` of table column `column` of the row
    /// group at `row_group` cut for the decoders whatever the memory
    /// budget says: the output cannot go on without those rows. Returns
    /// whether that is news, of which every cutter is then told.
    pub(crate) fn require_rows_before(
        &mut self,
        row_group: usize,
        column: usize,
        rows_end: u32,
    ) -> bool {
        let read = self.gated_reads.index_read(row_group, column);
        let is_news = self.gated_reads.require_rows_before(read, rows_end);
        if is_news {
            for released_reads in &self.released_reads_to_cutters {
                let _ = released_reads.send(read);
            }
            self.has_told_workers_of_reads = true;
        }
        is_news
    }

    /// Wake every worker if a gate or a cutter was told of a read since
    /// the last call, so that they look at it, or if a cutter was refused
    /// room for released rows and the memory budget is within its limit
    /// again.
    pub(crate) fn wake_workers_told_of_reads(&mut self) {
        let has_room_for_refused_rows =
            self.memory_budget.has_room_for(0) && self.gated_reads.take_cutter_waiting_for_room();
        if std::mem::take(&mut self.has_told_workers_of_reads) || has_room_for_refused_rows {
            for worker in 0..self.released_reads_to_gates.len() {
                dispatch::waker::waker_set().notify_worker(worker);
            }
        }
    }

    /// Tell the pipeline that no request follows, which lets the dataflow
    /// end.
    pub(crate) fn close(&self) {
        self.request_sender.close();
    }
}
