//! Requests a fetch's non-key reads, and allows its columns to be decoded, as
//! the output advances.
//!
//! A column chunk's pages and dictionary, once decompressed, and its decoded
//! rows take many times the memory of the bytes they are read from and of
//! the pages they are encoded into. So a fetch is worked through a few
//! columns at a time: a column is decoded and encoded for every output row
//! group of the fetch before the next column is started, and only the
//! columns in progress have input decompressed and rows decoded. Every read
//! is requested once and waits compressed until its column gets to its rows.
//!
//! What waits instead is encoded pages: an output row group can be written
//! only once its last column is encoded. The next fetch is started when the
//! last output row group of this one is complete, so only one fetch's pages
//! wait.
//!
//! The columns are of two kinds (see [`FetchReads`]). A column read whole
//! has each of its column chunks in one read. These go first, the ones with
//! the fewest bytes before the others, so that few bytes wait long. A column
//! read by page, which is where most of the bytes are, has its column chunks
//! read a few pages at a time, so it never has much input in memory. These
//! go last, close behind the others, so an output row group is complete, and
//! leaves memory, as they pass it.
//!
//! A column is complete for an output row group once its pages for the group
//! are encoded, which is when its decoded rows are freed. The column
//! assembler counts those and runs the scheduler each time, since its worker
//! is the one kept free of encoding.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dispatch::ChannelInputSender;

use super::positioned_column_fetcher::FetchOrder;
use crate::types::metadata::QueryRowGroupMetadata;

/// How many output row groups of a column read whole are allowed to be
/// decoded at a time. A column is allowed its next ones while this many of
/// the ones before are not encoded yet, so the decoders are not left waiting
/// for the encoders. Fewer keep fewer decoded rows.
const OUTPUT_ROW_GROUPS_DECODED_TOGETHER: usize = 3;

/// The most primitive leaves of the columns read whole that are in progress
/// at one time. A column of more leaves than this is in progress alone.
const MAX_LEAVES_DECODED_AT_ONCE: usize = 32;

/// The most bytes the columns read whole that are in progress at one time
/// have decompressed. A column chunk stays decompressed from the first
/// output row group that takes its rows to the last, so a column of files
/// that all overlap has all of them decompressed at once. A column of more
/// bytes than this is in progress alone.
const MAX_BYTES_DECOMPRESSED_AT_ONCE: usize = 512 * 1024 * 1024;

/// The most compressed bytes requested for the columns read whole that are
/// next in turn, so that they are there when their turn comes. The first of
/// them is always requested.
const MAX_BYTES_READ_AHEAD_OF_THEIR_TURN: usize = 256 * 1024 * 1024;

/// How many output row groups past the last one it is complete for a column
/// read by page is decoded. More are decoded and encoded side by side, and
/// more decoded rows are kept.
const OUTPUT_ROW_GROUPS_DECODED_AHEAD_BY_PAGE: usize = 2;

/// How many output row groups past the ones a column may decode its reads
/// are requested. The store takes tens of milliseconds to answer a read,
/// longer than a few output row groups take, and what has been read waits
/// compressed.
const OUTPUT_ROW_GROUPS_READ_AHEAD: usize = 6;

/// The reads of one non-key column within a fetch still to request.
pub(super) struct ColumnReads {
    /// The column's index in the table schema.
    pub column: usize,
    /// How many primitive leaves the column is stored in.
    pub leaf_count: usize,
    /// The bytes of the column chunks the reads are of, as stored.
    pub compressed_bytes: usize,
    /// The most bytes those column chunks hold decompressed at one time.
    pub most_bytes_decompressed_at_once: usize,
    /// Each read with the first output row group of the fetch that takes
    /// any of its rows, in that order.
    pub reads: VecDeque<(usize, QueryRowGroupMetadata)>,
}

impl ColumnReads {
    /// Move the reads whose rows start before output row group `groups` of
    /// the fetch to `requests`.
    fn take_reads_before(&mut self, groups: usize, requests: &mut Vec<QueryRowGroupMetadata>) {
        while let Some((_, request)) = self
            .reads
            .pop_front_if(|(first_output_group, _)| *first_output_group < groups)
        {
            requests.push(request);
        }
    }
}

/// The non-key reads of one fetch.
struct FetchReads {
    order: Arc<FetchOrder>,
    /// For each table column, how many output row groups of the whole
    /// compaction have its pages encoded.
    groups_encoded_by_column: Arc<[AtomicUsize]>,
    /// The columns whose column chunks are one read each, in the order they
    /// are started.
    columns_read_whole: Vec<ColumnReads>,
    /// The columns with column chunks read a few pages at a time.
    columns_read_by_page: Vec<ColumnReads>,
}

impl FetchReads {
    fn count_groups(&self) -> usize {
        self.order.output_groups.len()
    }

    /// How many of the fetch's output row groups `column` is complete for.
    fn count_groups_complete_in(&self, column: &ColumnReads) -> usize {
        self.groups_encoded_by_column[column.column]
            .load(Ordering::Relaxed)
            .saturating_sub(self.order.first_output_group)
            .min(self.count_groups())
    }

    /// How many of the fetch's output row groups `column` may decode.
    fn count_groups_allowed_in(&self, column: &ColumnReads) -> usize {
        self.order.groups_allowed_by_column[column.column].load(Ordering::Relaxed)
    }

    fn is_complete(&self) -> bool {
        self.columns_read_whole
            .iter()
            .chain(&self.columns_read_by_page)
            .all(|column| self.count_groups_complete_in(column) == self.count_groups())
    }

    fn has_reads_to_request(&self) -> bool {
        self.columns_read_whole
            .iter()
            .chain(&self.columns_read_by_page)
            .any(|column| !column.reads.is_empty())
    }
}

/// Shared by the fetcher, which queues each fetch's reads, and the column
/// assembler, which runs it as columns complete.
pub(super) struct ReadScheduler {
    request_sender: ChannelInputSender<QueryRowGroupMetadata>,
    /// For each table column, how many output row groups of the whole
    /// compaction have its pages encoded, counted by the column assembler.
    groups_encoded_by_column: Arc<[AtomicUsize]>,
    /// The fetches with reads to request or rows to decode, oldest first.
    /// The first one is the one being worked through.
    fetches: VecDeque<FetchReads>,
    /// Sequence across all non-key reads, including every column and fetch.
    next_request_number: usize,
    /// Whether reads and decoding follow the output. Not when every read is
    /// requested before the dataflow runs, with nothing to follow yet.
    follows_output: bool,
    /// Whether the fetcher has queued the last fetch.
    is_every_fetch_queued: bool,
}

impl ReadScheduler {
    /// With `follows_output` unset, every read is requested as its fetch is
    /// queued, and every row is decoded as it arrives.
    pub(super) fn new(
        request_sender: ChannelInputSender<QueryRowGroupMetadata>,
        groups_encoded_by_column: Arc<[AtomicUsize]>,
        follows_output: bool,
    ) -> Self {
        Self {
            request_sender,
            groups_encoded_by_column,
            fetches: VecDeque::new(),
            next_request_number: 0,
            follows_output,
            is_every_fetch_queued: false,
        }
    }

    /// Whether reads and decoding follow the output.
    pub(super) fn follows_output(&self) -> bool {
        self.follows_output
    }

    /// Take the reads of a fetch: those of the columns read whole, in the
    /// order to start them, and those of the columns read by page.
    pub(super) fn queue_fetch(
        &mut self,
        order: Arc<FetchOrder>,
        columns_read_whole: Vec<ColumnReads>,
        columns_read_by_page: Vec<ColumnReads>,
    ) -> dispatch::UnaryResult<()> {
        self.fetches.push_back(FetchReads {
            order,
            groups_encoded_by_column: self.groups_encoded_by_column.clone(),
            columns_read_whole,
            columns_read_by_page,
        });
        self.request_ready_reads()
    }

    /// No fetch follows the ones queued: the requests end with their reads.
    pub(super) fn finish_queuing(&mut self) -> dispatch::UnaryResult<()> {
        self.is_every_fetch_queued = true;
        self.request_ready_reads()
    }

    /// Allow the rows the output is ready for to be decoded, and request the
    /// reads they and the rows after them need.
    pub(super) fn request_ready_reads(&mut self) -> dispatch::UnaryResult<()> {
        let mut requests = Vec::new();
        if self.follows_output {
            self.advance_decoding(&mut requests);
        } else {
            for fetch in self.fetches.drain(..) {
                for column in fetch
                    .columns_read_whole
                    .into_iter()
                    .chain(fetch.columns_read_by_page)
                {
                    requests.extend(column.reads.into_iter().map(|(_, request)| request));
                }
            }
        }
        for mut request in requests {
            request.request_number = self.next_request_number;
            self.request_sender.try_send(request)?;
            self.next_request_number += 1;
        }
        if self.is_every_fetch_queued && !self.fetches.iter().any(FetchReads::has_reads_to_request)
        {
            self.request_sender.close();
        }
        Ok(())
    }

    fn advance_decoding(&mut self, requests: &mut Vec<QueryRowGroupMetadata>) {
        while self.fetches.front().is_some_and(FetchReads::is_complete) {
            self.fetches.pop_front();
        }
        let Some(fetch) = self.fetches.front_mut() else {
            return;
        };
        let group_count = fetch.count_groups();

        let columns_in_progress = fetch.columns_read_whole.iter().filter(|column| {
            fetch.count_groups_allowed_in(column) > 0
                && fetch.count_groups_complete_in(column) < group_count
        });
        let mut leaves_in_progress: usize = columns_in_progress
            .clone()
            .map(|column| column.leaf_count)
            .sum();
        let mut bytes_in_progress: usize = columns_in_progress
            .map(|column| column.most_bytes_decompressed_at_once)
            .sum();
        // Once a column has to wait for room, so do the ones after it.
        let mut is_waiting_for_room = false;
        let mut leaves_read_ahead_of_their_turn = 0;
        let mut bytes_read_ahead_of_their_turn = 0;
        let mut allowed_more_rows = false;
        for index in 0..fetch.columns_read_whole.len() {
            let column = &fetch.columns_read_whole[index];
            let groups_complete = fetch.count_groups_complete_in(column);
            if groups_complete == group_count {
                continue;
            }
            let mut groups_allowed = fetch.count_groups_allowed_in(column);
            if groups_allowed == 0 {
                is_waiting_for_room |= leaves_in_progress > 0
                    && (leaves_in_progress + column.leaf_count > MAX_LEAVES_DECODED_AT_ONCE
                        || bytes_in_progress + column.most_bytes_decompressed_at_once
                            > MAX_BYTES_DECOMPRESSED_AT_ONCE);
                if is_waiting_for_room {
                    // The first reads of the columns next in turn are
                    // requested, so they are there when the turn comes.
                    if leaves_read_ahead_of_their_turn >= MAX_LEAVES_DECODED_AT_ONCE
                        || (bytes_read_ahead_of_their_turn > 0
                            && bytes_read_ahead_of_their_turn + column.compressed_bytes
                                > MAX_BYTES_READ_AHEAD_OF_THEIR_TURN)
                    {
                        break;
                    }
                    leaves_read_ahead_of_their_turn += column.leaf_count;
                    bytes_read_ahead_of_their_turn += column.compressed_bytes;
                    fetch.columns_read_whole[index]
                        .take_reads_before(OUTPUT_ROW_GROUPS_READ_AHEAD, requests);
                    continue;
                }
                leaves_in_progress += column.leaf_count;
                bytes_in_progress += column.most_bytes_decompressed_at_once;
            }
            if groups_allowed < group_count
                && groups_allowed.saturating_sub(groups_complete)
                    <= OUTPUT_ROW_GROUPS_DECODED_TOGETHER
            {
                groups_allowed =
                    (groups_allowed + OUTPUT_ROW_GROUPS_DECODED_TOGETHER).min(group_count);
                fetch.order.groups_allowed_by_column[column.column]
                    .store(groups_allowed, Ordering::Relaxed);
                allowed_more_rows = true;
            }
            fetch.columns_read_whole[index]
                .take_reads_before(groups_allowed + OUTPUT_ROW_GROUPS_READ_AHEAD, requests);
        }

        // A column read by page follows the slowest column read whole. Its
        // reads are requested for the output row groups that column has
        // been started on.
        let groups_complete_read_whole = fetch
            .columns_read_whole
            .iter()
            .map(|column| fetch.count_groups_complete_in(column))
            .min()
            .unwrap_or(group_count);
        let groups_started_read_whole = fetch
            .columns_read_whole
            .iter()
            .map(|column| fetch.count_groups_allowed_in(column))
            .min()
            .unwrap_or(group_count);
        for index in 0..fetch.columns_read_by_page.len() {
            let column = &fetch.columns_read_by_page[index];
            let groups_allowed = groups_complete_read_whole.min(
                fetch.count_groups_complete_in(column) + OUTPUT_ROW_GROUPS_DECODED_AHEAD_BY_PAGE,
            );
            let groups_allowed_before = fetch.order.groups_allowed_by_column[column.column]
                .fetch_max(groups_allowed, Ordering::Relaxed);
            allowed_more_rows |= groups_allowed > groups_allowed_before;
            let groups_to_read = groups_started_read_whole
                .min(groups_allowed.max(groups_allowed_before) + OUTPUT_ROW_GROUPS_READ_AHEAD);
            fetch.columns_read_by_page[index].take_reads_before(groups_to_read, requests);
        }

        // The stages holding those rows look at them again only when told,
        // and their workers may be asleep.
        if allowed_more_rows {
            dispatch::waker::WaitingWork::note_may_resume();
            dispatch::waker::waker_set().notify_all();
        }
    }
}
