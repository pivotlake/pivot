//! Requests a fetch's non-key reads, and allows its columns to be decoded, as
//! the output advances.
//!
//! Decoded rows take many times the memory of the pages they are read from
//! and of the pages they are encoded into. So a fetch is worked through
//! [`OUTPUT_ROW_GROUPS_DECODED_TOGETHER`] output row groups at a time, and
//! only their rows are decoded: every read is requested once and its pages
//! are decompressed once, and they wait as pages until their rows' turn.
//!
//! The columns are of two kinds (see [`FetchReads`]). A column read whole
//! has each of its column chunks in one read. These are decoded for a few
//! output row groups, a few columns at once, each encoded as soon as it is
//! decoded. A column read by page, which is where most of the bytes are, has
//! its column chunks read a few pages at a time. These follow the others
//! closely, so an output row group is complete, and leaves memory, as they
//! pass it.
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

/// How many output row groups are decoded together. Fewer hold fewer decoded
/// rows and fewer encoded pages waiting for the last column, and leave the
/// workers less to do at once.
pub(super) const OUTPUT_ROW_GROUPS_DECODED_TOGETHER: usize = 3;

/// The most primitive leaves of the columns read whole that are decoded at
/// one time. A column of more leaves than this is decoded alone.
const MAX_LEAVES_DECODED_AT_ONCE: usize = 32;

/// How many output row groups past the ones being decoded the reads are
/// requested. The store takes tens of milliseconds to answer a read, longer
/// than a few output row groups take, and what has been read waits
/// compressed.
const OUTPUT_ROW_GROUPS_READ_AHEAD: usize = 6;

/// How many output row groups past the last one they are complete for the
/// columns read by page are decoded. They hold most of the bytes, so fewer
/// keep less decompressed and decoded, and leave the workers less to do at
/// once.
const OUTPUT_ROW_GROUPS_DECODED_AHEAD_BY_PAGE: usize = 1;

/// The reads of one non-key column within a fetch still to request.
pub(super) struct ColumnReads {
    /// The column's index in the table schema.
    pub column: usize,
    /// How many primitive leaves the column is stored in.
    pub leaf_count: usize,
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

/// The non-key reads of one fetch and how far its decoding has got.
struct FetchReads {
    order: Arc<FetchOrder>,
    /// For each table column, how many output row groups of the whole
    /// compaction have its pages encoded.
    groups_encoded_by_column: Arc<[AtomicUsize]>,
    /// The columns whose column chunks are one read each, in schema order.
    columns_read_whole: Vec<ColumnReads>,
    /// The columns whose column chunks are read a few pages at a time.
    columns_read_by_page: Vec<ColumnReads>,
    /// How many of the fetch's output row groups the columns read whole have
    /// been started on. Zero before the first ones.
    groups_started: usize,
    /// How many columns read whole have been started on those row groups.
    columns_started: usize,
    /// How many of the fetch's output row groups the columns read by page
    /// may decode.
    groups_allowed_by_page: usize,
}

impl FetchReads {
    fn count_groups(&self) -> usize {
        self.order.output_groups.len()
    }

    /// How many of the fetch's output row groups `column` is complete for.
    /// A column is decoded in output order, so the groups encoded are the
    /// first ones.
    fn count_groups_complete_in(&self, column: &ColumnReads) -> usize {
        self.groups_encoded_by_column[column.column]
            .load(Ordering::Relaxed)
            .saturating_sub(self.order.first_output_group)
            .min(self.count_groups())
    }

    /// How many output row groups, from the first, every one of `columns` is
    /// complete for.
    fn count_groups_complete_in_every(&self, columns: &[ColumnReads]) -> usize {
        columns
            .iter()
            .map(|column| self.count_groups_complete_in(column))
            .min()
            .unwrap_or(self.count_groups())
    }

    fn count_groups_complete_read_whole(&self) -> usize {
        self.count_groups_complete_in_every(&self.columns_read_whole)
    }

    fn count_groups_complete_read_by_page(&self) -> usize {
        self.count_groups_complete_in_every(&self.columns_read_by_page)
    }

    /// Whether `column` has rows it may decode that are not encoded yet.
    fn is_being_decoded(&self, column: &ColumnReads) -> bool {
        self.count_groups_complete_in(column)
            < self.order.groups_allowed_by_column[column.column].load(Ordering::Relaxed)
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

    /// Take the reads of a fetch: those of the columns read whole, in schema
    /// order, and those of the columns read by page.
    pub(super) fn queue_fetch(
        &mut self,
        order: Arc<FetchOrder>,
        columns_read_whole: Vec<ColumnReads>,
        columns_read_by_page: Vec<ColumnReads>,
    ) -> dispatch::UnaryResult<()> {
        self.fetches.push_back(FetchReads {
            order,
            groups_encoded_by_column: self.groups_encoded_by_column.clone(),
            columns_started: columns_read_whole.len(),
            columns_read_whole,
            columns_read_by_page,
            groups_started: 0,
            groups_allowed_by_page: 0,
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
        while self.fetches.front().is_some_and(|fetch| {
            fetch.count_groups_complete_read_whole() == fetch.count_groups()
                && fetch.count_groups_complete_read_by_page() == fetch.count_groups()
        }) {
            self.fetches.pop_front();
        }

        // Where the columns read by page have got to, in output row groups
        // of the whole compaction.
        let position_by_page = self
            .fetches
            .iter()
            .find(|fetch| fetch.count_groups_complete_read_by_page() < fetch.count_groups())
            .map(|fetch| {
                fetch.order.first_output_group + fetch.count_groups_complete_read_by_page()
            });

        let mut allowed_more_rows = false;
        if let Some(index) = self
            .fetches
            .iter()
            .position(|fetch| fetch.count_groups_complete_read_whole() < fetch.count_groups())
        {
            let fetch = &mut self.fetches[index];
            let group_count = fetch.count_groups();
            // The next output row groups are started once every column has
            // been started on the current ones and the columns read by page
            // are close enough behind. Their first columns then start while
            // the current ones' last columns finish, so the workers are not
            // left waiting for the current ones to drain.
            if fetch.columns_started == fetch.columns_read_whole.len()
                && fetch.groups_started < group_count
            {
                let next_position = fetch.order.first_output_group + fetch.groups_started;
                if position_by_page.is_none_or(|position| {
                    next_position <= position + OUTPUT_ROW_GROUPS_DECODED_TOGETHER
                }) {
                    fetch.groups_started = (fetch.groups_started
                        + OUTPUT_ROW_GROUPS_DECODED_TOGETHER)
                        .min(group_count);
                    fetch.columns_started = 0;
                }
            }

            // Start the next columns on those row groups as the columns
            // still being decoded complete.
            let groups_started = fetch.groups_started;
            let mut leaves_being_decoded: usize = fetch
                .columns_read_whole
                .iter()
                .filter(|column| fetch.is_being_decoded(column))
                .map(|column| column.leaf_count)
                .sum();
            while let Some(column) = fetch.columns_read_whole.get(fetch.columns_started) {
                let is_being_decoded = fetch.is_being_decoded(column);
                if leaves_being_decoded > 0
                    && !is_being_decoded
                    && leaves_being_decoded + column.leaf_count > MAX_LEAVES_DECODED_AT_ONCE
                {
                    break;
                }
                if !is_being_decoded {
                    leaves_being_decoded += column.leaf_count;
                }
                fetch.order.groups_allowed_by_column[column.column]
                    .store(groups_started, Ordering::Relaxed);
                fetch.columns_started += 1;
                allowed_more_rows = true;
            }

            // The reads of the columns read whole for the output row groups
            // ahead, which can reach into the fetches after this one.
            let read_position =
                fetch.order.first_output_group + groups_started + OUTPUT_ROW_GROUPS_READ_AHEAD;
            for fetch in self.fetches.iter_mut().skip(index) {
                let Some(groups_to_read) =
                    read_position.checked_sub(fetch.order.first_output_group)
                else {
                    break;
                };
                for column in &mut fetch.columns_read_whole {
                    column.take_reads_before(groups_to_read, requests);
                }
            }
        }

        if let Some(fetch) = self
            .fetches
            .iter_mut()
            .find(|fetch| fetch.count_groups_complete_read_by_page() < fetch.count_groups())
        {
            // The columns read by page follow the columns read whole, a
            // little past the output row groups they are complete for.
            let groups_allowed = fetch.count_groups_complete_read_whole().min(
                fetch.count_groups_complete_read_by_page()
                    + OUTPUT_ROW_GROUPS_DECODED_AHEAD_BY_PAGE,
            );
            if groups_allowed > fetch.groups_allowed_by_page {
                fetch.groups_allowed_by_page = groups_allowed;
                for column in &fetch.columns_read_by_page {
                    fetch.order.groups_allowed_by_column[column.column]
                        .store(groups_allowed, Ordering::Relaxed);
                }
                allowed_more_rows = true;
            }
            let groups_to_read = fetch.groups_allowed_by_page + OUTPUT_ROW_GROUPS_READ_AHEAD;
            for column in &mut fetch.columns_read_by_page {
                column.take_reads_before(groups_to_read, requests);
            }
        }

        // The stages holding those rows look at them again only when told,
        // and their workers may be asleep.
        if allowed_more_rows {
            dispatch::waker::WaitingWork::note_may_resume();
            dispatch::waker::waker_set().notify_all();
        }
    }
}
