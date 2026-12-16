//! Requests a fetch's non-key reads, and lets its columns be decoded, as the
//! output advances.
//!
//! Decoded rows take many times the memory of the pages they are read from
//! and of the pages they are encoded into. So a fetch is worked through in
//! stripes of [`OUTPUT_GROUPS_PER_STRIPE`] output row groups, and only the
//! rows of the stripe in progress are decoded: every read is requested once
//! and its pages are decompressed once, and they wait as pages until the
//! stripe that takes their rows.
//!
//! The columns are of two kinds (see [`FetchReads`]). The columns whose
//! chunks are one read each are decoded a stripe at a time, a few columns
//! at once, each encoded as soon as it is decoded. The columns read a few
//! pages at a time, which hold most of the bytes, follow behind them a few
//! output row groups at a time, so an output row group is complete, and
//! leaves memory, as they pass it.
//!
//! A column is complete for an output row group once its pages for the group
//! are encoded, which is when its decoded rows are let go. The column
//! assembler counts those and runs the scheduler each time, since its worker
//! is the one kept free of encoding.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dispatch::ChannelInputSender;

use super::positioned_column_fetcher::FetchOrder;
use crate::types::metadata::QueryRowGroupMetadata;

/// Output row groups decoded together. A narrower stripe holds fewer decoded
/// rows and fewer encoded pages waiting for the stripe's last column, and
/// leaves the workers less to do at once.
pub(super) const OUTPUT_GROUPS_PER_STRIPE: usize = 4;

/// The most primitive leaves in the whole-chunk columns decoded for a stripe
/// at one time. A column of more leaves than this is decoded alone.
const MAX_LEAVES_DECODED_AT_ONCE: usize = 32;

/// How many stripes past the one being decoded the whole-chunk reads are
/// requested. The store takes tens of milliseconds to answer a read, longer
/// than a stripe takes, and what has been read waits compressed.
const STRIPES_READ_AHEAD: usize = 3;

/// How many output row groups past the ones being decoded the reads cut at
/// pages are requested, for the same reason.
const OUTPUT_GROUPS_OF_PAGES_READ_AHEAD: usize = 12;

/// How many output row groups past the last one they are complete for the
/// page-cut columns are decoded. They hold most of the bytes, so fewer keep
/// less decompressed and decoded, and leave the workers less to do at once.
const OUTPUT_GROUPS_OF_PAGES_DECODED_AHEAD: usize = 2;

/// How many stripes the whole-chunk columns may be decoded ahead of the
/// output row groups the page-cut columns are complete for. Their encoded
/// pages wait for those columns.
const STRIPES_DECODED_AHEAD_OF_PAGES: usize = 1;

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

/// The non-key reads of one fetch and how far its stripes have got.
struct FetchReads {
    order: Arc<FetchOrder>,
    /// For each table column, how many output row groups of the whole
    /// compaction have its pages encoded.
    groups_encoded_by_column: Arc<[AtomicUsize]>,
    /// The columns whose chunks are one read each, in schema order.
    whole_chunk_columns: Vec<ColumnReads>,
    /// The columns read a few pages at a time.
    page_cut_columns: Vec<ColumnReads>,
    /// The end of the stripe the whole-chunk columns are being decoded for,
    /// in output row groups of the fetch. Zero before the first stripe.
    whole_chunk_stripe_end: usize,
    /// How many whole-chunk columns have been let into that stripe.
    whole_chunk_columns_admitted: usize,
    /// How many of the fetch's output row groups the page-cut columns have
    /// been let decode.
    page_cut_groups_decodable: usize,
}

impl FetchReads {
    fn count_groups(&self) -> usize {
        self.order.output_groups.len()
    }

    /// How many of the fetch's output row groups `column` is complete for.
    /// A column is decoded a stripe at a time, so the groups encoded are the
    /// first ones.
    fn count_groups_complete_in(&self, column: &ColumnReads) -> usize {
        self.groups_encoded_by_column[column.column]
            .load(Ordering::Relaxed)
            .saturating_sub(self.order.first_output_group)
            .min(self.count_groups())
    }

    /// How many output row groups, from the first, every one of `columns` is
    /// complete for.
    fn count_complete_groups(&self, columns: &[ColumnReads]) -> usize {
        columns
            .iter()
            .map(|column| self.count_groups_complete_in(column))
            .min()
            .unwrap_or(self.count_groups())
    }

    fn count_groups_complete_in_whole_chunks(&self) -> usize {
        self.count_complete_groups(&self.whole_chunk_columns)
    }

    fn count_groups_complete_in_page_cuts(&self) -> usize {
        self.count_complete_groups(&self.page_cut_columns)
    }

    fn has_reads_to_request(&self) -> bool {
        self.whole_chunk_columns
            .iter()
            .chain(&self.page_cut_columns)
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
    /// The fetches with reads to request or stripes to decode, oldest first.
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
    pub(super) fn new(
        request_sender: ChannelInputSender<QueryRowGroupMetadata>,
        groups_encoded_by_column: Arc<[AtomicUsize]>,
    ) -> Self {
        Self {
            request_sender,
            groups_encoded_by_column,
            fetches: VecDeque::new(),
            next_request_number: 0,
            follows_output: true,
            is_every_fetch_queued: false,
        }
    }

    /// Whether reads and decoding follow the output.
    pub(super) fn follows_output(&self) -> bool {
        self.follows_output
    }

    /// Request every read as its fetch is queued, and decode every row as it
    /// arrives.
    pub(super) fn request_every_read_at_once(&mut self) {
        self.follows_output = false;
    }

    /// Take the reads of a fetch: those of the columns whose chunks are one
    /// read each, in schema order, and those of the columns read a few pages
    /// at a time.
    pub(super) fn queue_fetch(
        &mut self,
        order: Arc<FetchOrder>,
        whole_chunk_columns: Vec<ColumnReads>,
        page_cut_columns: Vec<ColumnReads>,
    ) -> dispatch::UnaryResult<()> {
        self.fetches.push_back(FetchReads {
            order,
            groups_encoded_by_column: self.groups_encoded_by_column.clone(),
            whole_chunk_columns_admitted: whole_chunk_columns.len(),
            whole_chunk_columns,
            page_cut_columns,
            whole_chunk_stripe_end: 0,
            page_cut_groups_decodable: 0,
        });
        self.request_ready_reads()
    }

    /// No fetch follows the ones queued: the requests end with their reads.
    pub(super) fn finish_queuing(&mut self) -> dispatch::UnaryResult<()> {
        self.is_every_fetch_queued = true;
        self.request_ready_reads()
    }

    /// Start the stripes the output is ready for and request the reads they
    /// and the stripes after them need.
    pub(super) fn request_ready_reads(&mut self) -> dispatch::UnaryResult<()> {
        let mut requests = Vec::new();
        if self.follows_output {
            self.advance_stripes(&mut requests);
        } else {
            for fetch in self.fetches.drain(..) {
                for column in fetch
                    .whole_chunk_columns
                    .into_iter()
                    .chain(fetch.page_cut_columns)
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

    fn advance_stripes(&mut self, requests: &mut Vec<QueryRowGroupMetadata>) {
        while self.fetches.front().is_some_and(|fetch| {
            fetch.count_groups_complete_in_whole_chunks() == fetch.count_groups()
                && fetch.count_groups_complete_in_page_cuts() == fetch.count_groups()
        }) {
            self.fetches.pop_front();
        }

        // Where the page-cut columns have got to, in output row groups of
        // the whole compaction.
        let page_cut_position = self
            .fetches
            .iter()
            .find(|fetch| fetch.count_groups_complete_in_page_cuts() < fetch.count_groups())
            .map(|fetch| {
                fetch.order.first_output_group + fetch.count_groups_complete_in_page_cuts()
            });

        let mut started_decoding = false;
        if let Some(index) = self
            .fetches
            .iter()
            .position(|fetch| fetch.count_groups_complete_in_whole_chunks() < fetch.count_groups())
        {
            let fetch = &mut self.fetches[index];
            let group_count = fetch.count_groups();
            // The next stripe starts once every column has been let into
            // this one and the page-cut columns are close enough behind. Its
            // first columns then start while this stripe's last ones finish,
            // so the workers are not left waiting for a stripe to drain.
            if fetch.whole_chunk_columns_admitted == fetch.whole_chunk_columns.len()
                && fetch.whole_chunk_stripe_end < group_count
            {
                let stripe_position = fetch.order.first_output_group + fetch.whole_chunk_stripe_end;
                let most_groups_ahead = OUTPUT_GROUPS_PER_STRIPE * STRIPES_DECODED_AHEAD_OF_PAGES;
                if page_cut_position
                    .is_none_or(|position| stripe_position <= position + most_groups_ahead)
                {
                    fetch.whole_chunk_stripe_end =
                        (fetch.whole_chunk_stripe_end + OUTPUT_GROUPS_PER_STRIPE).min(group_count);
                    fetch.whole_chunk_columns_admitted = 0;
                }
            }

            // Let the next columns into the stripe as the columns still
            // being decoded, for this stripe or the one before, complete.
            let stripe_end = fetch.whole_chunk_stripe_end;
            let decodable_groups = &fetch.order.decodable_groups_by_column;
            let mut leaves_being_decoded: usize = fetch
                .whole_chunk_columns
                .iter()
                .filter(|column| {
                    fetch.count_groups_complete_in(column)
                        < decodable_groups[column.column].load(Ordering::Relaxed)
                })
                .map(|column| column.leaf_count)
                .sum();
            while let Some(column) = fetch
                .whole_chunk_columns
                .get(fetch.whole_chunk_columns_admitted)
            {
                let is_being_decoded = fetch.count_groups_complete_in(column)
                    < decodable_groups[column.column].load(Ordering::Relaxed);
                if leaves_being_decoded > 0
                    && !is_being_decoded
                    && leaves_being_decoded + column.leaf_count > MAX_LEAVES_DECODED_AT_ONCE
                {
                    break;
                }
                if !is_being_decoded {
                    leaves_being_decoded += column.leaf_count;
                }
                decodable_groups[column.column].store(stripe_end, Ordering::Relaxed);
                fetch.whole_chunk_columns_admitted += 1;
                started_decoding = true;
            }

            // The whole-chunk reads of the stripes ahead, which can reach
            // into the fetches after this one.
            let read_position = fetch.order.first_output_group
                + stripe_end
                + OUTPUT_GROUPS_PER_STRIPE * STRIPES_READ_AHEAD;
            for fetch in self.fetches.iter_mut().skip(index) {
                let Some(groups_to_read) =
                    read_position.checked_sub(fetch.order.first_output_group)
                else {
                    break;
                };
                for column in &mut fetch.whole_chunk_columns {
                    while let Some((_, request)) =
                        column.reads.pop_front_if(|(first_output_group, _)| {
                            *first_output_group < groups_to_read
                        })
                    {
                        requests.push(request);
                    }
                }
            }
        }

        if let Some(fetch) = self
            .fetches
            .iter_mut()
            .find(|fetch| fetch.count_groups_complete_in_page_cuts() < fetch.count_groups())
        {
            // The page-cut columns follow the whole-chunk columns, a few
            // output row groups past the ones they are complete for.
            let decodable_groups = fetch.count_groups_complete_in_whole_chunks().min(
                fetch.count_groups_complete_in_page_cuts() + OUTPUT_GROUPS_OF_PAGES_DECODED_AHEAD,
            );
            if decodable_groups > fetch.page_cut_groups_decodable {
                fetch.page_cut_groups_decodable = decodable_groups;
                for column in &fetch.page_cut_columns {
                    fetch.order.decodable_groups_by_column[column.column]
                        .store(decodable_groups, Ordering::Relaxed);
                }
                started_decoding = true;
            }
            let groups_to_read =
                fetch.page_cut_groups_decodable + OUTPUT_GROUPS_OF_PAGES_READ_AHEAD;
            for column in &mut fetch.page_cut_columns {
                while let Some((_, request)) = column
                    .reads
                    .pop_front_if(|(first_output_group, _)| *first_output_group < groups_to_read)
                {
                    requests.push(request);
                }
            }
        }

        // A range cutter holding rows back for a stripe may be asleep.
        if started_decoding {
            crate::types::metadata::note_decode_gate_opened();
            dispatch::waker::waker_set().notify_all();
        }
    }
}
