//! Cuts the released rows of a read out of its decompressed pages, for the
//! decoders.
//!
//! A scan cuts each row group into ranges of a fixed number of rows as its
//! pages arrive. A compaction knows which rows of each input row group its
//! output takes next, and decoded rows are several times larger than the
//! pages they are decoded from. So a range is cut only of rows the
//! compacter has released (see [`GatedReads`]): from where the last range
//! ended to where the released rows end.
//!
//! Between two releases of a read, the cutter does not hold the pages that
//! still have rows to cut. When many files are merged together the next
//! release of a read is long in coming, and the pages held for all of them
//! would be most of what the compaction holds. The cutter keeps the key
//! under which the decompressed cache holds each page, and takes the page
//! back from the cache when rows of it are released. So the cache decides
//! what happens to the pages in between: it keeps them while nothing else
//! needs their memory, and evicts them when something does. A page the
//! cache evicted is asked for again from the fetchers, by the stretch of
//! its chunk it lies in, and arrives here like any page.
//!
//! A dictionary of strings is places in the bytes of its page, and a read
//! needs it for as long as it has rows to cut. The cutter keeps those
//! places and not the bytes: it takes the page back from the cache with
//! the read's data pages. The places stay right while the page comes back
//! cut into buffers as it was. A page that comes back cut otherwise, or
//! that the cache evicted, is asked for again, and the dictionary is built
//! of it anew.
//!
//! What the compaction is finished with does not stay in the caches
//! either: its input files are deleted when it is done, and bytes left at
//! rest would take the place of bytes some query still wants. When the
//! last row of a page is cut, the cutter drops the page from the
//! decompressed cache, and its chunk's bytes up to the page's end from the
//! compressed cache. That cache keeps bytes in stretches that do not end
//! where pages and chunks do, so what such a drop leaves goes when the
//! last column of the row group is cut through.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use dispatch::memory::memory_ctx;
use dispatch::{BuildContext, Built, BuiltUnary, Sender, Unary, UnaryFactory};
use dispatch::{OperatorIO, SharedWorkQueueSender, UnaryResult, WorkStatus};

use super::gated_reads::GatedReads;
use super::page_memory_counter::CountedPageBytes;
use crate::reading::CollectedPages;
use crate::types::metadata::{QueryRowGroupMetadata, ReadKey, RowSelection};
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::{DecodeRange, DecompressedPage, ParquetTable, WorkerAllocator};

/// A column read whose pages have started to arrive and that has rows
/// still to cut.
struct OpenColumnRead {
    read_key: ReadKey,
    /// Every row of the read's row group before this one was cut.
    cut_rows_end: u32,
}

/// Builds the [`ReleasedRowsCutter`] of one worker.
pub(crate) struct ReleasedRowsCutterFactory {
    /// The table whose files are read.
    table: Arc<ParquetTable>,
    gated_reads: Arc<GatedReads>,
    memory_budget: Arc<MemoryBudget>,
    /// Puts a request into the queue every worker's fetcher takes from.
    page_request_sender: SharedWorkQueueSender<QueryRowGroupMetadata>,
    /// The worker the cutter runs on.
    worker: usize,
    /// The worker's allocator for the dictionaries built of its reads,
    /// those that copy their entries.
    allocator: Arc<WorkerAllocator>,
}

impl ReleasedRowsCutterFactory {
    /// One factory per worker, each with the worker's allocator of
    /// `allocators` and its sender of `page_request_senders` into the
    /// queue the fetchers take their requests from.
    pub(crate) fn create_for_workers(
        table: &Arc<ParquetTable>,
        gated_reads: &Arc<GatedReads>,
        memory_budget: &Arc<MemoryBudget>,
        allocators: Vec<Arc<WorkerAllocator>>,
        page_request_senders: Vec<SharedWorkQueueSender<QueryRowGroupMetadata>>,
    ) -> Vec<Self> {
        allocators
            .into_iter()
            .zip(page_request_senders)
            .enumerate()
            .map(|(worker, (allocator, page_request_sender))| Self {
                table: table.clone(),
                gated_reads: gated_reads.clone(),
                memory_budget: memory_budget.clone(),
                page_request_sender,
                worker,
                allocator,
            })
            .collect()
    }
}

impl UnaryFactory<DecompressedPage, DecodeRange> for ReleasedRowsCutterFactory {
    type Unary = ReleasedRowsCutter;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(ReleasedRowsCutter {
            table: self.table,
            gated_reads: self.gated_reads,
            memory_budget: self.memory_budget,
            page_request_sender: self.page_request_sender,
            worker: self.worker,
            collected_pages: CollectedPages::for_column_reads(self.allocator),
            open_column_reads: HashMap::new(),
        })
    }
}

/// Cuts a range of rows for the decoders once the rows are released and
/// their pages have arrived.
///
/// Every worker has one, for the reads that worker fetched.
pub(crate) struct ReleasedRowsCutter {
    /// The table whose files are read.
    table: Arc<ParquetTable>,
    gated_reads: Arc<GatedReads>,
    memory_budget: Arc<MemoryBudget>,
    /// Puts a request for pages to read again into the queue every
    /// worker's fetcher takes from.
    page_request_sender: SharedWorkQueueSender<QueryRowGroupMetadata>,
    /// The worker the cutter runs on.
    worker: usize,
    /// The pages of each read as they arrive, and the reads' dictionaries.
    collected_pages: CollectedPages,
    /// The reads that have rows still to cut, by the number of the read.
    open_column_reads: HashMap<usize, OpenColumnRead>,
}

impl ReleasedRowsCutter {
    /// Drop from the compressed cache the bytes of the file of the row
    /// group of `metadata` up to the row group's end. Every column of the
    /// row group is cut through, and so is every row group before it:
    /// a file's rows are read in file order.
    fn drop_row_group_from_compressed_cache(metadata: &QueryRowGroupMetadata) {
        let row_group = metadata.get_metadata();
        let chunks = row_group.columns.iter().filter(|chunk| !chunk.absent);
        let chunk_ends = chunks.map(|chunk| {
            let chunk_start = chunk
                .dictionary_page_offset
                .unwrap_or(chunk.data_page_offset);
            (chunk_start + chunk.total_compressed_size) as usize
        });
        if let Some(row_group_end) = chunk_ends.max() {
            let compressed_cache = &memory_ctx().page_caches().compressed;
            compressed_cache.drop_file_range(&row_group.open_file, 0, row_group_end);
        }
    }

    /// The rows of `read` to cut now: from where its last range ended to
    /// where its released rows end. While the pages of those rows are
    /// still arriving, it is as many whole ranges of them (see
    /// [`GatedReads::find_range_rows`]) as have all their pages. So a long
    /// release is decoded as its pages arrive. And the rows of a sort
    /// column, which are released a range at a time, are cut at the same
    /// rows in every sort column of a file, in whatever order their pages
    /// and releases arrive: the merge compares the keys of the same rows.
    fn find_rows_to_cut(&mut self, read: usize) -> Range<u32> {
        let open_read = &self.open_column_reads[&read];
        let cut_rows_end = open_read.cut_rows_end;
        let released_rows_end = self.gated_reads.find_released_rows_end(read);
        let pages = self.collected_pages.pages_of(open_read.read_key);
        let ready_rows_end = pages.count_ready_rows();
        if released_rows_end <= ready_rows_end {
            return cut_rows_end..released_rows_end.max(cut_rows_end);
        }
        let range_rows = self.gated_reads.find_range_rows(read);
        let ready_ranges = ready_rows_end.saturating_sub(cut_rows_end) / range_rows;
        cut_rows_end..cut_rows_end + ready_ranges * range_rows
    }

    /// Pin the pages of `read` that were unpinned after its last cut: take
    /// them back from the decompressed cache, with the blocks they lie in
    /// counted in the memory budget while something holds them. Returns
    /// whether every page is pinned.
    ///
    /// A page the cache holds no more is asked for again, and arrives like
    /// any page: its compressed size is counted as held from here on, as a
    /// chunk's is when it is requested.
    fn pin_pages_of(&mut self, read: usize) -> UnaryResult<bool> {
        let read_key = self.open_column_reads[&read].read_key;
        let pages = self.collected_pages.pages_of(read_key);
        let memory_budget = &self.memory_budget;
        let is_every_page_pinned = pages.take_back_page_bytes(|cache_key| {
            let page = memory_ctx().page_caches().decompressed.get(cache_key)?;
            let count_buffer = |buffer: Bytes| match buffer.is_empty() {
                true => buffer,
                false => {
                    let pin = memory_budget.pin_block_of(&buffer);
                    CountedPageBytes::wrap(buffer, pin)
                }
            };
            Some(page.data.into_iter().map(count_buffer).collect())
        });
        if is_every_page_pinned {
            return Ok(true);
        }
        let (row_group, column) = self.gated_reads.find_row_group_and_column(read);
        for page_stretch in pages.list_stretches_to_ask_for(self.worker) {
            self.memory_budget.add(page_stretch.len);
            let selection = RowSelection::PageStretch(Arc::new(page_stretch));
            let page_request =
                QueryRowGroupMetadata::new_of_column(&self.table, row_group, column, selection);
            self.page_request_sender.send(page_request)?;
        }
        Ok(false)
    }

    /// Cut `rows` of `read`, whose pages are pinned, into ranges and send
    /// them to the decoders.
    ///
    /// A page whose last row is cut is dropped from the decompressed
    /// cache, and its chunk's bytes up to its end from the compressed
    /// cache: the chunk's pages are cut through in file order.
    fn send_ranges_of(
        &mut self,
        read: usize,
        rows: Range<u32>,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<()> {
        let range_rows = self.gated_reads.find_range_rows(read);
        let open_read = self.open_column_reads.get_mut(&read);
        let open_read = open_read.expect("ranges are sent of an open read");
        let pages = self.collected_pages.pages_of(open_read.read_key);
        let mut finished_pages = Vec::new();
        for range_start in rows.clone().step_by(range_rows as usize) {
            let range = range_start..(range_start + range_rows).min(rows.end);
            sender.send(pages.cut_rows(range, Some(&mut finished_pages)))?;
        }
        open_read.cut_rows_end = rows.end;
        let page_caches = memory_ctx().page_caches();
        for (column, cache_key) in &finished_pages {
            page_caches.decompressed.drop_entry(cache_key);
            page_caches.compressed.drop_file_range(
                &cache_key.file,
                pages.find_chunk_start(*column),
                cache_key.offset + cache_key.span,
            );
        }
        Ok(())
    }

    /// Forget `read`, whose every row is cut. When it was the last read of
    /// its row group to be cut through, all of the row group's bytes are
    /// dropped from the compressed cache.
    fn close_read(&mut self, read: usize) {
        let open_read = self.open_column_reads.remove(&read);
        let read_key = open_read.expect("an open read is closed").read_key;
        let metadata = self.collected_pages.pages_of(read_key).metadata().clone();
        self.collected_pages.close(read_key);
        if self.gated_reads.record_read_cut(read) {
            Self::drop_row_group_from_compressed_cache(&metadata);
        }
    }

    /// Cut the rows of `read`, an open read, that are released and whose
    /// pages have arrived, and send them to the decoders. Returns whether
    /// any range was cut.
    ///
    /// The read's pages are pinned for the cut. Nothing is cut while a
    /// page that the cache holds no more is on its way again. A read that
    /// is cut through is closed, and one whose every released row is cut
    /// has its pages unpinned until more rows are released.
    fn cut_released_rows(
        &mut self,
        read: usize,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        let rows = self.find_rows_to_cut(read);
        if rows.is_empty() || !self.pin_pages_of(read)? {
            return Ok(false);
        }
        self.send_ranges_of(read, rows.clone(), sender)?;
        let pages = self
            .collected_pages
            .pages_of(self.open_column_reads[&read].read_key);
        if rows.end == pages.metadata().num_rows() as u32 {
            self.close_read(read);
        } else if rows.end == self.gated_reads.find_released_rows_end(read) {
            pages.unpin_pages_of_sent_rows();
        }
        Ok(true)
    }

    /// If the compacter has released rows since the cutter last looked at
    /// its reads, cut the released rows of each of them. Returns whether
    /// any range was cut.
    ///
    /// The compacter wakes the waiting workers after it releases rows,
    /// which takes their registrations away. So a cutter whose worker is
    /// still registered has nothing new to find. One that is not registers
    /// again before it looks, so that a release it does not see yet wakes
    /// it.
    fn cut_newly_released_rows(
        &mut self,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        let waiting_cutters = &self.gated_reads.waiting_cutters;
        if self.open_column_reads.is_empty() || waiting_cutters.is_registered(self.worker) {
            return Ok(false);
        }
        waiting_cutters.register(self.worker);
        let reads: Vec<usize> = self.open_column_reads.keys().copied().collect();
        let mut has_cut = false;
        for read in reads {
            has_cut |= self.cut_released_rows(read, sender)?;
        }
        Ok(has_cut)
    }
}

impl Unary<DecompressedPage, DecodeRange> for ReleasedRowsCutter {
    /// Take a page that was decompressed, and cut the rows it makes ready
    /// if they are released.
    ///
    /// While the worker is registered as waiting, no row was released
    /// since the cutter last looked at its reads, so only the read of this
    /// page can have rows to cut. Otherwise the cutter registers and looks
    /// at every read: the compacter may have released rows of any of them.
    fn consume(
        &mut self,
        page: DecompressedPage,
        sender: &mut dyn Sender<DecodeRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let read = self
            .gated_reads
            .find_read_index(&page.query_row_group_metadata);
        let Some(read_key) = self.collected_pages.collect_page(page)? else {
            return Ok(());
        };
        self.open_column_reads
            .entry(read)
            .or_insert(OpenColumnRead {
                read_key,
                cut_rows_end: 0,
            });
        if self.gated_reads.waiting_cutters.is_registered(self.worker) {
            self.cut_released_rows(read, sender)?;
        } else {
            self.cut_newly_released_rows(sender)?;
        }
        Ok(())
    }

    /// Cut the rows that have been released since.
    fn run(
        &mut self,
        sender: &mut dyn Sender<DecodeRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        Ok(if self.cut_newly_released_rows(sender)? {
            WorkStatus::Ran
        } else {
            WorkStatus::Pending
        })
    }

    /// The cutter is finished once every read it collected pages of is
    /// closed.
    fn finish(&mut self, _sender: &mut dyn Sender<DecodeRange>) -> UnaryResult<bool> {
        Ok(!self.collected_pages.has_open_reads())
    }

    /// Rows that are not cut are still to go on.
    fn has_pending_work(&self) -> bool {
        !self.open_column_reads.is_empty()
    }
}
