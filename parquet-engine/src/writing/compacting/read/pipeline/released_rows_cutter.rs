//! Cuts the released rows of a read out of its decompressed pages, for the
//! decoders, once the memory budget has room for them.
//!
//! A scan cuts each row group into ranges of a fixed number of rows as its
//! pages arrive. A compaction knows which rows of each input row group its
//! output takes next, and decoded rows are several times larger than the
//! pages they are decoded from. So a range is cut only of rows the
//! compacter has released (see [`GatedReads`]): from where the last range
//! ended to where the released rows end.
//!
//! # Asking for room
//!
//! A cut is where a read's memory starts to be held: its ranges carry
//! their pages to the decoder, and the decoded values of a string column
//! go on pointing into them. So the cutter asks the memory budget before
//! it cuts, for exactly what the cut will hold:
//!
//! - every block of the pool that a page of the rows lies in and that the
//!   compaction does not pin yet, whole: a block is held for as long as
//!   anything in it is;
//! - the most the rows' decoded values can own, which the compacter gives
//!   back when they arrive: by then the budget counts the blocks they lie
//!   in.
//!
//! It gets all of that or none of it. Without room nothing stays pinned or
//! counted, the rows stay uncut, and the cutter looks again when memory
//! was given back. Rows the compacter has marked as required are cut
//! whatever the budget says: the output cannot go on without them.
//!
//! # Pages that wait
//!
//! Between two cuts of a read, the cutter does not hold its pages. When
//! many files are merged together the next release of a read is long in
//! coming, and the pages held for all of them would be most of what the
//! compaction holds. The cutter keeps the key under which the decompressed
//! cache holds each page, and takes the page back from the cache when rows
//! of it are cut. So the cache decides what happens to the pages in
//! between: it keeps them while nothing else needs their memory, and
//! evicts them when something does. A page the cache evicted is asked for
//! again from the fetchers, by the stretch of its chunk it lies in, and
//! arrives here like any page.
//!
//! A page that arrives is treated the same: the cutter keeps its key and
//! pins it only to cut rows of it. A page the cache does not hold could
//! not be found again, so it is pinned as it arrives, whatever the budget
//! says.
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

use super::counted_page_bytes::CountedPageBytes;
use super::gated_reads::GatedReads;
use crate::reading::CollectedPages;
use crate::types::metadata::{QueryRowGroupMetadata, ReadKey, RowSelection};
use crate::types::page::{DataPage, DecompressedPageType};
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::writing::compacting::read::decoded_size::DecodedSize;
use crate::{DecodeRange, DecompressedPage, ParquetTable, WorkerAllocator};

/// A column read whose pages have started to arrive and that has rows
/// still to cut.
struct OpenColumnRead {
    read_key: ReadKey,
    /// Every row of the read's row group before this one was cut.
    cut_rows_end: u32,
    /// What the decoded values of the read's column own.
    decoded_size: DecodedSize,
}

/// What came of pinning the pages of the rows a cutter is about to cut.
enum PagePins {
    /// Every page is pinned, and the budget counts what the cut holds.
    Pinned,
    /// The budget had no room. Nothing is pinned or counted.
    NoRoom,
    /// The cache holds a page no more, and the page was asked for again.
    /// Nothing is pinned or counted.
    AskedForAgain,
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

/// Cuts a range of rows for the decoders once the rows are released, their
/// pages have arrived, and the memory budget has room for them.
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

    /// Take over the count of `page`, which arrived from the decompressor:
    /// its decompressed size was counted as on its way here, and is not
    /// from here on. A page the decompressed cache does not hold is pinned
    /// now, whatever the memory budget says: it could not be found again.
    ///
    /// Returns the page's buffers. While the caller holds them the cache
    /// keeps the page, so the cut that follows finds it there.
    fn count_arrived_page(&self, page: &mut DecompressedPage) -> Vec<Bytes> {
        let is_in_cache = page.cache_key.is_some();
        let (DecompressedPageType::Dict { data, .. }
        | DecompressedPageType::Data(DataPage { data, .. })) = &mut page.data
        else {
            return Vec::new();
        };
        for buffer in data.iter_mut().filter(|buffer| !buffer.is_empty()) {
            self.memory_budget.subtract(buffer.len());
            if !is_in_cache {
                let pin = self.memory_budget.pin_block_of(buffer);
                *buffer = CountedPageBytes::wrap(std::mem::take(buffer), pin);
            }
        }
        data.clone()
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

    /// Pin the pages of the rows `rows` of `read`, which are cut next: take
    /// them from the decompressed cache, with the blocks they lie in
    /// counted in the memory budget for as long as something holds them,
    /// and count the most the rows' decoded values can own.
    ///
    /// Unless the rows are required, the budget is asked for all of that
    /// first, and gives all of it or none (see the module). A page the
    /// cache holds no more is asked for again, and arrives like any page:
    /// its compressed size is counted as held from here on, as a chunk's
    /// is when it is requested. Whenever a page is missing, for want of
    /// room or of its bytes, nothing stays pinned or counted.
    fn pin_pages_of(&mut self, read: usize, rows: &Range<u32>) -> UnaryResult<PagePins> {
        let open_read = &self.open_column_reads[&read];
        let decoded_bytes = open_read.decoded_size.count_bytes_of_rows(rows);
        let is_required = self.gated_reads.is_row_required(read, rows.start);
        let memory_budget = &self.memory_budget;
        if is_required {
            memory_budget.add(decoded_bytes);
        } else {
            self.gated_reads.record_cutter_asking_for_room();
            if !memory_budget.try_add(decoded_bytes) {
                return Ok(PagePins::NoRoom);
            }
        }
        let pages = self.collected_pages.pages_of(open_read.read_key);
        // A page that has just arrived is taken from the cache like the
        // others, so that every page is pinned in one way.
        pages.unpin_pages_of_sent_rows();
        let mut has_room = true;
        let is_every_page_pinned = pages.take_back_page_bytes(rows, |cache_key| {
            if !has_room {
                return None;
            }
            let page = memory_ctx().page_caches().decompressed.get(cache_key)?;
            let mut counted_buffers = Vec::with_capacity(page.data.len());
            for buffer in page.data {
                if buffer.is_empty() {
                    counted_buffers.push(buffer);
                    continue;
                }
                let pin = match is_required {
                    true => Some(memory_budget.pin_block_of(&buffer)),
                    false => memory_budget.try_pin_block_of(&buffer),
                };
                let Some(pin) = pin else {
                    has_room = false;
                    return None;
                };
                counted_buffers.push(CountedPageBytes::wrap(buffer, pin));
            }
            Some(counted_buffers)
        });
        if is_every_page_pinned {
            return Ok(PagePins::Pinned);
        }
        pages.unpin_pages_of_sent_rows();
        memory_budget.subtract(decoded_bytes);
        if !has_room {
            return Ok(PagePins::NoRoom);
        }
        let (row_group, column) = self.gated_reads.find_row_group_and_column(read);
        for page_stretch in pages.list_stretches_to_ask_for(rows, self.worker) {
            self.memory_budget.add(page_stretch.len);
            let selection = RowSelection::PageStretch(Arc::new(page_stretch));
            let page_request =
                QueryRowGroupMetadata::new_of_column(&self.table, row_group, column, selection);
            self.page_request_sender.send(page_request)?;
        }
        Ok(PagePins::AskedForAgain)
    }

    /// Cut `rows` of `read`, whose pages are pinned, into ranges and send
    /// them to the decoders. The compacter is told how far the read is cut.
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
        self.gated_reads.record_rows_cut(read, rows.end);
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
    /// pages have arrived, and send them to the decoders, if the memory
    /// budget has room for them or they are required. Returns whether any
    /// range was cut.
    ///
    /// The read's pages are pinned for the cut, and only the ranges cut of
    /// them hold them once it is done. Nothing is cut while a page that
    /// the cache holds no more is on its way again. A read that is cut
    /// through is closed.
    fn cut_released_rows(
        &mut self,
        read: usize,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        let rows = self.find_rows_to_cut(read);
        if rows.is_empty() {
            return Ok(false);
        }
        let PagePins::Pinned = self.pin_pages_of(read, &rows)? else {
            return Ok(false);
        };
        self.send_ranges_of(read, rows.clone(), sender)?;
        let pages = self
            .collected_pages
            .pages_of(self.open_column_reads[&read].read_key);
        if rows.end == pages.metadata().num_rows() as u32 {
            self.close_read(read);
        } else {
            pages.unpin_pages_of_sent_rows();
        }
        Ok(true)
    }

    /// If the compacter has released or required rows, or memory was given
    /// back, since the cutter last looked at its reads, cut what can be cut
    /// of each of them. Returns whether any range was cut.
    ///
    /// The compacter wakes the waiting workers then, which takes their
    /// registrations away. So a cutter whose worker is still registered
    /// has nothing new to find. One that is not registers again before it
    /// looks, so that a change it does not see yet wakes it.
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
    /// if they are released and the memory budget has room for them. A
    /// page that is not cut of now is not held: the cache keeps it.
    ///
    /// While the worker is registered as waiting, nothing has changed
    /// since the cutter last looked at its reads, so only the read of this
    /// page can have rows to cut. Otherwise the cutter registers and looks
    /// at every read: the compacter may have released rows of any of them.
    fn consume(
        &mut self,
        mut page: DecompressedPage,
        sender: &mut dyn Sender<DecodeRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let read = self
            .gated_reads
            .find_read_index(&page.query_row_group_metadata);
        let arrived_buffers = self.count_arrived_page(&mut page);
        let Some(read_key) = self.collected_pages.collect_page(page)? else {
            return Ok(());
        };
        if !self.open_column_reads.contains_key(&read) {
            let metadata = self.collected_pages.pages_of(read_key).metadata();
            let column = read_key
                .column
                .expect("every read of a compaction names its column");
            let field = &metadata.get_metadata().schema.fields()[column];
            let open_read = OpenColumnRead {
                read_key,
                cut_rows_end: 0,
                decoded_size: DecodedSize::compute_for_field(field)?,
            };
            self.open_column_reads.insert(read, open_read);
        }
        if self.gated_reads.waiting_cutters.is_registered(self.worker) {
            self.cut_released_rows(read, sender)?;
        } else {
            self.cut_newly_released_rows(sender)?;
        }
        if self.open_column_reads.contains_key(&read) {
            self.collected_pages
                .pages_of(read_key)
                .unpin_pages_of_sent_rows();
        }
        drop(arrived_buffers);
        Ok(())
    }

    /// Cut the rows that can be cut since the cutter last looked.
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
