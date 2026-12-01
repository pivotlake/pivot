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
//! counted, the rows stay uncut, and the read waits in line for room. When
//! memory was given back, the reads in that line are tried from the first
//! that was refused, and no further than the first that is refused again:
//! rows are released in the order the output takes them, so the rows it
//! takes first get the room first. Rows the compacter has marked as
//! required are cut whatever the budget says: the output cannot go on
//! without them.
//!
//! # One cutter
//!
//! Every page reaches the cutter of the compaction worker, which the
//! compacter tells of each read it releases rows of. That worker takes no
//! long work, so released rows whose pages are there are cut at once, and
//! do not wait for a worker that is in the middle of encoding a leaf.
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

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::sync::mpsc;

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
use crate::writing::compacting::worker_roles::WorkerRoles;
use crate::{DecodeRange, DecompressedPage, ParquetTable, WorkerAllocator};

/// A column read whose pages have started to arrive and that has rows
/// still to cut.
struct OpenColumnRead {
    read_key: ReadKey,
    /// Every row of the read's row group before this one was cut.
    cut_rows_end: u32,
    /// What the decoded values of the read's column own.
    decoded_size: DecodedSize,
    /// Whether the read is in the line of reads that wait for room.
    waits_for_room: bool,
}

/// What came of cutting the released rows of a read.
enum CutOutcome {
    /// A range was cut and sent to the decoders.
    Cut,
    /// No row is released and uncut, or the pages of those rows are still
    /// on their way.
    NothingToCut,
    /// The memory budget had no room for the rows.
    NoRoom,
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
    /// Says which worker decodes the ranges of a read.
    worker_roles: Arc<WorkerRoles>,
    /// The number of each read that rows were released of or became
    /// required of, as the compacter moves those marks.
    released_reads: mpsc::Receiver<usize>,
    /// The worker's allocator for the dictionaries built of its reads,
    /// those that copy their entries.
    allocator: Arc<WorkerAllocator>,
}

impl ReleasedRowsCutterFactory {
    /// One factory per worker, each with the worker's allocator of
    /// `allocators` and its sender of `page_request_senders` into the
    /// queue the fetchers take their requests from. The cutter of the
    /// compaction worker of `worker_roles` is told of the releases through
    /// `released_reads`. No page and no release reaches another worker's.
    pub(crate) fn create_for_workers(
        table: &Arc<ParquetTable>,
        gated_reads: &Arc<GatedReads>,
        memory_budget: &Arc<MemoryBudget>,
        allocators: Vec<Arc<WorkerAllocator>>,
        page_request_senders: Vec<SharedWorkQueueSender<QueryRowGroupMetadata>>,
        released_reads: mpsc::Receiver<usize>,
        worker_roles: &Arc<WorkerRoles>,
    ) -> Vec<Self> {
        let mut released_reads = Some(released_reads);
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
                worker_roles: worker_roles.clone(),
                released_reads: match worker == worker_roles.compaction_worker {
                    true => released_reads
                        .take()
                        .expect("one worker is the compaction worker"),
                    false => mpsc::channel().1,
                },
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
            worker_roles: self.worker_roles,
            released_reads: self.released_reads,
            collected_pages: CollectedPages::for_column_reads(self.allocator),
            open_column_reads: HashMap::new(),
            reads_waiting_for_room: VecDeque::new(),
        })
    }
}

/// Cuts a range of rows for the decoders once the rows are released, their
/// pages have arrived, and the memory budget has room for them.
///
/// Every worker has one, and every page is sent to the compaction
/// worker's.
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
    /// Says which worker decodes the ranges of a read.
    worker_roles: Arc<WorkerRoles>,
    /// The number of each read that rows were released of or became
    /// required of, as the compacter moves those marks.
    released_reads: mpsc::Receiver<usize>,
    /// The pages of each read as they arrive, and the reads' dictionaries.
    collected_pages: CollectedPages,
    /// The reads that have rows still to cut, by the number of the read.
    open_column_reads: HashMap<usize, OpenColumnRead>,
    /// The reads whose released rows the memory budget had no room for,
    /// the one refused first in front.
    reads_waiting_for_room: VecDeque<usize>,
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
        } else if !memory_budget.try_add(decoded_bytes) {
            return Ok(PagePins::NoRoom);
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
    /// them to the read's decode worker. The compacter is told how far the
    /// read is cut.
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
        let decode_worker = self.worker_roles.find_decode_worker_of(read);
        for range_start in rows.clone().step_by(range_rows as usize) {
            let range = range_start..(range_start + range_rows).min(rows.end);
            let mut decode_range = pages.cut_rows(range, Some(&mut finished_pages));
            decode_range.route_to_worker(decode_worker);
            sender.send(decode_range)?;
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
    /// budget has room for them or they are required.
    ///
    /// The read's pages are pinned for the cut, and only the ranges cut of
    /// them hold them once it is done. Nothing is cut while a page that
    /// the cache holds no more is on its way again. A read that is cut
    /// through is closed.
    fn cut_released_rows(
        &mut self,
        read: usize,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<CutOutcome> {
        let rows = self.find_rows_to_cut(read);
        if rows.is_empty() {
            return Ok(CutOutcome::NothingToCut);
        }
        match self.pin_pages_of(read, &rows)? {
            PagePins::Pinned => {}
            PagePins::NoRoom => return Ok(CutOutcome::NoRoom),
            PagePins::AskedForAgain => return Ok(CutOutcome::NothingToCut),
        }
        self.send_ranges_of(read, rows.clone(), sender)?;
        let pages = self
            .collected_pages
            .pages_of(self.open_column_reads[&read].read_key);
        if rows.end == pages.metadata().num_rows() as u32 {
            self.close_read(read);
        } else {
            pages.unpin_pages_of_sent_rows();
        }
        Ok(CutOutcome::Cut)
    }

    /// Cut the released rows of `read`, if it is open, as
    /// [`cut_released_rows`](Self::cut_released_rows) does. A read the
    /// memory budget has no room for joins the line of reads that wait for
    /// room. Returns whether any range was cut.
    fn cut_released_rows_or_wait_for_room(
        &mut self,
        read: usize,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        if !self.open_column_reads.contains_key(&read) {
            return Ok(false);
        }
        let outcome = self.cut_released_rows(read, sender)?;
        if let CutOutcome::NoRoom = outcome {
            let open_read = self.open_column_reads.get_mut(&read);
            let open_read = open_read.expect("a read that was refused room is open");
            if !std::mem::replace(&mut open_read.waits_for_room, true) {
                self.reads_waiting_for_room.push_back(read);
            }
        }
        Ok(matches!(outcome, CutOutcome::Cut))
    }

    /// Cut the released rows of the reads that wait for room, from the
    /// one refused first, while the memory budget is within its limit and
    /// until one is refused again. Returns whether any range was cut.
    ///
    /// A read in the line may have been cut since, as its rows became
    /// required, or closed. It then leaves the line with nothing to cut.
    fn cut_rows_that_waited_for_room(
        &mut self,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        let mut has_cut = false;
        while self.memory_budget.has_room_for(0)
            && let Some(&read) = self.reads_waiting_for_room.front()
        {
            if self.open_column_reads.contains_key(&read) {
                match self.cut_released_rows(read, sender)? {
                    CutOutcome::NoRoom => break,
                    CutOutcome::Cut => has_cut = true,
                    CutOutcome::NothingToCut => {}
                }
            }
            self.reads_waiting_for_room.pop_front();
            if let Some(open_read) = self.open_column_reads.get_mut(&read) {
                open_read.waits_for_room = false;
            }
        }
        Ok(has_cut)
    }

    /// Cut the rows of the reads the compacter has released or required
    /// rows of since the cutter last looked, and then the rows that waited
    /// for room, if memory was given back. Returns whether any range was
    /// cut.
    fn cut_rows_of_released_reads(
        &mut self,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> UnaryResult<bool> {
        let mut has_cut = false;
        while let Ok(read) = self.released_reads.try_recv() {
            has_cut |= self.cut_released_rows_or_wait_for_room(read, sender)?;
        }
        has_cut |= self.cut_rows_that_waited_for_room(sender)?;
        Ok(has_cut)
    }
}

impl Unary<DecompressedPage, DecodeRange> for ReleasedRowsCutter {
    /// Take a page that was decompressed, and cut the rows it makes ready
    /// if they are released and the memory budget has room for them. A
    /// page that is not cut of now is not held: the cache keeps it.
    ///
    /// The cutter looks at what the compacter has told it first: a turn
    /// brings it a page or calls [`run`](Self::run), not both, and pages
    /// arrive all the time.
    fn consume(
        &mut self,
        mut page: DecompressedPage,
        sender: &mut dyn Sender<DecodeRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.cut_rows_of_released_reads(sender)?;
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
                waits_for_room: false,
            };
            self.open_column_reads.insert(read, open_read);
        }
        self.cut_released_rows_or_wait_for_room(read, sender)?;
        if self.open_column_reads.contains_key(&read) {
            self.collected_pages
                .pages_of(read_key)
                .unpin_pages_of_sent_rows();
        }
        drop(arrived_buffers);
        Ok(())
    }

    /// Cut the rows of the reads the compacter has released or required
    /// rows of since the last turn, and then the rows that waited for
    /// room, if memory was given back.
    fn run(
        &mut self,
        sender: &mut dyn Sender<DecodeRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        Ok(match self.cut_rows_of_released_reads(sender)? {
            true => WorkStatus::Ran,
            false => WorkStatus::Pending,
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
