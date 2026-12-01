//! Lets a fetched page through to be decompressed once the compacter
//! releases its rows, and lets go of it until then.
//!
//! A column chunk is fetched whole, but the merge only needs the next rows
//! of each input row group. A page whose rows are not released does not go
//! on: decompressed, it is several times larger than compressed. Nor is it
//! held here: when many files are merged together, the pages that wait for
//! their rows would be most of what the compaction holds. The gate lets go
//! of the page's bytes and keeps where the page lies in its file. The cache
//! the bytes are in keeps them while nothing else needs their memory, and
//! evicts them when something does.
//!
//! When a row of such a page is released (see [`GatedReads`]), the gate
//! asks the fetchers for the page again, by the stretch of its chunk it
//! lies in. The page then arrives here released, from the cache or from the
//! file, and goes on.
//!
//! Every page reaches the gate of the compaction worker, which the
//! compacter tells of each release. That worker takes no long work, so a
//! released page is asked for at once.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;
use std::sync::mpsc;

use dispatch::{BuildContext, Built, BuiltUnary, Sender, Unary, UnaryFactory, UnaryResult};
use dispatch::{OperatorIO, SharedWorkQueueSender, WorkStatus};

use super::counted_page_bytes::CountedPageBytes;
use super::gated_reads::GatedReads;
use crate::types::metadata::{PageStretch, QueryRowGroupMetadata, RowSelection};
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::{CompressedPage, ParquetTable};

/// A page whose rows are not released, and whose bytes the gate let go of:
/// what asks for it again. Pages are ordered so that the one whose first
/// row comes first in its row group is the greatest: it is the next one to
/// be released.
struct WaitingPage {
    /// The stretch of its chunk the page is.
    page_stretch: PageStretch,
}

impl PartialEq for WaitingPage {
    fn eq(&self, other: &Self) -> bool {
        self.page_stretch.first_row == other.page_stretch.first_row
    }
}

impl Eq for WaitingPage {}

impl PartialOrd for WaitingPage {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for WaitingPage {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .page_stretch
            .first_row
            .cmp(&self.page_stretch.first_row)
    }
}

/// Passes a page on to be decompressed if one of its rows is released.
/// Otherwise it lets go of the page, and asks for it again once one is.
///
/// Every worker has one, and every page is sent to the compaction
/// worker's. It passes pages on to the queue every worker decompresses
/// from.
pub(crate) struct DecompressGate {
    /// The table whose files are read.
    table: Arc<ParquetTable>,
    gated_reads: Arc<GatedReads>,
    memory_budget: Arc<MemoryBudget>,
    /// Puts a request for a page to read again into the queue every
    /// worker's fetcher takes from.
    page_request_sender: SharedWorkQueueSender<QueryRowGroupMetadata>,
    /// The number of each read that rows were released of, as the
    /// compacter releases them.
    released_reads: mpsc::Receiver<usize>,
    /// The pages that wait for their rows to be released, by the number of
    /// their read.
    waiting_pages: HashMap<usize, BinaryHeap<WaitingPage>>,
}

impl DecompressGate {
    /// One gate per worker, each with its sender of `page_request_senders`
    /// into the queue the fetchers take their requests from. The gate of
    /// `compaction_worker` is told of the releases through
    /// `released_reads`. No page and no release reaches another worker's.
    pub(crate) fn create_for_workers(
        table: &Arc<ParquetTable>,
        gated_reads: &Arc<GatedReads>,
        memory_budget: &Arc<MemoryBudget>,
        page_request_senders: Vec<SharedWorkQueueSender<QueryRowGroupMetadata>>,
        released_reads: mpsc::Receiver<usize>,
        compaction_worker: usize,
    ) -> Vec<Self> {
        let mut released_reads = Some(released_reads);
        page_request_senders
            .into_iter()
            .enumerate()
            .map(|(worker, page_request_sender)| Self {
                table: table.clone(),
                gated_reads: gated_reads.clone(),
                memory_budget: memory_budget.clone(),
                page_request_sender,
                released_reads: match worker == compaction_worker {
                    true => released_reads
                        .take()
                        .expect("one worker is the compaction worker"),
                    false => mpsc::channel().1,
                },
                waiting_pages: HashMap::new(),
            })
            .collect()
    }

    /// Send `page` on to be decompressed. The memory budget counts it as
    /// decompressed from here on, in place of its compressed size, until it
    /// arrives at its
    /// [`ReleasedRowsCutter`](super::released_rows_cutter::ReleasedRowsCutter).
    /// Its compressed bytes hold the blocks of the pool they lie in until
    /// the page is decompressed, and a block is held whole however little
    /// of it the page is: the budget counts those blocks for as long.
    /// The compacter is told that the page no longer waits, which makes
    /// room for another chunk to be fetched ahead, unless it was told when
    /// the page was asked for again.
    fn pass_page_on(
        &self,
        mut page: CompressedPage,
        sender: &mut dyn Sender<CompressedPage>,
    ) -> UnaryResult<()> {
        self.memory_budget
            .add(page.header.uncompressed_page_size as usize);
        self.memory_budget.subtract(page.span);
        for buffer in page.data.iter_mut().filter(|buffer| !buffer.is_empty()) {
            let pin = self.memory_budget.pin_block_of(buffer);
            *buffer = CountedPageBytes::wrap(std::mem::take(buffer), pin);
        }
        if !matches!(page.row_group.selection(), RowSelection::PageStretch(_)) {
            self.gated_reads.record_page_let_through(page.span);
        }
        sender.send(page)?;
        Ok(())
    }

    /// Let go of the bytes of `page`, whose rows are not released, and keep
    /// what asks for the page again. Its compressed size is no longer
    /// counted as held.
    fn let_go_of_page(&mut self, read: usize, page: CompressedPage) {
        self.memory_budget.subtract(page.span);
        let page_stretch = PageStretch {
            leaf: page.column_idx,
            file_offset: page.file_offset,
            len: page.span,
            first_page_idx: page.page_idx,
            first_row: page.first_row,
            worker: page.worker_id,
        };
        self.waiting_pages
            .entry(read)
            .or_default()
            .push(WaitingPage { page_stretch });
    }

    /// Ask the fetchers for `page`, a page of `read`, again, now that a row
    /// of it is released. Its compressed size is counted as held again, as
    /// a chunk's is when it is requested, and the compacter is told that
    /// the page no longer waits.
    fn ask_for_page_again(&mut self, read: usize, page: WaitingPage) -> UnaryResult<()> {
        self.memory_budget.add(page.page_stretch.len);
        self.gated_reads
            .record_page_let_through(page.page_stretch.len);
        let (row_group, column) = self.gated_reads.find_row_group_and_column(read);
        let page_request = QueryRowGroupMetadata::new_of_column(
            &self.table,
            row_group,
            column,
            RowSelection::PageStretch(Arc::new(page.page_stretch)),
        );
        self.page_request_sender.send(page_request)?;
        Ok(())
    }

    /// Ask again for the waiting pages of `read` whose first row is
    /// released. Returns whether any page was asked for.
    fn ask_for_released_pages_of(&mut self, read: usize) -> UnaryResult<bool> {
        let Some(pages) = self.waiting_pages.get_mut(&read) else {
            return Ok(false);
        };
        let gated_reads = &self.gated_reads;
        let is_released =
            |page: &WaitingPage| gated_reads.is_row_released(read, page.page_stretch.first_row);
        let mut released_pages = Vec::new();
        while pages.peek().is_some_and(is_released) {
            released_pages.extend(pages.pop());
        }
        if pages.is_empty() {
            self.waiting_pages.remove(&read);
        }
        let has_released_pages = !released_pages.is_empty();
        for page in released_pages {
            self.ask_for_page_again(read, page)?;
        }
        Ok(has_released_pages)
    }

    /// Ask again for the waiting pages of the reads the compacter has
    /// released rows of since the gate last looked, those whose first row
    /// is now released. Returns whether any page was asked for.
    fn ask_for_pages_of_released_reads(&mut self) -> UnaryResult<bool> {
        let mut has_asked_for_pages = false;
        while let Ok(read) = self.released_reads.try_recv() {
            has_asked_for_pages |= self.ask_for_released_pages_of(read)?;
        }
        Ok(has_asked_for_pages)
    }
}

impl UnaryFactory<CompressedPage, CompressedPage> for DecompressGate {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<CompressedPage, CompressedPage> for DecompressGate {
    /// Take a page that was fetched. A page whose first row is released
    /// goes straight on, and one that is not is let go of. A dictionary
    /// page counts as starting at row 0, so it goes on with the first rows
    /// of its read. A page the decompressed cache held arrives
    /// decompressed, and is treated the same.
    ///
    /// A page that is let go of is asked for again when the compacter
    /// tells the gate that rows of its read were released. The gate looks
    /// at what the compacter has told it first: a turn brings it a page or
    /// calls [`run`](Self::run), not both, and pages arrive all the time.
    fn consume(
        &mut self,
        page: CompressedPage,
        sender: &mut dyn Sender<CompressedPage>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.ask_for_pages_of_released_reads()?;
        let read = self.gated_reads.find_read_index(&page.row_group);
        // A page that was asked for again arrived with its chunk before.
        if !matches!(page.row_group.selection(), RowSelection::PageStretch(_)) {
            self.gated_reads.record_page_arrived(page.span);
        }
        if self.gated_reads.is_row_released(read, page.first_row) {
            return self.pass_page_on(page, sender);
        }
        self.let_go_of_page(read, page);
        Ok(())
    }

    /// Ask again for the waiting pages of the reads the compacter has
    /// released rows of since the last turn, those whose first row is now
    /// released.
    fn run(
        &mut self,
        _sender: &mut dyn Sender<CompressedPage>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        Ok(match self.ask_for_pages_of_released_reads()? {
            true => WorkStatus::Ran,
            false => WorkStatus::Pending,
        })
    }

    /// Pages that wait are still to be asked for and to go on.
    fn has_pending_work(&self) -> bool {
        !self.waiting_pages.is_empty()
    }
}
