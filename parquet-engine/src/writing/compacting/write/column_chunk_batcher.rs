//! Puts the encoded leaves of the output in the order of the output file and
//! passes them on a batch of bytes at a time.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use dispatch::{BuildContext, Built, BuiltUnary, OperatorIO, Sender, Unary, UnaryFactory};

use super::leaf_encoder::EncodedRowGroupLeaf;
use super::leaf_page_encoder::EncodedLeafPiece;
use crate::writing::assembler::ColumnChunkRun;
use crate::writing::compacting::memory_budget::{MemoryBudget, RowGroupInFlight};
use crate::writing::leaves;
use crate::writing::shredding::FileShredding;
use crate::writing::types::EncodedPage;

/// The next column chunks of a compaction's output, encoded: what a writer
/// appends to an output file. They follow one another in one output row
/// group, and the row groups follow one another.
pub struct EncodedColumnChunks {
    pub chunks: ColumnChunkRun,
    /// Whether these are the last column chunks of their row group.
    pub ends_row_group: bool,
    /// With a row group's last column chunks: what the writer drops when
    /// their bytes are stored, which ends the row group being in flight
    /// and lets the compaction read further.
    pub row_group_in_flight: Option<RowGroupInFlight>,
}

/// Takes the encoded leaves, which arrive in any order, and sends them on
/// in the order of the output file: row group after row group, and in a
/// row group leaf after leaf. A leaf that was encoded a page at a time
/// arrives as its pages, in any order too, and is put together here once
/// they are all there. The leaves go as [`EncodedColumnChunks`], a
/// batch whenever
/// [`write_batch_bytes`](crate::writing::compacting::MergeSortSettings::write_batch_bytes)
/// of them are in order and
/// whenever a row group ends, so a row group's first columns are written
/// while its last are still being read. The pages are moved, not copied.
/// Runs on the write worker, where all encoded leaves are routed.
pub(super) struct ColumnChunkBatcher {
    /// How many leaves the output's schema has: the leaves of a row group.
    leaf_count: usize,
    /// How many bytes of leaves in order make a batch.
    batch_bytes: usize,
    memory_budget: Arc<MemoryBudget>,
    /// The pages that have arrived of the leaves whose pages have not all
    /// arrived, by output row group and place among its leaves. A leaf's
    /// pages are in the leaf's order, each in its place.
    pages_of_cut_leaves: HashMap<(usize, usize), Vec<Option<EncodedPage>>>,
    /// The encoded leaves that arrived before one that goes into the file
    /// before them, by output row group and place among its leaves.
    waiting_leaves: BTreeMap<(usize, usize), EncodedRowGroupLeaf>,
    /// The output row group, and the place among its leaves, of the leaf
    /// that goes into the file next.
    next_leaf: (usize, usize),
    /// The leaves that are in order and not sent on yet. They are of one
    /// row group.
    batch: Vec<EncodedRowGroupLeaf>,
}

impl ColumnChunkBatcher {
    /// One batcher per worker, for output written under the schema of
    /// `shredding`, in batches of `batch_bytes` bytes.
    pub(super) fn create_for_workers(
        shredding: &FileShredding,
        batch_bytes: usize,
        memory_budget: &Arc<MemoryBudget>,
        worker_count: usize,
    ) -> Vec<Self> {
        let fields = shredding.schema.fields().iter();
        let leaf_count = fields.map(|field| leaves::count_leaves(field)).sum();
        (0..worker_count)
            .map(|_| ColumnChunkBatcher {
                leaf_count,
                batch_bytes,
                memory_budget: memory_budget.clone(),
                pages_of_cut_leaves: HashMap::new(),
                waiting_leaves: BTreeMap::new(),
                next_leaf: (0, 0),
                batch: Vec::new(),
            })
            .collect()
    }

    /// The encoded leaf that `piece` completes: `piece` itself if it is a
    /// leaf that arrived encoded, and the leaf of a page once every page of
    /// that leaf has arrived. None while pages of the leaf are still to
    /// come.
    fn collect_leaf_piece(&mut self, piece: EncodedLeafPiece) -> Option<EncodedRowGroupLeaf> {
        let page = match piece {
            EncodedLeafPiece::Leaf(leaf) => return Some(leaf),
            EncodedLeafPiece::Page(page) => page,
        };
        let leaf_place = (page.row_group, page.leaf_index);
        let pages = self
            .pages_of_cut_leaves
            .entry(leaf_place)
            .or_insert_with(|| (0..page.leaf.count_pages()).map(|_| None).collect());
        pages[page.page] = Some(page.encoded);
        if pages.iter().any(Option::is_none) {
            return None;
        }
        let pages = self.pages_of_cut_leaves.remove(&leaf_place);
        let pages = pages.expect("the leaf's pages were just looked at");
        let encoded = page
            .leaf
            .assemble_leaf(pages.into_iter().flatten().collect());
        Some(EncodedRowGroupLeaf::new(
            page.row_group,
            page.leaf_index,
            encoded,
        ))
    }
}

impl UnaryFactory<EncodedLeafPiece, EncodedColumnChunks> for ColumnChunkBatcher {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<EncodedLeafPiece, EncodedColumnChunks> for ColumnChunkBatcher {
    fn consume(
        &mut self,
        piece: EncodedLeafPiece,
        sender: &mut dyn Sender<EncodedColumnChunks>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let Some(leaf) = self.collect_leaf_piece(piece) else {
            return Ok(());
        };
        self.waiting_leaves
            .insert((leaf.row_group, leaf.leaf_index), leaf);
        while let Some(next) = self.waiting_leaves.remove(&self.next_leaf) {
            self.batch.push(next);
            let (row_group, leaf_index) = self.next_leaf;
            let ends_row_group = leaf_index + 1 == self.leaf_count;
            self.next_leaf = match ends_row_group {
                true => (row_group + 1, 0),
                false => (row_group, leaf_index + 1),
            };
            let bytes_in_order: usize = self.batch.iter().map(|leaf| leaf.page_bytes).sum();
            if !ends_row_group && bytes_in_order < self.batch_bytes {
                continue;
            }
            let encoded_leaves = self.batch.drain(..).map(|leaf| leaf.leaf);
            let chunks = ColumnChunkRun::new(row_group as u64, encoded_leaves)?;
            let memory_budget = &self.memory_budget;
            sender.send(EncodedColumnChunks {
                chunks,
                ends_row_group,
                row_group_in_flight: ends_row_group
                    .then(|| memory_budget.end_row_group_in_flight_on_drop()),
            })?;
        }
        Ok(())
    }
}
