//! Encodes one page of one leaf of one output row group.

use std::sync::Arc;

use dispatch::memory::SlabAllocator;
use dispatch::{BuildContext, Built, BuiltUnary, OperatorIO, Sender, Unary, UnaryFactory};

use super::leaf_encoder::{EncodedLeafOrPage, EncodedRowGroupLeaf};
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::writing::encoder::LeafCutIntoPages;
use crate::writing::types::EncodedPage;

/// One encoded page of a leaf that got no dictionary.
pub(crate) struct EncodedLeafPage {
    /// The output row group the leaf is of.
    pub(crate) row_group: usize,
    /// The leaf's place among the leaves of the output's schema.
    pub(crate) leaf_index: usize,
    /// The page's place among the leaf's pages.
    pub(crate) page: usize,
    pub(crate) encoded: EncodedPage,
    /// The leaf, which says how many pages it has and what the footer
    /// records of it.
    pub(crate) leaf: Arc<LeafCutIntoPages>,
}

/// What the [`LeafPageEncoder`] sends on: a leaf that arrived encoded, or
/// one encoded page of a leaf that did not.
pub(crate) enum EncodedLeafPiece {
    Leaf(EncodedRowGroupLeaf),
    Page(EncodedLeafPage),
}

/// Encodes each page that the
/// [`RowGroupLeafEncoder`](super::leaf_encoder::RowGroupLeafEncoder) cut a
/// leaf into, a page per turn, and passes on the leaves it encoded whole.
/// Runs on the workers that encode leaves. The pages of a leaf are taken
/// by whichever of them is free, so they are encoded side by side and
/// arrive in any order.
pub(crate) struct LeafPageEncoder {
    memory_budget: Arc<MemoryBudget>,
    /// Whether this worker's encoder takes pages (see
    /// [`list_workers_that_gather_and_encode`](super::list_workers_that_gather_and_encode)).
    takes_pages: bool,
    /// Backs the encoded pages. Created on first use, on the worker.
    page_allocator: Option<SlabAllocator>,
}

impl LeafPageEncoder {
    /// One encoder per worker. `takes_pages_per_worker` says for each
    /// worker whether its encoder takes pages.
    pub(crate) fn create_for_workers(
        memory_budget: &Arc<MemoryBudget>,
        takes_pages_per_worker: &[bool],
    ) -> Vec<Self> {
        takes_pages_per_worker
            .iter()
            .map(|&takes_pages| LeafPageEncoder {
                memory_budget: memory_budget.clone(),
                takes_pages,
                page_allocator: None,
            })
            .collect()
    }
}

impl UnaryFactory<EncodedLeafOrPage, EncodedLeafPiece> for LeafPageEncoder {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<EncodedLeafOrPage, EncodedLeafPiece> for LeafPageEncoder {
    fn consume(
        &mut self,
        leaf_or_page: EncodedLeafOrPage,
        sender: &mut dyn Sender<EncodedLeafPiece>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let page = match leaf_or_page {
            EncodedLeafOrPage::Leaf(leaf) => return Ok(sender.send(EncodedLeafPiece::Leaf(*leaf))?),
            EncodedLeafOrPage::PageToEncode(page) => page,
        };
        let blocks = &self.memory_budget.blocks;
        let page_allocator = self
            .page_allocator
            .get_or_insert_with(|| SlabAllocator::new_charged_to(false, blocks));
        let encoded = page.leaf.encode_page(page.page, page_allocator)?;
        sender.send(EncodedLeafPiece::Page(EncodedLeafPage {
            row_group: page.row_group,
            leaf_index: page.leaf_index,
            page: page.page,
            encoded,
            leaf: page.leaf,
        }))?;
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.takes_pages
    }
}
