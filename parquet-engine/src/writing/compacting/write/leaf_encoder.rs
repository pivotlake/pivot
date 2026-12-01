//! Starts the encoding of one leaf of one output row group: a leaf that gets
//! a dictionary is encoded here, and one that gets none is cut into its
//! pages, which the [`LeafPageEncoder`](super::leaf_page_encoder::LeafPageEncoder)
//! encodes one by one.

use std::sync::Arc;

use dispatch::arrays::concat_chunks_sharing_bytes;
use dispatch::memory::SlabAllocator;
use dispatch::{BuildContext, Built, BuiltUnary, OperatorIO, Sender, Unary, UnaryFactory};

use super::leaf_collector::RowGroupLeaf;
use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::writing::encoder::{self, LeafCutIntoPages, StartedLeafEncoding};
use crate::writing::error::WriteError;
use crate::writing::leaves::Leaf;
use crate::writing::types::EncodedLeaf;

/// The encoded pages of one leaf of one output row group.
pub(crate) struct EncodedRowGroupLeaf {
    /// The output row group the leaf is of.
    pub(crate) row_group: usize,
    /// The leaf's place among the leaves of the output's schema.
    pub(crate) leaf_index: usize,
    pub(crate) leaf: EncodedLeaf,
    /// How many bytes the pages take.
    pub(crate) page_bytes: usize,
}

impl EncodedRowGroupLeaf {
    /// `leaf`, the encoded leaf at `leaf_index` among the leaves of output
    /// row group `row_group`.
    pub(crate) fn new(row_group: usize, leaf_index: usize, leaf: EncodedLeaf) -> Self {
        let pages = leaf.dictionary_page.iter().chain(&leaf.data_pages);
        Self {
            row_group,
            leaf_index,
            page_bytes: pages.map(|page| page.bytes.size()).sum(),
            leaf,
        }
    }
}

/// One page of a leaf that got no dictionary, still to encode.
pub(crate) struct LeafPageToEncode {
    /// The output row group the leaf is of.
    pub(crate) row_group: usize,
    /// The leaf's place among the leaves of the output's schema.
    pub(crate) leaf_index: usize,
    /// The page's place among the leaf's pages.
    pub(crate) page: usize,
    /// The leaf, which every page of it shares.
    pub(crate) leaf: Arc<LeafCutIntoPages>,
}

/// What the [`RowGroupLeafEncoder`] makes of a leaf: the leaf encoded, or one
/// of its pages to encode.
pub(crate) enum EncodedLeafOrPage {
    Leaf(Box<EncodedRowGroupLeaf>),
    PageToEncode(LeafPageToEncode),
}

/// Starts encoding each [`RowGroupLeaf`] with the encoder every write uses
/// ([`encoder::start_encoding_leaf`]). Runs on every worker but the
/// compaction worker and the write worker, a leaf per turn.
///
/// A leaf that gets a dictionary is encoded whole here: the dictionary takes
/// the leaf's distinct values. A leaf that gets none is only cut into its
/// pages, each sent on to be encoded by a turn of its own, on any worker
/// that encodes. Encoding the pages is the long part for a leaf of large
/// values, and a worker in a long turn keeps everything else it has waiting.
///
/// The encoder takes a leaf's values as one array, so the leaf's chunks are
/// joined into one first. Fixed-width values are copied. Of strings only
/// the views are: the joined array reads their bytes from the chunks'
/// buffers, which it holds until the leaf is encoded. What is copied is
/// counted before it is made and until the leaf is encoded.
pub(crate) struct RowGroupLeafEncoder {
    memory_budget: Arc<MemoryBudget>,
    /// Whether this worker's encoder takes leaves (see
    /// [`list_workers_that_gather_and_encode`](super::list_workers_that_gather_and_encode)).
    takes_leaves: bool,
    /// Backs the copy of a leaf's values. Created on first use, on the
    /// worker.
    value_allocator: Option<SlabAllocator>,
    /// Backs the encoded pages. They have blocks of their own: a page lives
    /// until its row group is stored, and in a block it shared with values
    /// it would keep the whole block in memory long after the values are
    /// gone.
    page_allocator: Option<SlabAllocator>,
}

impl RowGroupLeafEncoder {
    /// One encoder per worker. `takes_leaves_per_worker` says for each
    /// worker whether its encoder takes leaves.
    pub(crate) fn create_for_workers(
        memory_budget: &Arc<MemoryBudget>,
        takes_leaves_per_worker: &[bool],
    ) -> Vec<Self> {
        takes_leaves_per_worker
            .iter()
            .map(|&takes_leaves| RowGroupLeafEncoder {
                memory_budget: memory_budget.clone(),
                takes_leaves,
                value_allocator: None,
                page_allocator: None,
            })
            .collect()
    }
}

impl UnaryFactory<RowGroupLeaf, EncodedLeafOrPage> for RowGroupLeafEncoder {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<RowGroupLeaf, EncodedLeafOrPage> for RowGroupLeafEncoder {
    fn consume(
        &mut self,
        leaf: RowGroupLeaf,
        sender: &mut dyn Sender<EncodedLeafOrPage>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let blocks = &self.memory_budget.blocks;
        let value_allocator = self
            .value_allocator
            .get_or_insert_with(|| SlabAllocator::new_charged_to(false, blocks));
        let page_allocator = self
            .page_allocator
            .get_or_insert_with(|| SlabAllocator::new_charged_to(false, blocks));
        let values = concat_chunks_sharing_bytes(value_allocator, &leaf.value_chunks)
            .map_err(WriteError::from)?;
        let def_levels: Option<Arc<[i16]>> =
            (leaf.max_def_level > 0).then(|| leaf.def_level_chunks.concat().into());
        let RowGroupLeaf {
            row_group,
            leaf_index,
            path,
            max_def_level,
            value_chunks,
            def_level_chunks,
        } = leaf;
        drop((value_chunks, def_level_chunks));

        let single_array_leaf = Leaf {
            path,
            values,
            def_levels,
            max_def_level,
        };
        match encoder::start_encoding_leaf(single_array_leaf, page_allocator)? {
            StartedLeafEncoding::Encoded(encoded) => {
                let encoded = EncodedRowGroupLeaf::new(row_group, leaf_index, encoded);
                sender.send(EncodedLeafOrPage::Leaf(Box::new(encoded)))?;
            }
            // A leaf without rows has no page to wait for.
            StartedLeafEncoding::CutIntoPages(cut_leaf) if cut_leaf.count_pages() == 0 => {
                let encoded = cut_leaf.assemble_leaf(Vec::new());
                let encoded = EncodedRowGroupLeaf::new(row_group, leaf_index, encoded);
                sender.send(EncodedLeafOrPage::Leaf(Box::new(encoded)))?;
            }
            StartedLeafEncoding::CutIntoPages(cut_leaf) => {
                let cut_leaf = Arc::new(cut_leaf);
                for page in 0..cut_leaf.count_pages() {
                    sender.send(EncodedLeafOrPage::PageToEncode(LeafPageToEncode {
                        row_group,
                        leaf_index,
                        page,
                        leaf: cut_leaf.clone(),
                    }))?;
                }
            }
        }
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.takes_leaves
    }
}
