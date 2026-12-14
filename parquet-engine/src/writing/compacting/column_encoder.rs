//! Encode one leaf on whichever worker claims it. Output groups can finish out of order.
use super::leaf_splitter::LeafJob;
use crate::writing::{
    encoder::{self, LeafCutIntoPages, MergedValues, StartedLeafEncoding},
    types::{EncodedLeaf, EncodedPage},
};
use dispatch::memory::SlabAllocator;
use dispatch::{OperatorIO, Sender, Unary, UnaryResult};
use std::sync::Arc;

/// Encoded Parquet pages for one top-level column of one output row group.
pub struct EncodedColumn {
    /// Zero-based output row group within the whole compaction.
    pub row_group_index: usize,
    /// Top-level column within the table schema.
    pub column_index: usize,
    /// Primitive column chunks in Parquet schema order.
    pub(crate) leaves: Vec<EncodedLeaf>,
}

impl EncodedColumn {
    /// Page bytes (header followed by body) grouped by primitive leaf.
    pub fn pages(&self) -> impl Iterator<Item = impl Iterator<Item = &[u8]>> {
        self.leaves.iter().map(|leaf| {
            leaf.dictionary_page
                .iter()
                .chain(&leaf.data_pages)
                .map(|page| page.bytes.as_slice())
        })
    }
}

pub(super) struct LeafEncoder {
    assembler: dispatch::MpscSender<ColumnPart>,
    /// Allocate ring memory only on workers that receive an encoding job.
    allocator: Option<SlabAllocator>,
}

impl LeafEncoder {
    pub(super) fn new(assembler: dispatch::MpscSender<ColumnPart>) -> Self {
        Self {
            assembler,
            allocator: None,
        }
    }
}

impl dispatch::UnaryFactory<LeafJob, PageJob> for LeafEncoder {
    type Unary = Self;
    fn build_unary(self, _: &dispatch::OperatorBuildContext) -> dispatch::Built<Self> {
        dispatch::Built::new(self)
    }
}

/// Dictionary leaves arrive complete. Other leaves send their individual
/// pages separately, possibly before the metadata reaches the assembler.
pub(super) struct LeafMetadata {
    pub row_group_index: usize,
    pub column_index: usize,
    /// Ordinal of this primitive leaf within its top-level column.
    pub leaf_index: usize,
    /// Number of primitive leaves needed to assemble this column.
    pub leaf_count: usize,
    pub leaf: EncodedLeaf,
    /// Number of data pages arriving separately for this leaf.
    pub expected_pages: usize,
}

pub(super) enum ColumnPart {
    Metadata(Box<LeafMetadata>),
    Page {
        row_group_index: usize,
        column_index: usize,
        /// Primitive leaf within this top-level column, in schema order.
        leaf_index: usize,
        /// Position within this leaf's data pages.
        page_index: usize,
        page: EncodedPage,
    },
}

pub(super) struct PageJob {
    /// Global output group and top-level column in the destination schema.
    row_group_index: usize,
    column_index: usize,
    /// Primitive leaf within the column, then data page within that leaf.
    leaf_index: usize,
    page_index: usize,
    leaf: Arc<LeafCutIntoPages<MergedValues>>,
}

impl Unary<LeafJob, PageJob> for LeafEncoder {
    fn consume(
        &mut self,
        job: LeafJob,
        output: &mut dyn Sender<PageJob>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let LeafJob {
            column,
            fragments,
            leaf_index,
            leaf_count,
        } = job;
        let leaf = encoder::merge_leaf(
            fragments,
            &column.first_fragment_by_source,
            &column.source_index_by_output_row,
        );
        let row_group_index = column.row_group_index;
        let column_index = column.column_index;
        drop(column);
        let (leaf, expected_pages) = match encoder::start_encoding_leaf(leaf, allocator)? {
            StartedLeafEncoding::Encoded(encoded) => (encoded, 0),
            StartedLeafEncoding::CutIntoPages(leaf) => {
                let leaf = Arc::new(leaf);
                for page_index in 0..leaf.count_pages() {
                    output.send(PageJob {
                        row_group_index,
                        column_index,
                        leaf_index,
                        page_index,
                        leaf: leaf.clone(),
                    })?;
                }
                (leaf.assemble_leaf(Vec::new()), leaf.count_pages())
            }
        };
        self.assembler
            .send(ColumnPart::Metadata(Box::new(LeafMetadata {
                row_group_index,
                column_index,
                leaf_index,
                leaf_count,
                leaf,
                expected_pages,
            })))?;
        Ok(())
    }
}

/// Each dispatch turn encodes and compresses at most one page.
#[derive(Default)]
pub(super) struct PageEncoder {
    allocator: Option<SlabAllocator>,
}

impl Unary<PageJob, ColumnPart> for PageEncoder {
    fn consume(
        &mut self,
        job: PageJob,
        output: &mut dyn Sender<ColumnPart>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let page = job.leaf.encode_page(job.page_index, allocator)?;
        output.send(ColumnPart::Page {
            row_group_index: job.row_group_index,
            column_index: job.column_index,
            leaf_index: job.leaf_index,
            page_index: job.page_index,
            page,
        })?;
        Ok(())
    }
}
