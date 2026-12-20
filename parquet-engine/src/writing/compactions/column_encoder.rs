//! Plan one leaf at a time. Workers encode its pages independently, including
//! the dictionary and index pages when the values repeat often enough.

use super::leaf_splitter::LeafJob;
use crate::writing::{
    encoder::{self, LeafPlan, MergedValues, PageAssembler},
    types::{EncodedLeaf, EncodedPage},
};
use dispatch::{OperatorIO, Sender, Unary, UnaryResult};
use std::sync::Arc;

/// The position stays with a page from planning through file assembly.
pub(super) struct PagePosition {
    /// Global row group in the merged output.
    pub row_group_index: usize,
    /// Top-level column in the table schema.
    pub column_index: usize,
    /// Primitive leaf within the column, in schema order.
    pub leaf_index: usize,
    /// Page within the leaf, including the optional dictionary at index zero.
    pub page_index: usize,
    /// Only page zero carries the leaf's footer fields and page count.
    pub metadata: Option<Box<LeafMetadata>>,
}

pub(super) struct LeafMetadata {
    pub leaf: EncodedLeaf,
    /// Number of primitive leaves in this top-level column.
    pub leaf_count: usize,
    /// Number of pages in this leaf, including the optional dictionary.
    pub page_count: usize,
}

pub(super) struct PageJob {
    position: PagePosition,
    plan: Arc<LeafPlan<MergedValues>>,
}

#[derive(Default)]
pub(super) struct LeafEncoder;

impl Unary<LeafJob, PageJob> for LeafEncoder {
    fn consume(
        &mut self,
        job: LeafJob,
        output: &mut dyn Sender<PageJob>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let leaf = encoder::merge_leaf(job.fragments, &job.row_order);
        let (plan, leaf) = LeafPlan::new(leaf)?;
        let plan = Arc::new(plan);
        let page_count = plan.count_pages();
        let mut metadata = Some(Box::new(LeafMetadata {
            leaf,
            leaf_count: job.leaf_count,
            page_count,
        }));
        for page_index in 0..page_count {
            output.send(PageJob {
                position: PagePosition {
                    row_group_index: job.row_group_index,
                    column_index: job.column_index,
                    leaf_index: job.leaf_index,
                    page_index,
                    metadata: metadata.take(),
                },
                plan: plan.clone(),
            })?;
        }
        Ok(())
    }
}

pub(super) struct ColumnPage {
    pub position: PagePosition,
    pub page: EncodedPage,
}

#[derive(Default)]
pub(super) struct PageEncoder {
    page_assembler: Option<PageAssembler>,
}

impl Unary<PageJob, ColumnPage> for PageEncoder {
    fn consume(
        &mut self,
        job: PageJob,
        output: &mut dyn Sender<ColumnPage>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let assembler = self.page_assembler.get_or_insert_with(PageAssembler::new);
        let page = job.plan.encode_page(job.position.page_index, assembler)?;
        output.send(ColumnPage {
            position: job.position,
            page,
        })?;
        Ok(())
    }
}
