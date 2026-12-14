//! Assemble each output column independently so a late page never delays
//! other complete columns. All parts arrive on the coordinator's worker.

use super::column_encoder::{ColumnPart, EncodedColumn};
use crate::{
    op_err,
    writing::types::{EncodedLeaf, EncodedPage},
};
use dispatch::{OperatorIO, Sender, Unary, UnaryResult};
use std::collections::{BTreeMap, HashMap};

#[derive(Default)]
pub(super) struct ColumnAssembler {
    /// Incomplete columns by output row group and schema column.
    columns: HashMap<(usize, usize), IncompleteColumn>,
}

#[derive(Default)]
struct IncompleteColumn {
    /// Completion counters arrive with the first leaf, which can be any leaf.
    column: Option<EncodedColumn>,
    /// Primitive leaves by schema position, including dictionary pages.
    leaves: BTreeMap<usize, EncodedLeaf>,
    /// Number of leaves in the top-level column. Zero until metadata arrives.
    expected_leaves: usize,
    /// Total pages scheduled separately by the leaves seen so far.
    expected_pages: usize,
    /// Data pages sorted by leaf index and then page index within the leaf.
    pages: BTreeMap<(usize, usize), EncodedPage>,
}

impl Unary<ColumnPart<EncodedPage>, EncodedColumn> for ColumnAssembler {
    fn consume(
        &mut self,
        part: ColumnPart<EncodedPage>,
        output: &mut dyn Sender<EncodedColumn>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let key = match &part {
            ColumnPart::Metadata(metadata) => (metadata.row_group_index, metadata.column_index),
            ColumnPart::Page {
                row_group_index,
                column_index,
                ..
            } => (*row_group_index, *column_index),
        };
        let incoming = self.columns.entry(key).or_default();
        match part {
            ColumnPart::Metadata(metadata) => {
                let metadata = *metadata;
                incoming.expected_leaves = metadata.leaf_count;
                incoming.expected_pages += metadata.expected_pages;
                incoming.leaves.insert(metadata.leaf_index, metadata.leaf);
                incoming.column.get_or_insert_with(|| EncodedColumn {
                    row_group_index: metadata.row_group_index,
                    column_index: metadata.column_index,
                    leaves: Vec::new(),
                });
            }
            ColumnPart::Page {
                leaf_index,
                page_index,
                page,
                ..
            } => {
                incoming.pages.insert((leaf_index, page_index), page);
            }
        }

        if incoming.leaves.len() == incoming.expected_leaves
            && incoming.pages.len() == incoming.expected_pages
            && let Some(mut column) = incoming.column.take()
        {
            column.leaves = std::mem::take(&mut incoming.leaves).into_values().collect();
            for ((leaf_index, _), page) in std::mem::take(&mut incoming.pages) {
                column.leaves[leaf_index].data_pages.push(page);
            }
            self.columns.remove(&key);
            output.send(column)?;
        }
        Ok(())
    }

    fn finish(&mut self, _: &mut dyn Sender<EncodedColumn>) -> UnaryResult<bool> {
        if !self.columns.is_empty() {
            return Err(op_err(std::io::Error::other(
                "incomplete column at end of page assembly",
            )));
        }
        Ok(true)
    }
}
