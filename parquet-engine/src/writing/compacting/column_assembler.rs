//! Assemble each output column independently so a late page never delays
//! other complete columns. All parts arrive on the coordinator's worker.

use super::column_encoder::{ColumnPart, EncodedColumn};
use crate::{
    op_err,
    reading::ReleaseOrder,
    writing::types::{EncodedLeaf, EncodedPage},
};
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

pub(super) struct ColumnAssembler {
    /// Incomplete columns by output row group and schema column.
    columns: HashMap<(usize, usize), IncompleteColumn>,
    /// Rows across all input files, including the last partial group.
    total_rows: usize,
    /// Rows in a full output group.
    output_row_group_rows: usize,
    /// Columns whose values come with the merged sort keys and not from the
    /// reads the release order holds.
    sort_columns: Arc<[usize]>,
    /// Told when a non-key column of an output group is encoded, so the scan
    /// sends the reads of the next rows to encode.
    release_order: Arc<ReleaseOrder>,
}

impl ColumnAssembler {
    pub(super) fn new(
        total_rows: usize,
        output_row_group_rows: usize,
        sort_columns: Arc<[usize]>,
        release_order: Arc<ReleaseOrder>,
    ) -> Self {
        Self {
            columns: HashMap::new(),
            total_rows,
            output_row_group_rows,
            sort_columns,
            release_order,
        }
    }
}

impl UnaryFactory<ColumnPart, EncodedColumn> for ColumnAssembler {
    type Unary = Self;
    fn build_unary(self, _: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

#[derive(Default)]
struct IncompleteColumn {
    /// Primitive leaves by schema position, including dictionary pages.
    leaves: BTreeMap<usize, EncodedLeaf>,
    /// Number of leaves in the top-level column. Zero until metadata arrives.
    expected_leaves: usize,
    /// Total pages scheduled separately by the leaves seen so far.
    expected_pages: usize,
    /// Data pages sorted by leaf index and then page index within the leaf.
    pages: BTreeMap<(usize, usize), EncodedPage>,
}

impl Unary<ColumnPart, EncodedColumn> for ColumnAssembler {
    fn consume(
        &mut self,
        part: ColumnPart,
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
            && incoming.expected_leaves != 0
        {
            let complete = self.columns.remove(&key).unwrap();
            let mut leaves: Vec<_> = complete.leaves.into_values().collect();
            for ((leaf_index, _), page) in complete.pages {
                leaves[leaf_index].data_pages.push(page);
            }
            output.send(EncodedColumn {
                row_group_index: key.0,
                column_index: key.1,
                leaves,
            })?;
            if !self.sort_columns.contains(&key.1) {
                let rows_before_group = key.0 * self.output_row_group_rows;
                self.release_order.rows_left_work(
                    self.output_row_group_rows
                        .min(self.total_rows - rows_before_group),
                );
            }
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
