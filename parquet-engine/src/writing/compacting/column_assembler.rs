//! Assemble each output column independently so a late page never delays
//! other complete columns. All parts arrive on the coordinator's worker.

use super::column_encoder::{ColumnPart, EncodedColumn};
use crate::{
    op_err,
    writing::types::{EncodedLeaf, EncodedPage},
};
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) struct ColumnAssembler {
    /// Incomplete columns by output row group and schema column.
    columns: HashMap<(usize, usize), IncompleteColumn>,
    /// Schema indices of the sort columns.
    sort_columns: Arc<[usize]>,
    /// How many sort columns of output row groups have been assembled. The
    /// sort-key merge waits for the count when it is too far ahead of it.
    sort_columns_encoded: Arc<AtomicUsize>,
}

impl ColumnAssembler {
    pub(super) fn new(sort_columns: Arc<[usize]>, sort_columns_encoded: Arc<AtomicUsize>) -> Self {
        Self {
            columns: HashMap::new(),
            sort_columns,
            sort_columns_encoded,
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
            if self.sort_columns.contains(&key.1) {
                self.sort_columns_encoded.fetch_add(1, Ordering::Relaxed);
                // The merge planner may be waiting for this count, asleep or
                // behind its worker's other work.
                dispatch::waker::WaitingWork::note_may_resume();
                dispatch::waker::waker_set().notify_all();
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
