//! Split one complete output column into independent primitive leaves.
//! Each job owns only its leaf's fragments, all in the same source order.

use super::column_coordinator::{ColumnJob, ColumnPlan};
use crate::writing::error::WriteError;
use crate::writing::leaves::{Leaf, count_leaves, to_parquet_leaves};
use dispatch::{OperatorIO, Sender, Unary, UnaryResult};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct LeafSplitter;

pub(super) struct LeafJob {
    pub column: Arc<ColumnPlan>,
    /// This primitive leaf's values and definition levels, one per source fragment.
    pub fragments: Vec<Leaf>,
    /// Position of the leaf within the top-level column in schema order.
    pub leaf_index: usize,
    /// Number of siblings including this leaf, used when assembling the column.
    pub leaf_count: usize,
}

impl Unary<ColumnJob, LeafJob> for LeafSplitter {
    fn consume(
        &mut self,
        job: ColumnJob,
        output: &mut dyn Sender<LeafJob>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ColumnJob {
            shredding,
            fragments,
            plan,
        } = job;
        let field = shredding.schema.field(plan.column_index);
        let leaf_count = count_leaves(field);
        if leaf_count == 0 {
            return Err(WriteError::Schema(format!(
                "column {} has no primitive Parquet leaves",
                field.name()
            ))
            .into());
        }

        // Every fragment has the same leaf paths after schema alignment.
        // Group matching paths together without copying the merged row order.
        let mut fragments_by_leaf: Vec<_> = (0..leaf_count)
            .map(|_| Vec::with_capacity(fragments.len()))
            .collect();
        for values in fragments {
            let values = if values.data_type() == field.data_type() {
                values
            } else {
                arrow_cast::cast(&values, field.data_type())?
            };
            for (leaf_index, leaf) in to_parquet_leaves(field, &values)?.into_iter().enumerate() {
                fragments_by_leaf[leaf_index].push(leaf);
            }
        }

        let column = Arc::new(plan);
        for (leaf_index, fragments) in fragments_by_leaf.into_iter().enumerate() {
            output.send(LeafJob {
                column: column.clone(),
                fragments,
                leaf_index,
                leaf_count,
            })?;
        }
        Ok(())
    }
}
