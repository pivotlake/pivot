//! Puts the rows of one column of a merged batch into output order and
//! splits them into the leaves Parquet stores.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use dispatch::arrays::{concat_chunks, take_chunked};
use dispatch::memory::SlabAllocator;
use dispatch::{BuildContext, Built, BuiltUnary, OperatorIO, Sender, Unary, UnaryFactory};

use crate::writing::compacting::memory_budget::MemoryBudget;
use crate::writing::compacting::read::output::MergedBatchColumn;
use crate::writing::error::WriteResult;
use crate::writing::leaves::{self, Leaf};
use crate::writing::shredding::{self, FileShredding};

/// The leaves of one column of one merged batch, with their rows in output
/// order.
pub(crate) struct GatheredLeaves {
    /// The output row group the merged batch is in.
    pub(crate) row_group: usize,
    /// The merged batch's place among the merged batches of its row group.
    pub(crate) batch: usize,
    /// How many merged batches that row group consists of.
    pub(crate) row_group_batch_count: usize,
    /// The table column the leaves are of.
    pub(crate) column: usize,
    /// The column's leaves, depth-first. They share nothing with the values
    /// the rows were decoded as.
    pub(crate) leaves: Vec<Leaf>,
}

/// Turns each [`MergedBatchColumn`] into the leaves of its column, with the
/// rows in output order ([`GatheredLeaves`]). Runs on every worker but the
/// compaction worker and the write worker, a batch per turn.
///
/// The rows are copied out of the values they were decoded as, so those
/// values, and the pages their strings point into, are given back as soon
/// as the batch is gathered.
///
/// A variant column arrives the way each input file shredded it. Unless
/// that is already the way the output is shredded, the rows are folded back
/// to plain variants, gathered, and shredded anew.
pub(crate) struct LeafGatherer {
    /// The schema the output is written under, and how its variant columns
    /// are shredded.
    shredding: Arc<FileShredding>,
    memory_budget: Arc<MemoryBudget>,
    /// Whether this worker's gatherer takes batches (see
    /// [`list_workers_that_gather_and_encode`](super::list_workers_that_gather_and_encode)).
    takes_batches: bool,
    /// Backs the gathered values. Created on first use, on the worker.
    allocator: Option<SlabAllocator>,
}

impl LeafGatherer {
    /// One gatherer per worker, for output written as `shredding` says.
    /// `takes_batches_per_worker` says for each worker whether its gatherer
    /// takes batches.
    pub(crate) fn create_for_workers(
        shredding: &Arc<FileShredding>,
        memory_budget: &Arc<MemoryBudget>,
        takes_batches_per_worker: &[bool],
    ) -> Vec<Self> {
        takes_batches_per_worker
            .iter()
            .map(|&takes_batches| LeafGatherer {
                shredding: shredding.clone(),
                memory_budget: memory_budget.clone(),
                takes_batches,
                allocator: None,
            })
            .collect()
    }

    /// The rows of `batch` in output order, copied out of the values they
    /// were decoded into.
    fn gather_into_output_order(
        allocator: &mut SlabAllocator,
        batch: &MergedBatchColumn,
    ) -> WriteResult<ArrayRef> {
        Ok(match &batch.sources[..] {
            [source] => concat_chunks(allocator, &[source.slice_values()])?,
            sources => {
                let values: Vec<ArrayRef> =
                    sources.iter().map(|source| source.values.clone()).collect();
                take_chunked(allocator, &values, &batch.list_rows())?
            }
        })
    }

    /// The rows of `batch`, a variant column, in output order and not
    /// shredded, copied out of the values they were decoded into.
    fn gather_unshredded_into_output_order(
        allocator: &mut SlabAllocator,
        batch: &MergedBatchColumn,
    ) -> WriteResult<ArrayRef> {
        let plain_sources = batch
            .sources
            .iter()
            .map(|source| shredding::unshred_column(&source.slice_values(), allocator))
            .collect::<WriteResult<Vec<_>>>()?;
        if plain_sources.len() == 1 {
            return Ok(concat_chunks(allocator, &plain_sources)?);
        }
        // A plain source holds only the rows the batch takes, so its rows
        // are numbered from the first of them.
        let mut rows = batch.list_rows();
        for (source, row) in &mut rows {
            *row -= batch.sources[*source as usize].rows.start;
        }
        Ok(take_chunked(allocator, &plain_sources, &rows)?)
    }
}

impl UnaryFactory<MergedBatchColumn, GatheredLeaves> for LeafGatherer {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<MergedBatchColumn, GatheredLeaves> for LeafGatherer {
    fn consume(
        &mut self,
        batch: MergedBatchColumn,
        sender: &mut dyn Sender<GatheredLeaves>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let allocator = self.allocator.get_or_insert_with(|| {
            SlabAllocator::new_charged_to(false, &self.memory_budget.blocks)
        });
        let field = self.shredding.schema.field(batch.column);
        let is_shredded_as_output = batch
            .sources
            .iter()
            .all(|source| source.values.data_type() == field.data_type());
        let values = if crate::is_variant_field(field) && !is_shredded_as_output {
            let plain_values = Self::gather_unshredded_into_output_order(allocator, &batch)?;
            match &self.shredding.column_shredding[batch.column] {
                Some(column_shredding) => {
                    shredding::shred_column(&plain_values, column_shredding, allocator)?
                }
                None => plain_values,
            }
        } else {
            Self::gather_into_output_order(allocator, &batch)?
        };
        let leaves = leaves::to_parquet_leaves(field, &values)?;
        drop(values);
        sender.send(GatheredLeaves {
            row_group: batch.row_group,
            batch: batch.batch,
            row_group_batch_count: batch.row_group_batch_count,
            column: batch.column,
            leaves,
        })?;
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.takes_batches
    }
}
