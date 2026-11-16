//! The sample a worker takes of a sorted run while it makes the run.
//!
//! A merge of many runs divides its output among its merge tasks at rows of
//! this sample (see [`KWayMergePlan::try_new_from_sorted_sample`]). The
//! sample holds a run's first row and every [`RUN_SAMPLE_STRIDE`]-th row
//! after it, so between two neighbouring sampled rows of a run there are
//! always that many rows. That even spacing is what bounds how many rows a
//! merge task can get over the number it was planned to get.
//!
//! A sampled row is kept as its sort key columns, followed by one number
//! that says where the row is: the number of its run, and after it the
//! number of sampled rows of that run that come before it. The sample is
//! sorted by the key columns and then by that number. So two sampled rows
//! with equal keys are ordered by run and then by row, the same order the
//! merge gives rows with equal keys when it looks for a boundary.
//!
//! [`KWayMergePlan::try_new_from_sorted_sample`]: super::KWayMergePlan::try_new_from_sorted_sample

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};

use super::k_way_merge::RUN_SAMPLE_STRIDE;
use crate::arrays::{SlabColumn, take_chunked};
use crate::memory::SlabAllocator;
use crate::operations::unary::order_by_limit::OrderBy;

/// How many bits of a run's number count the runs of its worker. The bits
/// above them hold the worker's number. A run's number is 32 bits, so there
/// can be 1,024 workers with four million runs each.
const WORKER_RUN_NUMBER_BITS: u32 = 22;

/// Takes the sample of one run, from the run's chunks in the order they join
/// the run.
pub(crate) struct RunSampler {
    run_number: u32,
    /// The run's sort key columns, in key order.
    key_columns: Vec<usize>,
    /// How many rows the chunks sampled so far hold.
    sampled_run_rows: usize,
}

impl RunSampler {
    pub(crate) fn new(order_by: &[OrderBy], run_number: u32) -> Self {
        Self {
            run_number,
            key_columns: order_by.iter().map(OrderBy::column_idx).collect(),
            sampled_run_rows: 0,
        }
    }

    /// The number to sample run `worker_run` of worker `worker` under,
    /// counting each worker's runs from zero. Runs that are merged together
    /// must have different numbers, and the numbers ascend worker by worker
    /// and, within a worker, run by run.
    pub(crate) fn number_run(worker: usize, worker_run: usize) -> Result<u32, ArrowError> {
        if worker >= 1 << (u32::BITS - WORKER_RUN_NUMBER_BITS)
            || worker_run >= 1 << WORKER_RUN_NUMBER_BITS
        {
            return Err(ArrowError::ComputeError(format!(
                "run {worker_run} of worker {worker} cannot be numbered for the merge"
            )));
        }
        Ok((worker << WORKER_RUN_NUMBER_BITS | worker_run) as u32)
    }

    /// The number the run is sampled under.
    pub(crate) fn run_number(&self) -> u32 {
        self.run_number
    }

    /// The sort key of the sample batches this sampler returns for a run
    /// sorted by `order_by`: the run's key columns, then the number that
    /// says where the sampled row is.
    pub(crate) fn build_sample_order_by(order_by: &[OrderBy]) -> Vec<OrderBy> {
        let mut sample_order_by: Vec<OrderBy> = order_by
            .iter()
            .enumerate()
            .map(|(sample_column, key)| {
                OrderBy::new(sample_column, key.descending(), key.nulls_first())
            })
            .collect();
        sample_order_by.push(OrderBy::new(order_by.len(), false, true));
        sample_order_by
    }

    /// The numbers that say where the sampled rows of `sample_batch` are,
    /// one per row. `sample_batch` is a batch of a sample sorted by
    /// [`build_sample_order_by`](Self::build_sample_order_by).
    pub(crate) fn read_sampled_row_positions(sample_batch: &RecordBatch) -> &[u64] {
        sample_batch
            .column(sample_batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("the last column of a sample batch says where its rows are")
            .values()
    }

    /// The run number and the row within the run that `position`, one of
    /// the numbers [`read_sampled_row_positions`](Self::read_sampled_row_positions)
    /// returns, stands for.
    pub(crate) fn decode_sampled_row_position(position: u64) -> (u32, usize) {
        let sample_index = position as u32;
        (
            (position >> u32::BITS) as u32,
            sample_index as usize * RUN_SAMPLE_STRIDE,
        )
    }

    /// Samples `chunks`, the next chunks of the run, and returns their
    /// sampled rows as one batch, written to the allocator's memory. `None`
    /// when none of their rows is sampled, which happens when they hold
    /// fewer rows than lie between two sampled rows.
    ///
    /// The batch goes to the allocator's memory, like the run itself, and
    /// not to the heap. A sort makes thousands of these batches and frees
    /// them all when it ends. Heap memory freed like that goes back to the
    /// operating system, and the next sort takes page faults to get it
    /// again.
    pub(crate) fn sample_next_chunks(
        &mut self,
        allocator: &mut SlabAllocator,
        chunks: &[RecordBatch],
    ) -> Result<Option<RecordBatch>, ArrowError> {
        // The sampled rows as `(chunk, row)` positions, and for each the
        // number that says where it is: its run in the high half, and how
        // many sampled rows of the run come before it in the low half.
        let mut sampled_rows = Vec::new();
        let mut sampled_row_positions = Vec::new();
        let mut rows_before_chunk = self.sampled_run_rows;
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            let first_sampled_row =
                rows_before_chunk.next_multiple_of(RUN_SAMPLE_STRIDE) - rows_before_chunk;
            for row in (first_sampled_row..chunk.num_rows()).step_by(RUN_SAMPLE_STRIDE) {
                let sample_index = (rows_before_chunk + row) / RUN_SAMPLE_STRIDE;
                if sample_index > u32::MAX as usize {
                    return Err(ArrowError::ComputeError(format!(
                        "a sorted run of more than {} rows cannot be sampled",
                        u32::MAX as usize * RUN_SAMPLE_STRIDE
                    )));
                }
                sampled_rows.push((chunk_index as u32, row as u32));
                sampled_row_positions
                    .push((self.run_number as u64) << u32::BITS | sample_index as u64);
            }
            rows_before_chunk += chunk.num_rows();
        }
        self.sampled_run_rows = rows_before_chunk;
        if sampled_rows.is_empty() {
            return Ok(None);
        }

        let chunk_schema = chunks[0].schema();
        let mut sample_fields = Vec::with_capacity(self.key_columns.len() + 1);
        let mut sample_columns: Vec<ArrayRef> = Vec::with_capacity(self.key_columns.len() + 1);
        for &key_column in &self.key_columns {
            let chunk_columns: Vec<&ArrayRef> = chunks
                .iter()
                .map(|chunk| chunk.column(key_column))
                .collect();
            sample_fields.push(chunk_schema.fields()[key_column].clone());
            sample_columns.push(take_chunked(allocator, &chunk_columns, &sampled_rows)?);
        }
        let mut positions = SlabColumn::with_capacity(allocator, sampled_row_positions.len());
        for &position in &sampled_row_positions {
            positions.push(position);
        }
        let position_count = positions.len();
        sample_fields.push(Arc::new(Field::new(
            "run and sampled row",
            DataType::UInt64,
            false,
        )));
        sample_columns.push(Arc::new(UInt64Array::new(
            ScalarBuffer::new(positions.into_buffer(), 0, position_count),
            None,
        )));
        RecordBatch::try_new(Arc::new(Schema::new(sample_fields)), sample_columns).map(Some)
    }
}
