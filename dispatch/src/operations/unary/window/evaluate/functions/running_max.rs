//! MAX over frames starting at the first row of each partition.
use arrow_array::{ArrayRef, RecordBatch};
use arrow_ord::ord::{DynComparator, make_comparator};
use arrow_schema::ArrowError;

use super::{FrameEnd, FunctionEvaluator, SequenceBoundaries, WindowGather};
use crate::memory::SlabAllocator;

pub struct RunningMax {
    arguments: Vec<ArrayRef>,
    end: FrameEnd,
    /// Exclusive sequence row at the end of each output row's frame.
    frame_ends: Vec<u64>,
    /// Next sequence row to visit and the batch containing it.
    next_row: usize,
    source_batch: usize,
    /// Batch and row of the greatest non-null value seen in this partition.
    best: Option<(usize, usize)>,
    gather: WindowGather,
}

impl RunningMax {
    pub fn new(batches: &[RecordBatch], column: usize, end: FrameEnd) -> Self {
        Self {
            arguments: batches
                .iter()
                .map(|batch| batch.column(column).clone())
                .collect(),
            end,
            frame_ends: Vec::new(),
            next_row: 0,
            source_batch: 0,
            best: None,
            gather: WindowGather::default(),
        }
    }
}

impl FunctionEvaluator for RunningMax {
    fn evaluate_batch(
        &mut self,
        boundaries: &SequenceBoundaries,
        batch_index: usize,
        allocator: &mut SlabAllocator,
    ) -> Result<ArrayRef, ArrowError> {
        let rows = boundaries.batch_rows(batch_index);
        match self.end {
            FrameEnd::CurrentRow => (),
            FrameEnd::ThroughTies => boundaries.tie_groups.fill_group_ends(
                batch_index,
                rows.clone(),
                &mut self.frame_ends,
            ),
            FrameEnd::Partition => boundaries.partitions.fill_group_ends(
                batch_index,
                rows.clone(),
                &mut self.frame_ends,
            ),
        }
        let offsets = boundaries.batch_first_rows();
        let mut comparison: Option<(usize, usize, DynComparator)> = None;
        for (local_row, row) in rows.enumerate() {
            let end = match self.end {
                FrameEnd::CurrentRow => row + 1,
                _ => self.frame_ends[local_row] as usize,
            };
            // Frame ends advance monotonically, including across batch
            // boundaries. Visit each argument once, even for long ties.
            while self.next_row < end {
                if boundaries.partitions.starts().value(self.next_row) {
                    self.best = None;
                }
                while self.next_row >= offsets[self.source_batch + 1] {
                    self.source_batch += 1;
                }
                let batch = self.source_batch;
                let index = self.next_row - offsets[batch];
                self.next_row += 1;
                let values = &self.arguments[batch];
                if values.is_null(index) {
                    continue;
                }
                if let Some((best_batch, best_index)) = self.best {
                    if comparison
                        .as_ref()
                        .is_none_or(|(left, right, _)| (*left, *right) != (batch, best_batch))
                    {
                        comparison = Some((
                            batch,
                            best_batch,
                            make_comparator(
                                values.as_ref(),
                                self.arguments[best_batch].as_ref(),
                                Default::default(),
                            )?,
                        ));
                    }
                    let (_, _, compare) = comparison.as_ref().unwrap();
                    if !compare(index, best_index).is_gt() {
                        continue;
                    }
                }
                self.best = Some((batch, index));
            }
            // If the entire frame is NULL, the current row is itself NULL.
            let (batch, index) = self.best.unwrap_or((batch_index, local_row));
            self.gather.push(&self.arguments[batch], index);
        }
        self.gather.finish(allocator)
    }
}
