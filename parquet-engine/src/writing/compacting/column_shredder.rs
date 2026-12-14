//! Align variant fragments with the compaction layout before splitting leaves.

use super::column_coordinator::ColumnJob;
use crate::writing::shredding::{shred_column, unshred_column};
use dispatch::memory::SlabAllocator;
use dispatch::{OperatorIO, RECORD_BATCH_SIZE, Sender, Unary, UnaryResult, WorkStatus};

#[derive(Default)]
pub(super) struct ColumnShredder {
    /// The output column whose remaining fragments need another worker turn.
    column_in_progress: Option<ColumnJob>,
    /// First fragment in the column that has yet to be checked against the layout.
    next_fragment_index: usize,
    /// Allocate slabs only on workers that actually rewrite documents.
    allocator: Option<SlabAllocator>,
}

impl Unary<ColumnJob, ColumnJob> for ColumnShredder {
    fn consume(
        &mut self,
        column: ColumnJob,
        output: &mut dyn Sender<ColumnJob>,
        _: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let field = column.shredding.schema.field(column.plan.column_index);
        if !crate::is_variant_field(field) {
            output.send(column)?;
            return Ok(());
        }
        self.next_fragment_index = 0;
        self.reshred_fragments(column, output)
    }

    fn run(
        &mut self,
        output: &mut dyn Sender<ColumnJob>,
        _: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        let Some(column) = self.column_in_progress.take() else {
            return Ok(WorkStatus::Pending);
        };
        self.reshred_fragments(column, output)?;
        Ok(WorkStatus::Ran)
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.column_in_progress.is_none()
    }

    fn has_pending_work(&self) -> bool {
        self.column_in_progress.is_some()
    }
}

impl ColumnShredder {
    fn reshred_fragments(
        &mut self,
        mut column: ColumnJob,
        output: &mut dyn Sender<ColumnJob>,
    ) -> UnaryResult<()> {
        let column_index = column.plan.column_index;
        let field = column.shredding.schema.field(column_index);
        let layout = &column.shredding.column_shredding[column_index];
        let mut rows_rewritten = 0;

        // Replace fragments in place so the merge's source indices stay valid.
        // Each decoded fragment fits in one record batch. Yield before the
        // next rewrite would take this turn past that many rows.
        for index in self.next_fragment_index..column.fragments.len() {
            let fragment = &mut column.fragments[index];
            if fragment.data_type() == field.data_type() {
                continue;
            }
            if rows_rewritten > 0 && rows_rewritten + fragment.len() > RECORD_BATCH_SIZE {
                self.next_fragment_index = index;
                self.column_in_progress = Some(column);
                return Ok(());
            }

            rows_rewritten += fragment.len();
            let allocator = self
                .allocator
                .get_or_insert_with(|| SlabAllocator::new(false));
            let plain = unshred_column(fragment, allocator)?;
            *fragment = match layout {
                Some(layout) => shred_column(&plain, layout, allocator)?,
                None => plain,
            };
        }
        output.send(column)?;
        Ok(())
    }
}
