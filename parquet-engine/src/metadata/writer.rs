//! Terminal (write) stage: the fan-in side of the dataflow. Every worker's
//! [`FileRowGroups`] arrives on one selected worker, which accumulates them and
//! hands the complete vector to the staging closure. The other workers receive
//! nothing and no-op. Emits no rows.

use super::FileRowGroups;
use arrow_array::RecordBatch;
use dispatch::OperatorBuildContext;
use dispatch::{Built, BuiltUnary};
use dispatch::{Sender, Unary, UnaryFactory};
use std::mem;

/// Per-worker factory for [`FileRowGroupsSink`]. Only the selected worker's
/// factory carries the staging closure.
pub(super) struct FileRowGroupsSinkFactory<C> {
    stage: Option<C>,
}

impl<C> FileRowGroupsSinkFactory<C> {
    pub(super) fn new(stage: Option<C>) -> Self {
        Self { stage }
    }
}

impl<C> UnaryFactory<FileRowGroups, RecordBatch> for FileRowGroupsSinkFactory<C>
where
    C: FnOnce(Vec<FileRowGroups>) + Send + 'static,
{
    type Unary = FileRowGroupsSink<C>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<FileRowGroupsSink<C>> {
        Built::new(FileRowGroupsSink {
            files: vec![],
            stage: self.stage,
        })
    }
}

pub(super) struct FileRowGroupsSink<C> {
    files: Vec<FileRowGroups>,
    /// `Some` only on the receiving worker; `take`n so staging runs once even
    /// if `finish` is called more than once.
    stage: Option<C>,
}

impl<C> Unary<FileRowGroups, RecordBatch> for FileRowGroupsSink<C>
where
    C: FnOnce(Vec<FileRowGroups>) + Send + 'static,
{
    fn consume(
        &mut self,
        file: FileRowGroups,
        _sender: &mut dyn Sender<RecordBatch>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        self.files.push(file);
        Ok(())
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RecordBatch>) -> dispatch::UnaryResult<bool> {
        if let Some(stage) = self.stage.take() {
            stage(mem::take(&mut self.files));
        }
        Ok(true)
    }
}
