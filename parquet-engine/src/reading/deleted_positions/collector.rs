//! The stage that takes the deleted positions out of each batch decoded of
//! a delete file, into those of the data file they are deleted from.

use super::decoding_delete_files::{DecodingDeleteFile, DecodingDeleteFiles};
use crate::reading::fetching::{ScanDeleteQueues, ScanDeleteQueuesFactory};
use crate::reading::record_batch_metadata::global_row_group;
use crate::types::requests::RowGroupBuffer;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use dispatch::io::OperatorIO;
use dispatch::memory::SlabAllocator;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

/// Builds one worker's [`DeletedPositionsCollector`].
pub(crate) struct DeletedPositionsCollectorFactory {
    pub(crate) delete_queues: ScanDeleteQueuesFactory,
    pub(crate) decoding_delete_files: Arc<DecodingDeleteFiles>,
}

impl UnaryFactory<RecordBatch, RowGroupBuffer> for DeletedPositionsCollectorFactory {
    type Unary = DeletedPositionsCollector;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(DeletedPositionsCollector {
            latest_delete_file: None,
            delete_queues: self.delete_queues.build(),
            decoding_delete_files: self.decoding_delete_files,
            allocator: None,
        })
    }
}

/// Takes the deleted positions out of each batch a
/// [`Decoder`](crate::reading::decoding::Decoder) decoded of a delete file,
/// into those of the data file they are deleted from. A batch names its
/// delete file, by the id the scan's [`DecodingDeleteFiles`] gave it, in the
/// column the decoder adds after the delete file's own (see
/// [`global_row_group`]), and holds at least one row: a decoder sends no
/// batch without one. It sends nothing on: the row groups of a data file
/// whose positions are all gathered are queued for the scan's fetchers.
pub(crate) struct DeletedPositionsCollector {
    /// The delete file of the latest batch, with its id: a worker mostly
    /// takes one delete file's batches one after another. `None` before the
    /// first batch and once this worker collects the delete file's last
    /// row.
    ///
    /// The reference is weak, so that a worker that collected an earlier
    /// batch of a delete file keeps neither it nor the positions gathered
    /// for its data file alive once another worker collects its last row.
    latest_delete_file: Option<(usize, Weak<DecodingDeleteFile>)>,
    delete_queues: ScanDeleteQueues,
    decoding_delete_files: Arc<DecodingDeleteFiles>,
    /// Carves the ring memory each data file's deleted positions are held
    /// in.
    allocator: Option<SlabAllocator>,
}

impl DeletedPositionsCollector {
    /// The delete file of `delete_file_id`, which a batch just named.
    fn find_delete_file(&mut self, delete_file_id: usize) -> Arc<DecodingDeleteFile> {
        match &self.latest_delete_file {
            Some((latest_id, delete_file)) if *latest_id == delete_file_id => {
                // A batch of the delete file is yet to be collected, so it
                // has a row left and is still among the scan's decoding
                // delete files.
                delete_file
                    .upgrade()
                    .expect("a delete file with a row left to collect is still being decoded")
            }
            _ => {
                let delete_file = self.decoding_delete_files.get(delete_file_id);
                self.latest_delete_file = Some((delete_file_id, Arc::downgrade(&delete_file)));
                delete_file
            }
        }
    }
}

impl Unary<RecordBatch, RowGroupBuffer> for DeletedPositionsCollector {
    fn consume(
        &mut self,
        batch: RecordBatch,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let delete_file_id = global_row_group(&batch)
            .values()
            .as_primitive::<UInt32Type>()
            .value(0) as usize;
        let delete_file = self.find_delete_file(delete_file_id);
        let bitmap_builder = delete_file
            .shared_deleted_positions
            .get_or_create_bitmap_builder(&mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        (delete_file.collect)(&batch, bitmap_builder).map_err(dispatch::UnaryError::Operator)?;
        // The positions are collected before their rows count as such, so
        // every position is in before the data file's row groups are
        // queued: the last row of the last of the data file's delete files
        // queues them.
        let rows = batch.num_rows();
        if delete_file.rows_left.fetch_sub(rows, Ordering::AcqRel) == rows {
            self.latest_delete_file = None;
            self.decoding_delete_files.remove(delete_file_id);
            delete_file
                .shared_deleted_positions
                .count_delete_file_as_collected(&self.delete_queues, &mut self.allocator)
                .map_err(dispatch::UnaryError::Operator)?;
        }
        Ok(())
    }
}
