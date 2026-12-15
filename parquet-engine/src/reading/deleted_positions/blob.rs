//! Reading the deleted positions a file has in a blob: the fetcher that
//! reads the blob and the decoder that turns it into the file's positions.

use super::{
    FileClaimer, FileClaimerFactory, ReleasedRowGroupSender, ReleasedRowGroupSenderFactory,
    expect_unread_deletes, fail_to_read, start_gathering,
};
use crate::reading::fetching::FileAwaitingDeletes;
use crate::types::deletes::{DeleteError, DeletedPositionsBlob, UnreadDeletes};
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::io::{OperatorIO, ReadAheadCharge, ReadRequestId, ReadResponse};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{
    Built, BuiltNullary, BuiltUnary, Nullary, NullaryFactory, NullaryResult, OperatorBuildContext,
    Sender, Unary, UnaryFactory, WorkStatus,
};
use std::collections::HashMap;

/// The blob the deleted positions of a claimed file are stored in.
fn expect_blob(file: &FileAwaitingDeletes) -> &DeletedPositionsBlob {
    match expect_unread_deletes(file.deletes()) {
        UnreadDeletes::Blob(blob) => blob,
        UnreadDeletes::ParquetFiles(_) => {
            unreachable!("the file was claimed among those with a blob")
        }
    }
}

/// A claimed file with what it counts against its claimer's read-ahead
/// budget until its row groups are handed on.
struct ClaimedFile {
    file: FileAwaitingDeletes,
    read_ahead_charge: ReadAheadCharge,
}

/// A claimed file with the bytes of its blob of deleted positions.
pub(crate) struct FetchedBlob {
    claimed: ClaimedFile,
    bytes: Vec<u8>,
}

/// Builds one worker's [`DeletedPositionsBlobFetcher`].
pub(crate) struct DeletedPositionsBlobFetcherFactory(pub(crate) FileClaimerFactory);

impl NullaryFactory<FetchedBlob> for DeletedPositionsBlobFetcherFactory {
    type Nullary = DeletedPositionsBlobFetcher;

    /// Runs on the worker thread, where the claimer snapshots which node's
    /// queues are local to the worker.
    fn build_nullary(self, context: &OperatorBuildContext) -> BuiltNullary<Self::Nullary> {
        Built::new(DeletedPositionsBlobFetcher {
            claimer: self.0.build(context),
            in_flight: HashMap::new(),
        })
    }
}

/// Claims the files whose deleted positions are still to be read from a
/// blob, and reads each one's blob.
pub(crate) struct DeletedPositionsBlobFetcher {
    claimer: FileClaimer,
    /// The files whose blobs are on their way.
    in_flight: HashMap<ReadRequestId, ClaimedFile>,
}

impl DeletedPositionsBlobFetcher {
    /// Claim a file while the read-ahead budget has room, and ask for its
    /// blob.
    fn issue_next_read(
        &mut self,
        sender: &mut dyn Sender<FetchedBlob>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        let Some((file, read_ahead_charge)) = self.claimer.claim(io) else {
            return Ok(WorkStatus::Pending);
        };
        let slice = expect_blob(&file).slice.clone();
        let claimed = ClaimedFile {
            file,
            read_ahead_charge,
        };
        if slice.range.len == 0 {
            // The ring is never asked for an empty range.
            let bytes = Vec::new();
            sender.send(FetchedBlob { claimed, bytes })?;
            return Ok(WorkStatus::Ran);
        }
        let open_file = slice
            .file
            .source
            .clone()
            .open_read(slice.file.file.size)
            .map_err(|error| fail_to_read(&slice.file, error))?;
        let id = io
            .read(
                &memory_ctx().page_caches().compressed,
                open_file,
                [slice.range],
            )
            .map_err(|error| Box::new(error) as DeleteError)?;
        self.in_flight.insert(id, claimed);
        Ok(WorkStatus::Ran)
    }
}

impl Nullary<FetchedBlob> for DeletedPositionsBlobFetcher {
    /// The worker's CPU turn: ask for the next blob.
    fn run(
        &mut self,
        sender: &mut dyn Sender<FetchedBlob>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        self.issue_next_read(sender, io)
    }

    fn saturates_available_io(&self) -> bool {
        true
    }

    /// Ask for the next blob ahead of the worker's CPU work, unless this is
    /// a scan that asks only on the CPU turn.
    fn saturate_available_io(
        &mut self,
        sender: &mut dyn Sender<FetchedBlob>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        if !self.claimer.reads_ahead_of_cpu_work {
            return Ok(WorkStatus::Pending);
        }
        self.issue_next_read(sender, io)
    }

    fn process_read_response(
        &mut self,
        sender: &mut dyn Sender<FetchedBlob>,
        _io: &mut OperatorIO,
        response: ReadResponse,
    ) -> NullaryResult<()> {
        let claimed = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown read");
        let bytes = response.into_bytes();
        sender.send(FetchedBlob { claimed, bytes })?;
        Ok(())
    }

    /// A file still to be claimed keeps every worker's fetcher from
    /// finishing: any of them may be the one to claim it.
    fn finish(&mut self, _sender: &mut dyn Sender<FetchedBlob>) -> NullaryResult<bool> {
        Ok(self.claimer.is_empty() && self.in_flight.is_empty())
    }
}

/// Builds one worker's [`DeletedPositionsBlobDecoder`].
pub(crate) struct DeletedPositionsBlobDecoderFactory(pub(crate) ReleasedRowGroupSenderFactory);

impl UnaryFactory<FetchedBlob, QueryRowGroupMetadata> for DeletedPositionsBlobDecoderFactory {
    type Unary = DeletedPositionsBlobDecoder;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(DeletedPositionsBlobDecoder {
            released_row_groups: self.0.build(context),
            allocator: None,
        })
    }
}

/// Decodes each file's blob of deleted positions and hands on the file's row
/// groups, which hold the positions from then on.
pub(crate) struct DeletedPositionsBlobDecoder {
    released_row_groups: ReleasedRowGroupSender,
    /// Carves the ring memory each file's deleted positions are held in.
    allocator: Option<SlabAllocator>,
}

impl Unary<FetchedBlob, QueryRowGroupMetadata> for DeletedPositionsBlobDecoder {
    fn consume(
        &mut self,
        blob: FetchedBlob,
        sender: &mut dyn Sender<QueryRowGroupMetadata>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let FetchedBlob { claimed, bytes } = blob;
        let ClaimedFile {
            file,
            read_ahead_charge,
        } = claimed;
        let deleted = start_gathering(file.deletes(), &mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        (expect_blob(&file).decode)(&bytes, &deleted).map_err(dispatch::UnaryError::Operator)?;
        self.released_row_groups
            .send(file, deleted.finish(), sender)?;
        // The file counts against the budget until its row groups are handed
        // on.
        drop(read_ahead_charge);
        Ok(())
    }
}
