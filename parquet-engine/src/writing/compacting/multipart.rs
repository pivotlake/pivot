//! Create, upload and complete files on dispatch's HTTP engine. The caller
//! publishes the results in file order only after every completion succeeds.

use super::part_assembler::PartAssembler;
use super::shredding_plan::OutputLayout;
use super::{SortKeyOrderError, encode_columns, validate_input};
use crate::thrift::footer::FileMetaData;
use crate::types::page_locations::FilePageLocations;
use crate::writing::ROW_GROUP_ROWS;
use crate::{FileRowGroups, ParquetTable, TableColumns, op_err};
use crossbeam_queue::SegQueue;
use dispatch::io::{HttpResponseBody, HttpUploadRequest, OpenFile, RemoteFile};
use dispatch::memory::{BUFFER_SIZE, FileBytes, SlabAllocator};
use dispatch::{
    DataFlowDispatcher, DefaultUnaryFactory, OperatorIO, Sender, Unary, UnaryResult,
    shared_work_queue_waking_io_waiters,
};
use object_storage::{FileRef, MultipartUpload, ObjectPath, ObjectStore, StoreError};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

#[derive(Debug, thiserror::Error)]
pub enum MultipartError {
    #[error(transparent)]
    Plan(#[from] SortKeyOrderError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Pipeline(#[from] dispatch::DataFlowError),
    #[error(transparent)]
    Footer(#[from] crate::ParquetTableError),
    #[error("missing multipart completion for an output file")]
    MissingCompletion,
}

/// Compact sorted files into contiguous output row groups. The returned
/// files are stored but remain unpublished until the caller commits them.
///
/// Encoded row groups wait for the groups before them to reach their file.
/// Once more than `max_bytes_buffered_in_memory` of them wait in memory, the
/// oldest of them wait in the pool's spill directory instead. A pool without
/// a spill directory keeps them all in memory.
#[allow(clippy::too_many_arguments)] // one call per merge; each piece is needed
pub fn compact_to_object_store(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_columns: &[String],
    store: Arc<dyn ObjectStore>,
    directory: &ObjectPath,
    declared_columns: &TableColumns,
    target_file_bytes: usize,
    max_bytes_buffered_in_memory: usize,
) -> Result<Vec<FileRowGroups>, MultipartError> {
    validate_input(table, ROW_GROUP_ROWS)?;
    let group_count = (table.total_rows() as usize).div_ceil(ROW_GROUP_ROWS);
    if group_count == 0 {
        return Ok(Vec::new());
    }
    let layout = OutputLayout::start(table)?;
    let opened_uploads = Arc::new(SegQueue::new());
    // The sample for the output layout is read while the sort keys are read
    // and merged: neither waits for the other's answer from the store.
    let completed = std::thread::scope(|scope| {
        let sampling = layout
            .is_unplanned()
            .then(|| scope.spawn(|| layout.sample_and_plan(dispatcher, table)));
        let completed = (|| {
            let columns = encode_columns(
                dispatcher,
                table,
                sort_columns,
                ROW_GROUP_ROWS,
                layout.clone(),
            )?;
            let workers = dispatcher.worker_count();
            let assembler = PartAssembler::new(
                layout.clone(),
                group_count,
                target_file_bytes,
                max_bytes_buffered_in_memory,
                dispatcher.spill_directory().cloned(),
                store.clone(),
                directory.clone(),
                opened_uploads.clone(),
            );
            let completed = columns
                .chain_on_single_worker(dispatcher.next_worker(), assembler)
                .chain(
                    shared_work_queue_waking_io_waiters::<Part>(workers)
                        .into_iter()
                        .collect(),
                    DefaultUnaryFactory::<PartUploader>::create_for_workers(workers),
                )
                .chain_on_single_worker(
                    dispatcher.next_worker(),
                    DefaultUnaryFactory::<MultipartCompleter>::new(),
                )
                .collect()?;
            Ok::<_, MultipartError>(completed)
        })();
        // A sample that could not be read fails the columns waiting for its
        // layout, and its own error says why.
        match sampling.map(|sampling| sampling.join()) {
            Some(Ok(Err(error))) => Err(error.into()),
            Some(Err(panic)) => std::panic::resume_unwind(panic),
            Some(Ok(Ok(()))) | None => completed,
        }
    });

    let uploads: Vec<_> = std::iter::from_fn(|| opened_uploads.pop()).collect();
    let outcome = (|| {
        let mut completed = completed?;
        completed.sort_unstable_by_key(|file| file.upload.file_index);
        if completed.len() != uploads.len() {
            return Err(MultipartError::MissingCompletion);
        }
        completed
            .into_iter()
            .map(|file| {
                Ok(crate::file_row_groups_from_metadata(
                    FileRef {
                        path: file.upload.path.clone(),
                        size: file.size_bytes,
                    },
                    store.source(&file.upload.key)?,
                    file.trailer.metadata,
                    file.trailer.page_locations,
                    declared_columns,
                )?)
            })
            .collect::<Result<Vec<_>, MultipartError>>()
    })();

    if outcome.is_err() {
        for upload in uploads {
            upload.cleanup(dispatcher, store.as_ref());
        }
    }
    outcome
}

pub(super) struct Upload {
    target: MultipartUpload,
    /// Path relative to the table directory.
    path: ObjectPath,
    /// Full store key, unique to this compaction attempt.
    key: ObjectPath,
    /// Position of this output file in merged row order.
    file_index: usize,
    /// A cancelled operator may never receive its HTTP callback. The caller
    /// still needs the upload ID and must wait for any final POST before deleting.
    creation: HttpResponseBody,
    id: OnceLock<String>,
    completion: OnceLock<HttpResponseBody>,
    /// The bytes of the parts made for the uploads of this compaction that
    /// the store has not answered for yet. They stay in memory until it
    /// has. Shared by all of the compaction's uploads.
    bytes_in_upload: Arc<AtomicUsize>,
}

impl Upload {
    pub(super) fn begin(
        store: &dyn ObjectStore,
        directory: &ObjectPath,
        file_index: usize,
        bytes_in_upload: Arc<AtomicUsize>,
        io: &mut OperatorIO,
    ) -> UnaryResult<Arc<Self>> {
        let path = ObjectPath::new(format!("pivot-{}.parquet", uuid::Uuid::new_v4()));
        let key = directory.resolve(&path);
        let target = MultipartUpload::new(store, &key).map_err(op_err)?;
        let creation = io.post(target.create().map_err(op_err)?, FileBytes::new())?;
        Ok(Arc::new(Self {
            target,
            path,
            key,
            file_index,
            creation,
            id: OnceLock::new(),
            completion: OnceLock::new(),
            bytes_in_upload,
        }))
    }

    pub(super) fn accept_creation(&self) -> UnaryResult<()> {
        let body = self.creation.try_recv().map_err(op_err)?;
        let id = MultipartUpload::upload_id(&body).map_err(op_err)?;
        self.id
            .set(id)
            .map_err(|_| op_err(std::io::Error::other("duplicate upload ID")))?;
        Ok(())
    }

    fn id(&self) -> &str {
        self.id
            .get()
            .expect("parts are only emitted after creation")
    }

    /// Called off the workers after the original flow has stopped. A request
    /// can still land on the ring after cancellation. Its response channel
    /// closes on transport failure, even if its operator no longer exists.
    fn cleanup(&self, dispatcher: &DataFlowDispatcher, store: &dyn ObjectStore) {
        let id = self.id.get().cloned().or_else(|| {
            self.creation
                .recv()
                .ok()
                .and_then(|body| MultipartUpload::upload_id(&body).ok())
        });
        let Some(id) = id else { return };
        if let Some(completion) = self.completion.get() {
            let _ = completion.recv();
        }
        if let Err(error) = self.abort(dispatcher, &id) {
            tracing::warn!(%error,key=%self.key.as_str(),"could not abort compaction upload");
        }
        if let Err(error) = store.delete(&self.key) {
            tracing::warn!(%error,key=%self.key.as_str(),"could not remove uncommitted compaction file");
        }
    }

    fn abort(&self, dispatcher: &DataFlowDispatcher, id: &str) -> Result<(), MultipartError> {
        let request = self.target.abort(id)?;
        dispatch::values_input(dispatcher, vec![request])
            .chain_on_single_worker(
                dispatcher.next_worker(),
                DefaultUnaryFactory::<AbortUpload>::new(),
            )
            .collect()?;
        Ok(())
    }
}

/// Each abort gets its own flow so one failed DELETE cannot cancel cleanup
/// of the remaining files.
#[derive(Default)]
struct AbortUpload {
    in_flight: bool,
}

impl Unary<RemoteFile, ()> for AbortUpload {
    fn consume(
        &mut self,
        request: RemoteFile,
        _: &mut dyn Sender<()>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        io.delete(request)?;
        self.in_flight = true;
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        _: &mut dyn Sender<()>,
        _: HttpUploadRequest,
    ) -> UnaryResult<()> {
        self.in_flight = false;
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.in_flight
    }
}

pub(super) struct FileTrailer {
    pub metadata: FileMetaData,
    pub page_locations: FilePageLocations,
}

#[derive(Default)]
struct UploadedParts {
    /// Entity tags in part number order.
    etags: BTreeMap<usize, String>,
    /// The trailer's part number tells us how many receipts to wait for.
    part_count: Option<usize>,
    size_bytes: u64,
    trailer: Option<FileTrailer>,
}

pub(super) struct Part {
    upload: Arc<Upload>,
    /// One-based part number.
    number: usize,
    bytes: Arc<FileBytes>,
    /// Only the last part carries the metadata used to publish this file.
    pub trailer: Option<FileTrailer>,
}

impl Part {
    pub(super) fn new(upload: &Arc<Upload>, number: usize, bytes: FileBytes) -> Self {
        upload
            .bytes_in_upload
            .fetch_add(bytes.len(), Ordering::Relaxed);
        Self {
            upload: upload.clone(),
            number,
            bytes: Arc::new(bytes),
            trailer: None,
        }
    }
}

struct Receipt {
    upload: Arc<Upload>,
    /// One-based part number.
    number: usize,
    size_bytes: u64,
    etag: String,
    trailer: Option<FileTrailer>,
}

#[derive(Default)]
struct PartUploader {
    /// Each request and its completion share the same FileBytes allocation.
    in_flight: HashMap<usize, Part>,
}

impl Unary<Part, Receipt> for PartUploader {
    fn consume(
        &mut self,
        part: Part,
        _: &mut dyn Sender<Receipt>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let upload = &part.upload;
        let remote = upload
            .target
            .part(upload.id(), part.number, part.bytes.len() as u64)
            .map_err(op_err)?;
        io.write(OpenFile::Remote(Arc::new(remote)), part.bytes.clone())?;
        self.in_flight
            .insert(Arc::as_ptr(&part.bytes) as usize, part);
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        output: &mut dyn Sender<Receipt>,
        request: HttpUploadRequest,
    ) -> UnaryResult<()> {
        let part = self
            .in_flight
            .remove(&(Arc::as_ptr(&request.data) as usize))
            .ok_or_else(|| op_err(std::io::Error::other("unknown part upload completion")))?;
        let etag = request
            .etag()
            .map(str::to_owned)
            .ok_or_else(|| op_err(std::io::Error::other("UploadPart returned no ETag")))?;
        part.upload
            .bytes_in_upload
            .fetch_sub(part.bytes.len(), Ordering::Relaxed);
        // The part assembler may be waiting for this to read more bytes
        // back, on a worker that is asleep.
        dispatch::waker::waker_set().notify_all();
        output.send(Receipt {
            upload: part.upload,
            number: part.number,
            size_bytes: part.bytes.len() as u64,
            etag,
            trailer: part.trailer,
        })?;
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        !self.in_flight.is_empty()
    }
}

struct CompletedFile {
    upload: Arc<Upload>,
    size_bytes: u64,
    trailer: FileTrailer,
}

#[derive(Default)]
struct MultipartCompleter {
    /// Receipts grouped by the output file's position in sorted order.
    files: HashMap<usize, UploadedParts>,
    /// Files waiting for their final POST, keyed by the exact URL path and query.
    completing: HashMap<String, CompletedFile>,
    allocator: Option<SlabAllocator>,
}

impl Unary<Receipt, CompletedFile> for MultipartCompleter {
    fn consume(
        &mut self,
        receipt: Receipt,
        _: &mut dyn Sender<CompletedFile>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let upload = receipt.upload;
        let file = self.files.entry(upload.file_index).or_default();
        file.etags.insert(receipt.number, receipt.etag);
        file.size_bytes += receipt.size_bytes;
        if receipt.trailer.is_some() {
            file.part_count = Some(receipt.number);
            file.trailer = receipt.trailer;
        }
        if file.part_count != Some(file.etags.len()) {
            return Ok(());
        }

        let file = self.files.remove(&upload.file_index).unwrap();
        let (remote, body) = upload
            .target
            .complete(upload.id(), &file.etags)
            .map_err(op_err)?;
        let target = remote.request_target().to_owned();
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let mut bytes = FileBytes::new();
        for chunk in body.as_bytes().chunks(BUFFER_SIZE) {
            bytes.push_slab(crate::writing::assembler::run_of(chunk, allocator));
        }
        let response = io.post(remote, bytes)?;
        upload
            .completion
            .set(response)
            .map_err(|_| op_err(std::io::Error::other("duplicate completion request")))?;
        self.completing.insert(
            target,
            CompletedFile {
                upload,
                size_bytes: file.size_bytes,
                trailer: file.trailer.expect("the last part carries the trailer"),
            },
        );
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        output: &mut dyn Sender<CompletedFile>,
        request: HttpUploadRequest,
    ) -> UnaryResult<()> {
        let file = self
            .completing
            .remove(request.remote.request_target())
            .ok_or_else(|| op_err(std::io::Error::other("unknown multipart completion")))?;
        let response = file
            .upload
            .completion
            .get()
            .unwrap()
            .try_recv()
            .map_err(op_err)?;
        MultipartUpload::check_completion(&response).map_err(op_err)?;
        output.send(file)?;
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        !self.completing.is_empty()
    }

    fn finish(&mut self, _: &mut dyn Sender<CompletedFile>) -> UnaryResult<bool> {
        if !self.files.is_empty() {
            return Err(op_err(std::io::Error::other("missing multipart receipts")));
        }
        Ok(true)
    }
}
