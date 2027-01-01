//! Each worker writes a part at its file offset or sends it as a multipart PUT.
//! The last completion publishes the file locally or submits the final POST.

use super::MultipartError;
use crate::thrift::footer::FileMetaData;
use crate::types::page_locations::FilePageLocations;
use crate::{FileRowGroups, TableColumns, op_err};
use crossbeam_queue::SegQueue;
use dispatch::io::{
    FsWriteRequest, HttpResponseBody, HttpUploadRequest, HttpWrite, LocalFile, OpenFile, RemoteFile,
};
use dispatch::memory::{BUFFER_SIZE, FileBytes, SlabAllocator};
use dispatch::{
    DataFlowDispatcher, DefaultUnaryFactory, OperatorIO, Sender, Unary, UnaryResult, WorkStatus,
};
use object_storage::{DataFileLocation, FileRef};
use object_storage::{MultipartUpload, ObjectPath, ObjectStore};
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

pub(super) struct Upload {
    destination: Destination,
    /// Path relative to the table directory.
    path: ObjectPath,
    /// Full store key, unique to this compaction attempt.
    key: ObjectPath,
    /// Position of this output file in merged row order.
    file_index: usize,
    /// Outstanding writes plus one reservation until the last part is sent.
    remaining_parts: AtomicUsize,
    /// The bytes of the parts made for the files of this compaction that
    /// have not been written or answered for yet. They stay in memory until
    /// then. Shared by all of the compaction's files.
    bytes_in_upload: Arc<AtomicUsize>,
}

enum Destination {
    Local {
        file: LocalFile,
        /// The final part supplies the length and footer, even if it finishes first.
        finished: Box<SegQueue<(u64, FileTrailer)>>,
    },
    Remote(Box<RemoteUpload>),
}

struct RemoteUpload {
    target: MultipartUpload,
    /// A cancelled operator may never receive its HTTP callback. The caller
    /// still needs the upload ID and must wait for any final POST before deleting.
    creation: HttpResponseBody,
    id: OnceLock<String>,
    completion: OnceLock<HttpResponseBody>,
    /// Each worker publishes its result before decrementing the counter.
    receipts: SegQueue<Receipt>,
}

impl RemoteUpload {
    fn id(&self) -> &str {
        self.id
            .get()
            .expect("parts are only emitted after creation")
    }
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
        let destination = match store.sink(&key).map_err(op_err)? {
            DataFileLocation::Remote { url, auth } => {
                let target = MultipartUpload::new(url, auth);
                let creation = io.post(target.create().map_err(op_err)?, FileBytes::new())?;
                Destination::Remote(Box::new(RemoteUpload {
                    target,
                    creation,
                    id: OnceLock::new(),
                    completion: OnceLock::new(),
                    receipts: SegQueue::new(),
                }))
            }
            DataFileLocation::Local(path) => {
                let handle = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .map_err(op_err)?;
                let file = LocalFile::new(handle, &path).map_err(|error| {
                    let _ = store.delete(&key);
                    op_err(error)
                })?;
                Destination::Local {
                    file,
                    finished: Box::default(),
                }
            }
        };
        Ok(Arc::new(Self {
            destination,
            path,
            key,
            file_index,
            remaining_parts: AtomicUsize::new(1),
            bytes_in_upload,
        }))
    }

    pub(super) fn is_local(&self) -> bool {
        matches!(self.destination, Destination::Local { .. })
    }

    fn remote(&self) -> &RemoteUpload {
        let Destination::Remote(remote) = &self.destination else {
            unreachable!("HTTP completion for a local file")
        };
        remote
    }

    pub(super) fn part(self: &Arc<Self>, number: usize, bytes: FileBytes) -> Part {
        // Count this write before another worker can receive the part.
        self.remaining_parts.fetch_add(1, Ordering::Relaxed);
        self.bytes_in_upload
            .fetch_add(bytes.len(), Ordering::Relaxed);
        Part {
            upload: self.clone(),
            number,
            bytes: Arc::new(bytes),
            trailer: None,
        }
    }

    pub(super) fn last_part(
        self: &Arc<Self>,
        number: usize,
        bytes: FileBytes,
        trailer: FileTrailer,
    ) -> Part {
        // This write uses the reservation made when the file was opened.
        self.bytes_in_upload
            .fetch_add(bytes.len(), Ordering::Relaxed);
        Part {
            upload: self.clone(),
            number,
            bytes: Arc::new(bytes),
            trailer: Some(Box::new(trailer)),
        }
    }

    /// Take a part that has finished uploading, `bytes` long, off
    /// `bytes_in_upload`. The part assembler reads no more spilled bytes back
    /// while too many are in upload, so wake its worker to look again.
    fn finish_part_upload(&self, bytes: usize) {
        self.bytes_in_upload.fetch_sub(bytes, Ordering::Relaxed);
        dispatch::waker::waker_set().notify_all();
    }

    pub(super) fn accept_creation(&self) -> UnaryResult<()> {
        let body = self.remote().creation.try_recv().map_err(op_err)?;
        let id = MultipartUpload::upload_id(&body).map_err(op_err)?;
        self.remote()
            .id
            .set(id)
            .map_err(|_| op_err(std::io::Error::other("duplicate upload ID")))?;
        Ok(())
    }

    /// Called off the workers after the original flow has stopped. A request
    /// can still land on the ring after cancellation. Its response channel
    /// closes on transport failure, even if its operator no longer exists.
    pub(super) fn cleanup(&self, dispatcher: &DataFlowDispatcher, store: &dyn ObjectStore) {
        if let Destination::Remote(remote) = &self.destination {
            let id = remote.id.get().cloned().or_else(|| {
                remote
                    .creation
                    .recv()
                    .ok()
                    .and_then(|body| MultipartUpload::upload_id(&body).ok())
            });
            let Some(id) = id else { return };
            if let Some(completion) = remote.completion.get() {
                let _ = completion.recv();
            }
            if let Err(error) = self.abort(dispatcher, &id) {
                tracing::warn!(%error,key=%self.key.as_str(),"could not abort compaction upload");
            }
        }
        if let Err(error) = store.delete(&self.key) {
            tracing::warn!(%error,key=%self.key.as_str(),"could not remove uncommitted compaction file");
        }
    }

    fn abort(&self, dispatcher: &DataFlowDispatcher, id: &str) -> Result<(), MultipartError> {
        let request = self.remote().target.abort(id)?;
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

pub(super) struct Part {
    upload: Arc<Upload>,
    /// One-based position in the multipart file.
    number: usize,
    bytes: Arc<FileBytes>,
    /// Only the final part carries the footer needed to publish the file.
    trailer: Option<Box<FileTrailer>>,
}

struct Receipt {
    /// One-based part number paired with the ETag returned by the store.
    number: usize,
    etag: String,
    size_bytes: u64,
    trailer: Option<Box<FileTrailer>>,
}

pub(super) struct CompletedFile {
    pub upload: Arc<Upload>,
    pub size_bytes: u64,
    pub trailer: FileTrailer,
}

#[derive(Default)]
pub(super) struct PartUploader {
    /// Writes keyed by the allocation shared with the dispatch request.
    in_flight: HashMap<usize, Part>,
    /// PUT callbacks have no I/O handle. Submit their POSTs from run().
    ready_to_complete: Vec<Arc<Upload>>,
    /// Completion POSTs keyed by the full request path and query.
    completing: HashMap<String, CompletedFile>,
    allocator: Option<SlabAllocator>,
}

impl Unary<Part, CompletedFile> for PartUploader {
    fn consume(
        &mut self,
        part: Part,
        _: &mut dyn Sender<CompletedFile>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        match &part.upload.destination {
            Destination::Local { file, .. } => {
                let offset = (part.number - 1) as u64 * super::part_assembler::PART_BYTES as u64;
                io.write_at(file.clone(), offset, part.bytes.clone())?;
            }
            Destination::Remote(upload) => {
                let remote = upload
                    .target
                    .part(upload.id(), part.number, part.bytes.len() as u64)
                    .map_err(op_err)?;
                io.write(OpenFile::Remote(Arc::new(remote)), part.bytes.clone())?;
            }
        }
        self.in_flight
            .insert(Arc::as_ptr(&part.bytes) as usize, part);
        Ok(())
    }

    fn process_fs_write_response(
        &mut self,
        output: &mut dyn Sender<CompletedFile>,
        request: FsWriteRequest,
    ) -> UnaryResult<()> {
        let part = self
            .in_flight
            .remove(&(Arc::as_ptr(&request.data) as usize))
            .ok_or_else(|| op_err(std::io::Error::other("unknown local part completion")))?;
        part.upload.finish_part_upload(part.bytes.len());
        let upload = part.upload;
        let Destination::Local { finished, .. } = &upload.destination else {
            unreachable!("file completion for a remote upload")
        };
        if let Some(trailer) = part.trailer {
            finished.push((request.offset + request.data.len() as u64, *trailer));
        }
        if upload.remaining_parts.fetch_sub(1, Ordering::AcqRel) == 1 {
            let (size_bytes, trailer) = finished
                .pop()
                .ok_or_else(|| op_err(std::io::Error::other("missing local file footer")))?;
            output.send(CompletedFile {
                upload,
                size_bytes,
                trailer,
            })?;
        }
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        output: &mut dyn Sender<CompletedFile>,
        request: HttpUploadRequest,
    ) -> UnaryResult<()> {
        if matches!(request.write, HttpWrite::Post(_)) {
            let file = self
                .completing
                .remove(request.remote.request_target())
                .ok_or_else(|| op_err(std::io::Error::other("unknown multipart completion")))?;
            let response = file
                .upload
                .remote()
                .completion
                .get()
                .unwrap()
                .try_recv()
                .map_err(op_err)?;
            MultipartUpload::check_completion(&response).map_err(op_err)?;
            output.send(file)?;
            return Ok(());
        }

        let part = self
            .in_flight
            .remove(&(Arc::as_ptr(&request.data) as usize))
            .ok_or_else(|| op_err(std::io::Error::other("unknown part upload completion")))?;
        let etag = request
            .etag()
            .map(str::to_owned)
            .ok_or_else(|| op_err(std::io::Error::other("UploadPart returned no ETag")))?;
        part.upload.finish_part_upload(part.bytes.len());
        let upload = part.upload;
        upload.remote().receipts.push(Receipt {
            number: part.number,
            size_bytes: part.bytes.len() as u64,
            etag,
            trailer: part.trailer,
        });
        // Only the worker that observes 1 can drain the receipts. The final
        // part may have finished before any of the other PUTs.
        if upload.remaining_parts.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.ready_to_complete.push(upload);
        }
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.ready_to_complete.is_empty()
    }

    fn run(
        &mut self,
        _: &mut dyn Sender<CompletedFile>,
        io: &mut OperatorIO,
        _worker_is_on_query: bool,
    ) -> UnaryResult<WorkStatus> {
        let Some(upload) = self.ready_to_complete.pop() else {
            return Ok(WorkStatus::Pending);
        };
        let mut etags = BTreeMap::new();
        let mut size_bytes = 0;
        let mut trailer = None;
        while let Some(receipt) = upload.remote().receipts.pop() {
            etags.insert(receipt.number, receipt.etag);
            size_bytes += receipt.size_bytes;
            if let Some(final_trailer) = receipt.trailer {
                trailer = Some(*final_trailer);
            }
        }
        let trailer = trailer.ok_or_else(|| op_err(std::io::Error::other("missing final part")))?;
        let (remote, body) = upload
            .remote()
            .target
            .complete(upload.remote().id(), &etags)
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
            .remote()
            .completion
            .set(response)
            .map_err(|_| op_err(std::io::Error::other("duplicate completion request")))?;
        self.completing.insert(
            target,
            CompletedFile {
                upload,
                size_bytes,
                trailer,
            },
        );
        Ok(WorkStatus::Ran)
    }

    fn has_pending_work(&self) -> bool {
        !self.in_flight.is_empty()
            || !self.ready_to_complete.is_empty()
            || !self.completing.is_empty()
    }
}

/// Rebuild table metadata from the encoded footers in merge order. This
/// avoids reading the completed files back from object storage.
pub(super) fn output_files(
    mut completed: Vec<CompletedFile>,
    upload_count: usize,
    store: &dyn ObjectStore,
    declared_columns: &TableColumns,
) -> Result<Vec<FileRowGroups>, MultipartError> {
    completed.sort_unstable_by_key(|file| file.upload.file_index);
    if completed.len() != upload_count {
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
}
