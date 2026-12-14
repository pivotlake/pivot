//! The assembler opens each S3 upload as its first row group arrives. Workers
//! upload parts concurrently. The caller completes the files in parallel.

use super::part_assembler::PartAssembler;
use super::{SortKeyOrderError, encode_columns, shredding_plan, validate_input};
use crate::thrift::footer::FileMetaData;
use crate::types::page_locations::FilePageLocations;
use crate::writing::ROW_GROUP_ROWS;
use crate::{FileRowGroups, ParquetTable, TableColumns, op_err};
use crossbeam_queue::SegQueue;
use dispatch::io::{HttpUploadRequest, OpenFile};
use dispatch::memory::FileBytes;
use dispatch::{
    DataFlowDispatcher, DefaultUnaryFactory, OperatorIO, Sender, Unary, UnaryResult,
    shared_work_queue,
};
use object_storage::{FileRef, ObjectPath, ObjectStore, S3Store, StoreError};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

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
    #[error("missing footer for {0}")]
    MissingFooter(String),
}

/// Compact sorted files into contiguous output row groups. The returned
/// files are stored but remain unpublished until the caller commits them.
pub fn compact_to_s3(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_columns: &[String],
    store: Arc<S3Store>,
    directory: &ObjectPath,
    declared_columns: &TableColumns,
    target_file_bytes: usize,
) -> Result<Vec<FileRowGroups>, MultipartError> {
    validate_input(table, ROW_GROUP_ROWS)?;
    let group_count = (table.total_rows() as usize).div_ceil(ROW_GROUP_ROWS);
    if group_count == 0 {
        return Ok(Vec::new());
    }
    let shredding = shredding_plan::plan_compaction_shredding(dispatcher, table)?;
    let schema = shredding.schema.clone();
    let columns = encode_columns(dispatcher, table, sort_columns, ROW_GROUP_ROWS, shredding)?;

    let workers = dispatcher.worker_count();
    let opened_uploads = Arc::new(SegQueue::new());
    let assembler = PartAssembler::new(
        schema,
        group_count,
        target_file_bytes,
        store.clone(),
        directory.clone(),
        opened_uploads.clone(),
    );
    let receipts = columns
        .chain_on_single_worker(dispatcher.next_worker(), assembler)
        .chain(
            shared_work_queue::<Part>(workers).into_iter().collect(),
            DefaultUnaryFactory::<PartUploader>::create_for_workers(workers),
        )
        .collect();

    // An upload can be open before its first part finishes. Keep all of them
    // for cleanup even if the dataflow failed before returning any receipts.
    let uploads: Vec<_> = std::iter::from_fn(|| opened_uploads.pop()).collect();
    let outcome = (|| {
        let receipts = receipts?;
        let mut files: Vec<_> = (0..uploads.len())
            .map(|_| UploadedParts::default())
            .collect();
        for receipt in receipts {
            let file = &mut files[receipt.file_index];
            file.etags.insert(receipt.number, receipt.etag);
            file.size_bytes += receipt.size_bytes;
            if receipt.trailer.is_some() {
                file.trailer = receipt.trailer;
            }
        }
        parallel_upload_requests(workers, uploads.iter().zip(files), |(upload, file)| {
            let trailer = file
                .trailer
                .ok_or_else(|| MultipartError::MissingFooter(upload.key.as_str().to_owned()))?;
            store.complete_multipart_upload(&upload.key, &upload.id, &file.etags)?;
            Ok(crate::file_row_groups_from_metadata(
                FileRef {
                    path: upload.path.clone(),
                    size: file.size_bytes,
                },
                store.source(&upload.key)?,
                trailer.metadata,
                trailer.page_locations,
                declared_columns,
            )?)
        })
        .into_iter()
        .collect::<Result<Vec<_>, MultipartError>>()
    })();

    if outcome.is_err() {
        // A failed completion can already have created an object. All keys
        // here are unique to this attempt and none have been published.
        parallel_upload_requests(workers, uploads.into_iter(), |upload| {
            if let Err(error) = store.abort_multipart_upload(&upload.key, &upload.id) {
                tracing::warn!(%error,key=%upload.key.as_str(),"could not abort compaction upload");
            }
            if let Err(error) = store.delete(&upload.key) {
                tracing::warn!(%error,key=%upload.key.as_str(),"could not remove uncommitted compaction file");
            }
        });
    }
    outcome
}

/// S3 completion and cleanup calls block. Run them off the dispatch workers,
/// with one result slot per output file so completion order cannot reorder files.
fn parallel_upload_requests<Input: Send, Output: Send>(
    workers: usize,
    files: impl ExactSizeIterator<Item = Input>,
    request: impl Fn(Input) -> Output + Sync,
) -> Vec<Output> {
    if files.len() <= 1 || workers == 1 {
        return files.map(request).collect();
    }
    let concurrency = workers.min(files.len());
    let mut results: Vec<_> = (0..files.len()).map(|_| None).collect();
    let requests = SegQueue::new();
    for pair in files.zip(&mut results) {
        requests.push(pair);
    }
    std::thread::scope(|scope| {
        for _ in 0..concurrency {
            scope.spawn(|| {
                while let Some((file, result)) = requests.pop() {
                    *result = Some(request(file));
                }
            });
        }
    });
    drop(requests);
    results.into_iter().map(Option::unwrap).collect()
}

pub(super) struct Upload {
    store: Arc<S3Store>,
    /// Path relative to the table directory.
    path: ObjectPath,
    /// Full store key used by every request for this file.
    key: ObjectPath,
    /// S3 upload ID shared by every part of this object.
    id: String,
    /// Position of the object in sorted output order.
    file_index: usize,
}

impl Upload {
    pub(super) fn begin(
        store: Arc<S3Store>,
        directory: &ObjectPath,
        file_index: usize,
    ) -> Result<Arc<Self>, StoreError> {
        let path = ObjectPath::new(format!("pivot-{}.parquet", uuid::Uuid::new_v4()));
        let key = directory.resolve(&path);
        let id = store.create_multipart_upload(&key)?;
        Ok(Arc::new(Self {
            store,
            path,
            key,
            id,
            file_index,
        }))
    }
}

pub(super) struct FileTrailer {
    pub metadata: FileMetaData,
    pub page_locations: FilePageLocations,
}

#[derive(Default)]
struct UploadedParts {
    /// Entity tags in S3 part number order.
    etags: BTreeMap<usize, String>,
    size_bytes: u64,
    trailer: Option<FileTrailer>,
}

pub(super) struct Part {
    upload: Arc<Upload>,
    /// One-based S3 part number.
    number: usize,
    bytes: Arc<FileBytes>,
    /// Only the last part carries the metadata used to publish this file.
    pub trailer: Option<FileTrailer>,
}

impl Part {
    pub(super) fn new(upload: &Arc<Upload>, number: usize, bytes: FileBytes) -> Self {
        Self {
            upload: upload.clone(),
            number,
            bytes: Arc::new(bytes),
            trailer: None,
        }
    }
}

struct Receipt {
    /// Position of the object in sorted output order.
    file_index: usize,
    /// One-based S3 part number.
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
            .store
            .upload_part(
                &upload.key,
                &upload.id,
                part.number,
                part.bytes.len() as u64,
            )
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
            .ok_or_else(|| op_err(std::io::Error::other("unknown S3 upload completion")))?;
        let etag = request
            .etag
            .get()
            .cloned()
            .ok_or_else(|| op_err(std::io::Error::other("S3 UploadPart returned no ETag")))?;
        output.send(Receipt {
            file_index: part.upload.file_index,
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
