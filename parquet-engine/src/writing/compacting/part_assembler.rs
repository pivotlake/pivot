//! Assemble row groups in sorted order. Only the current group can send
//! bytes, but upload workers can write many consecutive parts concurrently.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::EncodedColumn;
use super::multipart::{FileTrailer, Part, Upload};
use super::shredding_plan::OutputLayout;
use crate::writing::assembler::{
    AssembledColumnChunk, PARQUET_MAGIC, file_trailer, run_of, write_leaf_chunk,
};
use crate::writing::error::WriteError;
use arrow_schema::SchemaRef;
use crossbeam_queue::SegQueue;
use dispatch::memory::{FileBytes, SlabAllocator};
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult,
};
use dispatch::{WorkStatus, io::HttpUploadRequest};
use object_storage::{ObjectPath, ObjectStore};

const PART_BYTES: usize = 16 * 1024 * 1024;
const MAX_PART_NUMBER: usize = 10_000;

#[derive(Default)]
struct RowGroup {
    /// Encoded bytes waiting for earlier groups to finish.
    buffered: FileBytes,
    /// Total encoded length, including bytes already sent to upload workers.
    byte_length: usize,
    /// Footer chunks by top-level schema index. Bytes can arrive in any order.
    columns: BTreeMap<usize, Vec<AssembledColumnChunk>>,
}

impl RowGroup {
    fn append(&mut self, column: EncodedColumn) -> UnaryResult<usize> {
        let mut chunks = Vec::with_capacity(column.leaves.len());
        let mut bytes = FileBytes::new();
        for leaf in column.leaves {
            let mut chunk = write_leaf_chunk(&mut bytes, leaf)?;
            chunk.rebase(self.byte_length);
            chunks.push(chunk);
        }
        let column_bytes = bytes.len();
        self.byte_length += column_bytes;
        self.buffered.append(bytes);
        if self.columns.insert(column.column_index, chunks).is_some() {
            return Err(WriteError::Schema("duplicate output column".into()).into());
        }
        Ok(column_bytes)
    }
}

struct OutputFile {
    upload: Arc<Upload>,
    /// Bytes left after sending full parts, possibly spanning row groups.
    partial_part: FileBytes,
    /// Part numbers start at one within each file.
    next_part_number: usize,
    /// Compressed size of completed row groups, excluding the file trailer.
    body_bytes: usize,
    /// Length and schema-ordered column chunks for each completed row group.
    groups: Vec<(usize, Vec<AssembledColumnChunk>)>,
}

impl OutputFile {
    fn new(upload: Arc<Upload>, allocator: &mut SlabAllocator) -> Self {
        let mut partial_part = FileBytes::new();
        partial_part.push_slab(run_of(PARQUET_MAGIC, allocator));
        Self {
            upload,
            partial_part,
            next_part_number: 1,
            body_bytes: 0,
            groups: Vec::new(),
        }
    }

    /// A full part can leave even while the current group is still encoding.
    fn append(&mut self, bytes: FileBytes, output: &mut dyn Sender<Part>) -> UnaryResult<()> {
        self.partial_part.append(bytes);
        while self.partial_part.len() >= PART_BYTES {
            // Reserve the final part for any remaining bytes and the footer.
            if self.next_part_number == MAX_PART_NUMBER {
                return Err(WriteError::Schema(
                    "compacted file exceeds multipart upload part limit".into(),
                )
                .into());
            }
            let remainder = self.partial_part.split_off(PART_BYTES);
            let bytes = std::mem::replace(&mut self.partial_part, remainder);
            output.send(Part::new(&self.upload, self.next_part_number, bytes))?;
            self.next_part_number += 1;
        }
        Ok(())
    }

    fn finish(
        mut self,
        schema: &SchemaRef,
        allocator: &mut SlabAllocator,
        output: &mut dyn Sender<Part>,
    ) -> UnaryResult<()> {
        let (trailer, metadata, page_locations) = file_trailer(schema, self.groups, allocator)?;
        self.partial_part.append(trailer);
        let mut last_part = Part::new(&self.upload, self.next_part_number, self.partial_part);
        last_part.trailer = Some(FileTrailer {
            metadata,
            page_locations,
        });
        output.send(last_part)?;
        Ok(())
    }
}

pub(super) struct PartAssembler {
    layout: Arc<OutputLayout>,
    /// Indexed by global output row group, in merged sort order.
    groups: Vec<RowGroup>,
    /// First group whose final size is still unknown.
    next_group: usize,
    /// Encoded bytes in all groups that have not yet moved into an output file.
    buffered_bytes: usize,
    /// Compressed row group bytes to aim for before considering a split.
    target_file_bytes: usize,
    store: Arc<dyn ObjectStore>,
    directory: ObjectPath,
    /// The caller drains these in file order after the dataflow ends, even on error.
    opened_uploads: Arc<SegQueue<Arc<Upload>>>,
    /// The assembler can keep accepting columns until the store returns an ID.
    opening: Option<Arc<Upload>>,
    current_file: Option<OutputFile>,
    allocator: Option<SlabAllocator>,
}

impl PartAssembler {
    pub(super) fn new(
        layout: Arc<OutputLayout>,
        group_count: usize,
        target_file_bytes: usize,
        store: Arc<dyn ObjectStore>,
        directory: ObjectPath,
        opened_uploads: Arc<SegQueue<Arc<Upload>>>,
    ) -> Self {
        Self {
            layout,
            groups: (0..group_count).map(|_| RowGroup::default()).collect(),
            next_group: 0,
            buffered_bytes: 0,
            target_file_bytes,
            store,
            directory,
            opened_uploads,
            opening: None,
            current_file: None,
            allocator: None,
        }
    }

    fn needs_upload(&self) -> bool {
        self.current_file.is_none()
            && self
                .groups
                .get(self.next_group)
                .is_some_and(|group| !group.buffered.is_empty())
    }

    fn start_upload(&mut self, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        if self.opening.is_some() || !self.needs_upload() {
            return Ok(WorkStatus::Pending);
        }
        let upload = Upload::begin(
            self.store.as_ref(),
            &self.directory,
            self.opened_uploads.len(),
            io,
        )?;
        self.opened_uploads.push(upload.clone());
        self.opening = Some(upload);
        Ok(WorkStatus::Ran)
    }

    /// Later groups may already be complete. Drain them until we reach one
    /// that still needs columns, cutting files only between whole groups.
    fn send_ready_parts(
        &mut self,
        output: &mut dyn Sender<Part>,
        end_of_input: bool,
    ) -> UnaryResult<()> {
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        while let Some(group) = self.groups.get_mut(self.next_group) {
            if group.buffered.is_empty() {
                break;
            }
            // After reaching the target, keep the upload open until the
            // remaining groups can fill at least half a file. Even columns
            // from incomplete groups count toward that lower bound.
            if self
                .current_file
                .as_ref()
                .is_some_and(|file| file.body_bytes >= self.target_file_bytes)
            {
                if self.buffered_bytes >= self.target_file_bytes.div_ceil(2) {
                    self.current_file.take().unwrap().finish(
                        self.layout.planned_schema(),
                        allocator,
                        output,
                    )?;
                } else if !end_of_input {
                    break;
                }
                // At end of input a smaller tail stays in the current file.
            }

            let Some(file) = &mut self.current_file else {
                break;
            };
            self.buffered_bytes -= group.buffered.len();
            file.append(std::mem::take(&mut group.buffered), output)?;
            if group.columns.len() < self.layout.declared_schema.fields().len() {
                break;
            }

            let columns = std::mem::take(&mut group.columns)
                .into_values()
                .flatten()
                .collect();
            file.groups.push((group.byte_length, columns));
            file.body_bytes += group.byte_length;
            self.next_group += 1;
        }
        Ok(())
    }
}

impl UnaryFactory<EncodedColumn, Part> for PartAssembler {
    type Unary = Self;
    fn build_unary(self, _: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<EncodedColumn, Part> for PartAssembler {
    fn consume(
        &mut self,
        column: EncodedColumn,
        output: &mut dyn Sender<Part>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let index = column.row_group_index;
        self.buffered_bytes += self.groups[index].append(column)?;
        self.send_ready_parts(output, false)?;
        self.start_upload(io)?;
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        output: &mut dyn Sender<Part>,
        _: HttpUploadRequest,
    ) -> UnaryResult<()> {
        let upload = self
            .opening
            .take()
            .ok_or_else(|| crate::op_err(std::io::Error::other("unexpected upload creation")))?;
        upload.accept_creation()?;
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        self.current_file = Some(OutputFile::new(upload, allocator));
        self.send_ready_parts(output, false)
    }

    // A creation callback can drain a whole file and reach the next one.
    // Only a CPU turn has the I/O handle needed to start another request.
    fn run(&mut self, _: &mut dyn Sender<Part>, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        self.start_upload(io)
    }

    fn has_pending_work(&self) -> bool {
        self.opening.is_some() || self.needs_upload()
    }

    fn finish(&mut self, output: &mut dyn Sender<Part>) -> UnaryResult<bool> {
        self.send_ready_parts(output, true)?;
        if self.next_group != self.groups.len() {
            return Err(
                WriteError::Schema("missing output columns at end of compaction".into()).into(),
            );
        }
        if let Some(file) = self.current_file.take() {
            file.finish(
                self.layout.planned_schema(),
                self.allocator.as_mut().unwrap(),
                output,
            )?;
        }
        Ok(true)
    }
}
