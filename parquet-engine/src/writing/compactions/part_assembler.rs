//! Assemble row groups in sorted order. Only the current group can send
//! bytes, but upload workers can write many consecutive parts concurrently.
//!
//! The encoded bytes of later groups wait for their turn. Once more of them
//! wait in memory than the assembler is allowed, those of the groups whose
//! turn is furthest wait in a spill file instead, and are read back as
//! their group's turn nears.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::CompactionSize;
use super::column_encoder::ColumnPage;
use super::multipart::{FileTrailer, Part, Upload};
use super::shredding_plan::OutputLayout;
use crate::writing::assembler::{
    AssembledColumnChunk, PARQUET_MAGIC, file_trailer, run_of, write_leaf_chunk,
};
use crate::writing::error::WriteError;
use crate::writing::types::{EncodedLeaf, EncodedPage};
use arrow_schema::SchemaRef;
use crossbeam_queue::SegQueue;
use dispatch::io::{FsWriteRequest, HttpUploadRequest, LocalFile, OpenFile};
use dispatch::memory::{FileBytes, SPILL_BLOCK_SIZE, SlabAllocator, memory_ctx};
use dispatch::{
    Built, BuiltUnary, FileRange, OperatorBuildContext, OperatorIO, ReadRequestId, ReadResponse,
    Sender, SpillDirectory, Unary, UnaryFactory, UnaryResult, WorkStatus, WriteRequestId,
};
use object_storage::{ObjectPath, ObjectStore};

pub(super) const PART_BYTES: usize = 16 * 1024 * 1024;
const MAX_PART_NUMBER: usize = 10_000;

/// Spilled bytes read back ahead of the group whose turn it is, so that the
/// groups after it go into the file without each waiting for its own read.
/// Never more than may wait in memory. The bytes the store has not answered
/// for yet count too: the disk can give bytes back faster than the store
/// takes them, and they would pile up in memory on their way out.
const RELOAD_AHEAD_BYTES: usize = 256 * 1024 * 1024;

/// How far below what may wait in memory a spill takes the waiting bytes, so
/// that the bytes go to the file in runs of this size and not a column at a
/// time.
const SPILL_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Where encoded bytes wait on disk for their row group's turn.
struct SpillFile {
    file: LocalFile,
    /// Where the next write goes: past everything written, on a block boundary.
    end: usize,
}

impl SpillFile {
    /// Write `bytes` at the end of the file. Direct IO takes whole blocks of
    /// block-aligned memory and encoded pages are neither, so the bytes are
    /// copied into slabs that are. Returns where the bytes are in the file
    /// and the write that carries them there.
    fn append(
        &mut self,
        bytes: FileBytes,
        allocator: &mut SlabAllocator,
        io: &mut OperatorIO,
    ) -> UnaryResult<(FileRange, WriteRequestId)> {
        let extent = FileRange::new(self.end, bytes.len());
        let blocks =
            FileBytes::copy_from_runs(bytes.runs(), bytes.len(), SPILL_BLOCK_SIZE, allocator);
        // The file's copy is complete, so the pages can give their memory back.
        drop(bytes);
        let offset = self.end as u64;
        self.end += blocks.len();
        let write = io.write_at(self.file.clone(), offset, Arc::new(blocks))?;
        Ok((extent, write))
    }
}

/// Page workers can finish in any order. Page zero of each leaf tells us
/// how many more pages to expect before we can write the column.
#[derive(Default)]
struct PendingColumn {
    /// Footer fields by primitive leaf index.
    leaves: BTreeMap<usize, EncodedLeaf>,
    /// Total leaves in the column, known once any first page arrives.
    expected_leaves: usize,
    /// Total pages across leaves whose first page has arrived.
    expected_pages: usize,
    /// Encoded pages sorted by leaf index and then page number.
    pages: BTreeMap<(usize, usize), EncodedPage>,
}

impl PendingColumn {
    fn add(&mut self, column_page: ColumnPage) {
        let position = column_page.position;
        if let Some(metadata) = position.metadata {
            self.expected_leaves = metadata.leaf_count;
            self.expected_pages += metadata.page_count;
            self.leaves.insert(position.leaf_index, metadata.leaf);
        }
        self.pages
            .insert((position.leaf_index, position.page_index), column_page.page);
    }

    fn is_complete(&self) -> bool {
        self.expected_leaves != 0
            && self.leaves.len() == self.expected_leaves
            && self.pages.len() == self.expected_pages
    }

    fn into_leaves(self) -> impl Iterator<Item = EncodedLeaf> {
        let mut pages = self.pages.into_iter().peekable();
        self.leaves.into_iter().map(move |(leaf_index, metadata)| {
            let mut leaf_pages = Vec::new();
            while let Some((_, page)) = pages.next_if(|((index, _), _)| *index == leaf_index) {
                leaf_pages.push(page);
            }
            metadata.with_pages(leaf_pages)
        })
    }
}

/// A group's consecutive column bytes go into the output file in schema
/// order: `reloaded`, then the bytes a read in flight brings back, then
/// `spilled`, then `buffered`.
#[derive(Default)]
struct RowGroup {
    /// Columns awaiting pages or an earlier column, keyed by top-level schema index.
    pending_columns: BTreeMap<usize, PendingColumn>,
    /// First top-level column not yet written into the row group.
    next_column: usize,
    /// Bytes read back from the spill file.
    reloaded: FileBytes,
    /// Whether a read is in flight for bytes that were in `spilled`.
    is_reloading: bool,
    /// Where the bytes still on disk are in the spill file.
    spilled: Vec<FileRange>,
    /// Writes to the spill file yet to land. The bytes in `spilled` can be
    /// read back only once all of them have.
    spill_writes_in_flight: usize,
    /// Consecutive column bytes waiting in memory, after the ones above.
    buffered: FileBytes,
    /// What the bytes that become ready before the group's turn are copied
    /// with. Pages encoded at the same time share ring buffers whichever
    /// group they are for, and a ring buffer is given back only when every
    /// page in it is gone. Copied, a group's bytes are in ring buffers of
    /// its own, which come back when the group is spilled or written,
    /// whatever the other groups do.
    own_allocator: Option<SlabAllocator>,
    /// Where `buffered` starts within the row group: the bytes that came
    /// before it and have gone to the output file or the spill file. A
    /// column chunk's offsets are counted from here.
    buffered_start_in_group: usize,
    /// Length of the prefix already transferred to the output file.
    sent_bytes: usize,
    /// One footer chunk per primitive leaf, in physical and schema order.
    chunks: Vec<AssembledColumnChunk>,
}

impl RowGroup {
    /// Returns how many more consecutive bytes are ready to upload. With
    /// `copies_ready_bytes` they are copied into ring buffers of the group's
    /// own.
    fn append(&mut self, page: ColumnPage, copies_ready_bytes: bool) -> UnaryResult<usize> {
        let column_index = page.position.column_index;
        if column_index < self.next_column {
            return Err(WriteError::Schema("duplicate output column".into()).into());
        }
        let column = self.pending_columns.entry(column_index).or_default();
        column.add(page);
        if column_index != self.next_column || !column.is_complete() {
            return Ok(0);
        }
        let bytes_buffered_before = self.buffered.len();

        // Range readers such as parquet-java locate the row group from the
        // first schema column. Drain only the consecutive completed columns.
        while self
            .pending_columns
            .get(&self.next_column)
            .is_some_and(PendingColumn::is_complete)
        {
            let column = self.pending_columns.remove(&self.next_column).unwrap();
            for leaf in column.into_leaves() {
                let mut chunk = write_leaf_chunk(&mut self.buffered, leaf)?;
                chunk.rebase(self.buffered_start_in_group);
                self.chunks.push(chunk);
            }
            self.next_column += 1;
        }
        if copies_ready_bytes {
            let ready = self.buffered.split_off(bytes_buffered_before);
            self.buffered.append(FileBytes::copy_from_runs(
                ready.runs(),
                ready.len(),
                1,
                self.own_allocator
                    .get_or_insert_with(|| SlabAllocator::new(false)),
            ));
        }
        Ok(self.buffered.len() - bytes_buffered_before)
    }

    /// Whether any of this group's consecutive column bytes have yet to go
    /// into the output file.
    fn has_waiting_bytes(&self) -> bool {
        !self.reloaded.is_empty()
            || self.is_reloading
            || !self.spilled.is_empty()
            || !self.buffered.is_empty()
    }

    /// The bytes that can go into the output file now: everything in memory
    /// that no byte still on disk precedes.
    fn take_ready_bytes(&mut self) -> FileBytes {
        let mut ready = std::mem::take(&mut self.reloaded);
        if !self.is_reloading && self.spilled.is_empty() {
            self.buffered_start_in_group += self.buffered.len();
            ready.append(std::mem::take(&mut self.buffered));
        }
        ready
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
            output.send(self.upload.part(self.next_part_number, bytes))?;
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
        let trailer = FileTrailer {
            metadata,
            page_locations,
        };
        output.send(
            self.upload
                .last_part(self.next_part_number, self.partial_part, trailer),
        )?;
        Ok(())
    }
}

pub(super) struct PartAssembler {
    layout: Arc<OutputLayout>,
    /// Indexed by global output row group, in merged sort order.
    groups: Vec<RowGroup>,
    /// First group whose final size is still unknown.
    next_group: usize,
    /// Encoded bytes in all groups that have not yet moved into an output
    /// file, in memory or in the spill file.
    buffered_bytes: usize,
    /// The part of `buffered_bytes` that is in the groups' `buffered`.
    bytes_buffered_in_memory: usize,
    /// How many bytes later groups may hold in `buffered` before they are
    /// moved to the spill file.
    max_waiting_bytes_in_memory: usize,
    /// Where the spill file is created. A pool without one spills nothing,
    /// and every waiting byte stays in memory.
    spill_directory: Option<SpillDirectory>,
    /// Created by the first spill.
    spill_file: Option<SpillFile>,
    /// The group whose bytes each write to the spill file carries.
    spill_writes_in_flight: HashMap<WriteRequestId, usize>,
    /// The group each read of the spill file brings bytes back for.
    reloads_in_flight: HashMap<ReadRequestId, usize>,
    /// Bytes read back, or being read back, that are not yet in an output file.
    reloaded_bytes: usize,
    /// The bytes of the parts sent to upload that the store has not answered
    /// for yet, counted by the uploads.
    bytes_in_upload: Arc<AtomicUsize>,
    /// Whether every column has arrived.
    end_of_input: bool,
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
        size: CompactionSize,
        spill_directory: Option<SpillDirectory>,
        store: Arc<dyn ObjectStore>,
        directory: ObjectPath,
        opened_uploads: Arc<SegQueue<Arc<Upload>>>,
    ) -> Self {
        Self {
            layout,
            groups: (0..group_count).map(|_| RowGroup::default()).collect(),
            next_group: 0,
            buffered_bytes: 0,
            bytes_buffered_in_memory: 0,
            max_waiting_bytes_in_memory: size.max_waiting_bytes_in_memory,
            spill_directory,
            spill_file: None,
            spill_writes_in_flight: HashMap::new(),
            reloads_in_flight: HashMap::new(),
            reloaded_bytes: 0,
            bytes_in_upload: Arc::default(),
            end_of_input: false,
            target_file_bytes: size.target_file_bytes,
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
                .is_some_and(RowGroup::has_waiting_bytes)
    }

    fn start_upload(
        &mut self,
        output: &mut dyn Sender<Part>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if self.opening.is_some() || !self.needs_upload() {
            return Ok(WorkStatus::Pending);
        }
        let upload = Upload::begin(
            self.store.as_ref(),
            &self.directory,
            self.opened_uploads.len(),
            self.bytes_in_upload.clone(),
            io,
        )?;
        self.opened_uploads.push(upload.clone());
        if upload.is_local() {
            self.start_file(upload, output)?;
        } else {
            self.opening = Some(upload);
        }
        Ok(WorkStatus::Ran)
    }

    fn start_file(
        &mut self,
        upload: Arc<Upload>,
        output: &mut dyn Sender<Part>,
    ) -> UnaryResult<()> {
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        self.current_file = Some(OutputFile::new(upload, allocator));
        self.send_ready_parts(output)
    }

    /// Once more bytes wait in memory for later groups' turns than memory
    /// may hold, move those of the groups whose turn is furthest to the
    /// spill file.
    ///
    /// The groups whose turn is nearest stay whole in memory, so they go
    /// into the file without waiting for a read, and the ones behind them
    /// are read back in the meantime.
    fn spill_waiting_bytes(&mut self, io: &mut OperatorIO) -> UnaryResult<()> {
        let Some(spill_directory) = &self.spill_directory else {
            return Ok(());
        };
        if self.next_group + 1 >= self.groups.len() {
            return Ok(());
        }
        let (earlier_groups, later_groups) = self.groups.split_at_mut(self.next_group + 1);
        let bytes_of_later_groups =
            self.bytes_buffered_in_memory - earlier_groups[self.next_group].buffered.len();
        if bytes_of_later_groups <= self.max_waiting_bytes_in_memory {
            return Ok(());
        }
        let mut bytes_left_to_spill = bytes_of_later_groups
            - self
                .max_waiting_bytes_in_memory
                .saturating_sub(SPILL_BATCH_BYTES);

        let spill_file = match &mut self.spill_file {
            Some(spill_file) => spill_file,
            None => self.spill_file.insert(SpillFile {
                file: spill_directory
                    .create_unlinked_file()
                    .map_err(crate::op_err)?,
                end: 0,
            }),
        };
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        // From the last group back, each gives up all it has in memory.
        for (later_index, group) in later_groups.iter_mut().enumerate().rev() {
            if bytes_left_to_spill == 0 {
                break;
            }
            if group.buffered.is_empty() {
                continue;
            }
            let bytes = std::mem::take(&mut group.buffered);
            bytes_left_to_spill = bytes_left_to_spill.saturating_sub(bytes.len());
            group.buffered_start_in_group += bytes.len();
            self.bytes_buffered_in_memory -= bytes.len();
            let (extent, write) = spill_file.append(bytes, allocator, io)?;
            group.spilled.push(extent);
            group.spill_writes_in_flight += 1;
            self.spill_writes_in_flight
                .insert(write, self.next_group + 1 + later_index);
        }
        Ok(())
    }

    /// Read back the spilled bytes of the group whose turn it is and, as far
    /// as [`RELOAD_AHEAD_BYTES`] and what may wait in memory allow, of the
    /// complete groups right after it.
    fn request_reloads(&mut self, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        let Some(spill_file) = &self.spill_file else {
            return Ok(WorkStatus::Pending);
        };
        let column_count = self.layout.declared_schema.fields().len();
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let reload_ahead_bytes = RELOAD_AHEAD_BYTES.min(self.max_waiting_bytes_in_memory);
        let mut status = WorkStatus::Pending;
        for index in self.next_group..self.groups.len() {
            // The group whose turn it is is read back whatever was read
            // back before it, unless parts are in upload: the answer for one
            // of them then runs this again.
            let bytes_in_upload = self.bytes_in_upload.load(Ordering::Relaxed);
            if (index > self.next_group || bytes_in_upload > 0)
                && self.reloaded_bytes + bytes_in_upload >= reload_ahead_bytes
            {
                break;
            }
            let group = &mut self.groups[index];
            if !group.spilled.is_empty() && !group.is_reloading && group.spill_writes_in_flight == 0
            {
                let extents = std::mem::take(&mut group.spilled);
                self.reloaded_bytes += extents.iter().map(|extent| extent.len).sum::<usize>();
                // Nothing of the spill file is ever in the cache, so every
                // byte is read from the file.
                let read = io.read_direct_ranges(
                    OpenFile::Local(spill_file.file.clone()),
                    extents,
                    allocator,
                    &memory_ctx().page_caches().compressed,
                )?;
                self.reloads_in_flight.insert(read, index);
                group.is_reloading = true;
                status = WorkStatus::Ran;
            }
            // A group that still takes columns may have its bytes spilled again.
            if group.next_column < column_count {
                break;
            }
        }
        Ok(status)
    }

    /// Later groups may already be complete. Drain them until we reach one
    /// that still needs columns or has bytes on disk, cutting files only
    /// between whole groups.
    fn send_ready_parts(&mut self, output: &mut dyn Sender<Part>) -> UnaryResult<()> {
        let end_of_input = self.end_of_input;
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        while let Some(group) = self.groups.get_mut(self.next_group) {
            if !group.has_waiting_bytes() {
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
            let reloaded_bytes = group.reloaded.len();
            let ready = group.take_ready_bytes();
            self.reloaded_bytes -= reloaded_bytes;
            self.bytes_buffered_in_memory -= ready.len() - reloaded_bytes;
            self.buffered_bytes -= ready.len();
            group.sent_bytes += ready.len();
            file.append(ready, output)?;
            if group.has_waiting_bytes()
                || group.next_column < self.layout.declared_schema.fields().len()
            {
                break;
            }

            file.groups
                .push((group.sent_bytes, std::mem::take(&mut group.chunks)));
            file.body_bytes += group.sent_bytes;
            group.own_allocator = None;
            self.next_group += 1;
        }
        Ok(())
    }
}

impl UnaryFactory<ColumnPage, Part> for PartAssembler {
    type Unary = Self;
    fn build_unary(self, _: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<ColumnPage, Part> for PartAssembler {
    fn consume(
        &mut self,
        page: ColumnPage,
        output: &mut dyn Sender<Part>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let index = page.position.row_group_index;
        self.buffered_bytes += page.page.bytes.len();
        // Only what may be spilled is kept apart from the other groups'.
        let copies_ready_bytes = index > self.next_group && self.spill_directory.is_some();
        let ready_bytes = self.groups[index].append(page, copies_ready_bytes)?;
        if ready_bytes == 0 {
            return Ok(());
        }
        self.bytes_buffered_in_memory += ready_bytes;
        self.send_ready_parts(output)?;
        self.spill_waiting_bytes(io)?;
        self.request_reloads(io)?;
        self.start_upload(output, io)?;
        Ok(())
    }

    fn process_fs_write_response(
        &mut self,
        _: &mut dyn Sender<Part>,
        write: FsWriteRequest,
    ) -> UnaryResult<()> {
        let index = self
            .spill_writes_in_flight
            .remove(&write.id)
            .ok_or_else(|| crate::op_err(std::io::Error::other("unexpected spill write")))?;
        self.groups[index].spill_writes_in_flight -= 1;
        Ok(())
    }

    fn process_read_response(
        &mut self,
        output: &mut dyn Sender<Part>,
        io: &mut OperatorIO,
        response: ReadResponse,
    ) -> UnaryResult<()> {
        let index = self
            .reloads_in_flight
            .remove(&response.id())
            .ok_or_else(|| crate::op_err(std::io::Error::other("unexpected spill read")))?;
        let group = &mut self.groups[index];
        for extent in response.into_locations() {
            for run in extent.bytes {
                if !run.is_empty() {
                    group.reloaded.push_read_back(run);
                }
            }
        }
        group.is_reloading = false;
        self.send_ready_parts(output)?;
        self.request_reloads(io)?;
        self.start_upload(output, io)?;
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
        self.start_file(upload, output)
    }

    // A creation callback can drain a whole file and reach the next one, and
    // a landed spill write or a drained group can leave bytes to read back.
    // Only a CPU turn has the I/O handle needed to start another request.
    fn run(
        &mut self,
        output: &mut dyn Sender<Part>,
        io: &mut OperatorIO,
        _worker_is_on_query: bool,
    ) -> UnaryResult<WorkStatus> {
        let reloads = self.request_reloads(io)?;
        let upload = self.start_upload(output, io)?;
        Ok(match reloads {
            WorkStatus::Ran => reloads,
            _ => upload,
        })
    }

    fn has_pending_work(&self) -> bool {
        self.opening.is_some()
            || self.needs_upload()
            || !self.spill_writes_in_flight.is_empty()
            || !self.reloads_in_flight.is_empty()
            // A turn has to read the bytes of the group whose turn it is back.
            || self
                .groups
                .get(self.next_group)
                .is_some_and(|group| !group.spilled.is_empty())
    }

    fn finish(&mut self, output: &mut dyn Sender<Part>) -> UnaryResult<bool> {
        self.end_of_input = true;
        self.send_ready_parts(output)?;
        if let Some(group) = self.groups.get(self.next_group) {
            // The next turn reads its bytes back, and the groups after it follow.
            if !group.spilled.is_empty() {
                return Ok(false);
            }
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
