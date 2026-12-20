//! Assemble row groups in sorted order. Only the current group can send
//! bytes, but upload workers can write many consecutive parts concurrently.
//!
//! The encoded bytes of later groups wait for their turn. Once more of them
//! wait in memory than the assembler is allowed, the oldest of them wait in
//! a spill file instead, and are read back as their group's turn nears.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::EncodedColumn;
use super::multipart::{FileTrailer, Part, Upload};
use super::shredding_plan::OutputLayout;
use crate::writing::assembler::{
    AssembledColumnChunk, PARQUET_MAGIC, file_trailer, run_of, write_leaf_chunk,
};
use crate::writing::error::WriteError;
use arrow_schema::SchemaRef;
use crossbeam_queue::SegQueue;
use dispatch::io::{FsWriteRequest, HttpUploadRequest, LocalFile, OpenFile};
use dispatch::memory::{FileBytes, SPILL_BLOCK_SIZE, SlabAllocator, padded_to_spill_block};
use dispatch::{
    Built, BuiltUnary, FileRange, OperatorBuildContext, OperatorIO, ReadRequestId, ReadResponse,
    Sender, SpillDirectory, Unary, UnaryFactory, UnaryResult, WorkStatus, WriteRequestId,
};
use object_storage::{ObjectPath, ObjectStore};

/// The size of an uploaded part. The store takes about as long per byte
/// whatever the size, and a part is held until the store has answered for
/// it, so the bytes held in upload grow with the part. A smaller part costs
/// more requests, and [`MAX_PART_NUMBER`] of them bound the file.
const PART_BYTES: usize = 8 * 1024 * 1024;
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
    /// and the writes that carry them there.
    fn append(
        &mut self,
        bytes: FileBytes,
        allocator: &mut SlabAllocator,
        io: &mut OperatorIO,
    ) -> UnaryResult<(FileRange, Vec<WriteRequestId>)> {
        let extent = FileRange::new(self.end, bytes.len());
        let mut blocks =
            allocator.get_aligned_slabs(padded_to_spill_block(bytes.len()), SPILL_BLOCK_SIZE);
        let mut block_index = 0;
        let mut filled = 0;
        for mut run in bytes.runs() {
            while !run.is_empty() {
                let room = &mut blocks[block_index].as_mut_slice()[filled..];
                let length = run.len().min(room.len());
                room[..length].copy_from_slice(&run[..length]);
                run = &run[length..];
                filled += length;
                if length == room.len() {
                    block_index += 1;
                    filled = 0;
                }
            }
        }
        if let Some(last_block) = blocks.get_mut(block_index) {
            last_block.as_mut_slice()[filled..].fill(0);
        }
        // The file's copy is complete, so the pages can give their memory back.
        drop(bytes);

        let mut writes = Vec::with_capacity(blocks.len());
        for block in blocks {
            let offset = self.end as u64;
            self.end += block.size();
            let mut data = FileBytes::new();
            data.push_slab(block);
            writes.push(io.write_at(self.file.clone(), offset, Arc::new(data))?);
        }
        Ok((extent, writes))
    }
}

/// A group's bytes go into the output file in the order its columns arrived:
/// `reloaded`, then the bytes a read in flight brings back, then `spilled`,
/// then `buffered`.
#[derive(Default)]
struct RowGroup {
    /// Bytes read back from the spill file.
    reloaded: FileBytes,
    /// Whether a read is in flight for bytes that were in `spilled`.
    is_reloading: bool,
    /// Where the bytes still on disk are in the spill file.
    spilled: Vec<FileRange>,
    /// Writes to the spill file yet to land. The bytes in `spilled` can be
    /// read back only once all of them have.
    spill_writes_in_flight: usize,
    /// Encoded bytes waiting in memory for earlier groups to finish.
    buffered: FileBytes,
    /// The length of each column in `buffered`, oldest first.
    buffered_columns: VecDeque<usize>,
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
        self.buffered_columns.push_back(column_bytes);
        if self.columns.insert(column.column_index, chunks).is_some() {
            return Err(WriteError::Schema("duplicate output column".into()).into());
        }
        Ok(column_bytes)
    }

    /// Whether any of this group's bytes have yet to go into the output file.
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
            ready.append(std::mem::take(&mut self.buffered));
            self.buffered_columns.clear();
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
    /// Encoded bytes in all groups that have not yet moved into an output
    /// file, in memory or in the spill file.
    buffered_bytes: usize,
    /// Encoded bytes of the groups before `next_group`.
    finished_group_bytes: usize,
    /// The part of `buffered_bytes` that is in the groups' `buffered`.
    bytes_buffered_in_memory: usize,
    /// How many bytes later groups may hold in `buffered` before they are
    /// moved to the spill file.
    max_bytes_buffered_in_memory: usize,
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
    /// The group of each column that arrived for a later group than the one
    /// whose turn it was, oldest first. Columns of groups whose turn has
    /// come since are still listed.
    waiting_columns: VecDeque<usize>,
}

impl PartAssembler {
    pub(super) fn new(
        layout: Arc<OutputLayout>,
        group_count: usize,
        target_file_bytes: usize,
        max_bytes_buffered_in_memory: usize,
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
            finished_group_bytes: 0,
            bytes_buffered_in_memory: 0,
            max_bytes_buffered_in_memory,
            spill_directory,
            spill_file: None,
            spill_writes_in_flight: HashMap::new(),
            reloads_in_flight: HashMap::new(),
            reloaded_bytes: 0,
            bytes_in_upload: Arc::default(),
            end_of_input: false,
            target_file_bytes,
            store,
            directory,
            opened_uploads,
            opening: None,
            current_file: None,
            allocator: None,
            waiting_columns: VecDeque::new(),
        }
    }

    fn needs_upload(&self) -> bool {
        self.current_file.is_none()
            && self
                .groups
                .get(self.next_group)
                .is_some_and(RowGroup::has_waiting_bytes)
    }

    fn start_upload(&mut self, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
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
        self.opening = Some(upload);
        Ok(WorkStatus::Ran)
    }

    /// Once more bytes wait in memory for later groups' turns than memory
    /// may hold, move the oldest of them to the spill file.
    ///
    /// The columns that arrived first go first, whichever group they are
    /// of. That is what gives memory back: columns that arrived at the same
    /// time share blocks of memory whichever group they belong to, and a
    /// block is released only when none of them is held.
    fn spill_buffered_bytes(&mut self, io: &mut OperatorIO) -> UnaryResult<()> {
        let Some(spill_directory) = &self.spill_directory else {
            return Ok(());
        };
        if self.next_group + 1 >= self.groups.len() {
            return Ok(());
        }
        let (earlier_groups, later_groups) = self.groups.split_at_mut(self.next_group + 1);
        let bytes_of_later_groups =
            self.bytes_buffered_in_memory - earlier_groups[self.next_group].buffered.len();
        if bytes_of_later_groups <= self.max_bytes_buffered_in_memory {
            return Ok(());
        }
        let bytes_to_spill = bytes_of_later_groups
            - self
                .max_bytes_buffered_in_memory
                .saturating_sub(SPILL_BATCH_BYTES);

        // How many of its oldest columns, and so how many bytes, each later
        // group gives up.
        let mut columns_to_spill = vec![0; later_groups.len()];
        let mut group_bytes_to_spill = vec![0; later_groups.len()];
        let mut planned_bytes = 0;
        while planned_bytes < bytes_to_spill {
            let Some(group_index) = self.waiting_columns.pop_front() else {
                break;
            };
            // The columns of a group whose turn has come are in the file.
            let Some(later_index) = group_index.checked_sub(self.next_group + 1) else {
                continue;
            };
            let column_bytes =
                later_groups[later_index].buffered_columns[columns_to_spill[later_index]];
            columns_to_spill[later_index] += 1;
            group_bytes_to_spill[later_index] += column_bytes;
            planned_bytes += column_bytes;
        }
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
        for (later_index, group) in later_groups.iter_mut().enumerate() {
            if columns_to_spill[later_index] == 0 {
                continue;
            }
            let newer_bytes = group.buffered.split_off(group_bytes_to_spill[later_index]);
            let bytes = std::mem::replace(&mut group.buffered, newer_bytes);
            group
                .buffered_columns
                .drain(..columns_to_spill[later_index]);
            self.bytes_buffered_in_memory -= bytes.len();
            let (extent, writes) = spill_file.append(bytes, allocator, io)?;
            group.spilled.push(extent);
            group.spill_writes_in_flight += writes.len();
            for write in writes {
                self.spill_writes_in_flight
                    .insert(write, self.next_group + 1 + later_index);
            }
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
        let reload_ahead_bytes = RELOAD_AHEAD_BYTES.min(self.max_bytes_buffered_in_memory);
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
                let read = io.read_direct_ranges(
                    OpenFile::Local(spill_file.file.clone()),
                    extents,
                    allocator,
                )?;
                self.reloads_in_flight.insert(read, index);
                group.is_reloading = true;
                status = WorkStatus::Ran;
            }
            // A group that still takes columns may have its bytes spilled again.
            if group.columns.len() < column_count {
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
        let group_count = self.groups.len();
        while let Some(group) = self.groups.get_mut(self.next_group) {
            if !group.has_waiting_bytes() {
                break;
            }
            // After reaching the target, keep the upload open until the
            // remaining groups can fill at least half a file. They can if
            // the columns that have arrived for them already do. They are
            // also taken to if, at the size of the groups so far, they would
            // fill it with a quarter to spare: waiting for their columns
            // would hold half a file of finished groups in memory. For the
            // same reason they are taken to stay in this file if they would
            // miss half a file by a quarter, and go to it as they finish.
            if self
                .current_file
                .as_ref()
                .is_some_and(|file| file.body_bytes >= self.target_file_bytes)
            {
                let half_a_file = self.target_file_bytes.div_ceil(2);
                let expected_bytes_to_come = (group_count - self.next_group)
                    .saturating_mul(self.finished_group_bytes / self.next_group.max(1));
                if self.buffered_bytes >= half_a_file
                    || expected_bytes_to_come >= half_a_file.saturating_add(half_a_file / 4)
                {
                    self.current_file.take().unwrap().finish(
                        self.layout.planned_schema(),
                        allocator,
                        output,
                    )?;
                } else if !end_of_input && expected_bytes_to_come > half_a_file - half_a_file / 4 {
                    break;
                }
                // A smaller tail stays in the current file.
            }

            let Some(file) = &mut self.current_file else {
                break;
            };
            let reloaded_bytes = group.reloaded.len();
            let ready = group.take_ready_bytes();
            self.reloaded_bytes -= reloaded_bytes;
            self.bytes_buffered_in_memory -= ready.len() - reloaded_bytes;
            self.buffered_bytes -= ready.len();
            file.append(ready, output)?;
            if group.has_waiting_bytes()
                || group.columns.len() < self.layout.declared_schema.fields().len()
            {
                break;
            }

            let columns = std::mem::take(&mut group.columns)
                .into_values()
                .flatten()
                .collect();
            file.groups.push((group.byte_length, columns));
            file.body_bytes += group.byte_length;
            self.finished_group_bytes += group.byte_length;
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
        let column_bytes = self.groups[index].append(column)?;
        if index > self.next_group {
            self.waiting_columns.push_back(index);
        }
        self.buffered_bytes += column_bytes;
        self.bytes_buffered_in_memory += column_bytes;
        self.send_ready_parts(output)?;
        self.spill_buffered_bytes(io)?;
        self.request_reloads(io)?;
        self.start_upload(io)?;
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
        self.send_ready_parts(output)
    }

    // A creation callback can drain a whole file and reach the next one, and
    // a landed spill write or a drained group can leave bytes to read back.
    // Only a CPU turn has the I/O handle needed to start another request.
    fn run(&mut self, _: &mut dyn Sender<Part>, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        let reloads = self.request_reloads(io)?;
        let upload = self.start_upload(io)?;
        Ok(if reloads == WorkStatus::Ran {
            reloads
        } else {
            upload
        })
    }

    fn has_pending_work(&self) -> bool {
        self.opening.is_some()
            || self.needs_upload()
            || !self.spill_writes_in_flight.is_empty()
            || !self.reloads_in_flight.is_empty()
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
