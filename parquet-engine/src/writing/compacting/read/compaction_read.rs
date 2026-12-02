//! Decides which rows of a compaction's input files are fetched and decoded
//! next, and sends them on in merge order. It lives in the
//! [`MergeSortCompacter`](super::compacter::MergeSortCompacter) of the compaction
//! worker.
//!
//! The read orders the rows of one output row group at a time, from the
//! sort columns alone, and then gets the other columns of those rows, each
//! column on its own. Each time the compaction worker runs it, it does as
//! much of each of these steps as it can without waiting:
//!
//! 1. [`send_decoded_columns`](CompactionRead::send_decoded_columns) sends
//!    on the rows that have arrived decoded, which gives their memory back.
//! 2. [`fetch_sort_columns_of_overlapping_row_groups`](CompactionRead::fetch_sort_columns_of_overlapping_row_groups)
//!    requests the sort columns of the input row group that starts first
//!    in key order and of every row group that overlaps it.
//! 3. [`decide_row_order_of_output_row_groups`](CompactionRead::decide_row_order_of_output_row_groups)
//!    compares the decoded keys and decides the order of the next rows of
//!    the output. If the merge is missing a key, it lets the workers decode
//!    it. It goes on ahead of the rows being sent while memory has room.
//! 4. [`start_decoding_other_columns`](CompactionRead::start_decoding_other_columns)
//!    lets the workers decode, a column at a time, the rows whose order is
//!    decided.
//! 5. [`start_decoding_sort_keys_ahead`](CompactionRead::start_decoding_sort_keys_ahead)
//!    lets the workers decode sort keys further ahead than the merge has
//!    asked for, while memory has room.
//! 6. [`fetch_other_columns_ahead`](CompactionRead::fetch_other_columns_ahead)
//!    requests column chunks before their rows are to be decoded, in the
//!    order the merge will take rows from their row groups, while there
//!    is room to fetch ahead.
//!
//! The read holds to a
//! [`MemoryBudget`](crate::writing::compacting::memory_budget::MemoryBudget),
//! which counts what is actually held. The read forecasts nothing of it.
//! It releases rows while the budget is within its limit, and more rows of
//! a read only once the rows released of it before were cut for the
//! decoders. Whether released rows are cut is up to their cutter, which
//! asks the budget for what they will hold (see
//! [`ReleasedRowsCutter`](crate::writing::compacting::read::pipeline::released_rows_cutter::ReleasedRowsCutter)).
//! So how many columns are decoded at once is not decided up front: it is
//! as many as the budget has room for.
//!
//! What the output cannot go on without is marked as *required*, and is
//! cut whatever the budget says: the keys the merge is waiting for when no
//! ordered rows are left to send, and the next merged batch of the first
//! column still to send. That batch is required once part of it has
//! arrived decoded, since finishing it is then the only way that part's
//! memory is given back. Otherwise it is required while the budget is
//! within its limit or no output row group is being encoded or stored:
//! one that is gives its memory back when it is stored, and the read waits
//! for that instead.
//!
//! What the read releases is what the output takes next, and how far
//! ahead of that the workers decode is what the budget granted their
//! cutters. Three limits keep it so:
//!
//! - The merged batches are released in output order, and no further than
//!   [`MOST_BATCHES_RELEASED_AHEAD`] of them past the oldest whose rows
//!   were not cut for the decoders in every file yet: only at the cut is
//!   the budget asked. Released per read with nothing to hold the total,
//!   every column of every file would be decompressed at once.
//! - No row is released past the rows its output row group takes from the
//!   file. It would stay in memory, decoded, while every other column of
//!   that row group is written.
//! - The rows of the next output row group are ordered only once the
//!   decoding of every ordered row was started, while the budget is
//!   within its limit: the sort keys of ordered rows are held until the
//!   rows are sent on.
//!
//! The sort keys of the next rows of each file past the merge are decoded
//! while the budget has room. Chunks are fetched ahead within a fixed
//! allowance of chunks fetched and not used yet, large enough for the
//! chunks each file takes next to be there before their rows are needed.
//!
//! What is decoded is what the output takes. A row of a column the files
//! are not sorted by is released to be decoded only once its place in the
//! output is decided, so no decoded row waits in memory for an output that
//! may be long in getting to it: when many files are merged together, each
//! gives the output few rows at a time. Sort keys are decoded before that,
//! to decide it, for as many rows ahead of the merge as one output row
//! group holds, split among the files being merged. And the pages of a read
//! whose next rows are not released are not held: the gate and the cutter
//! let go of them and get them back when the rows are released (see
//! [`pipeline`](crate::writing::compacting::read::pipeline)).

use std::collections::VecDeque;

use arrow_schema::DataType;
use dispatch::{Sender, UnaryResult};

use super::output::MergedBatchColumn;
use crate::ParquetTable;
use crate::writing::compacting::read::input::decoded_values::DecodedValues;
use crate::writing::compacting::read::input::input_file::InputFile;
use crate::writing::compacting::read::input::read_requests::ReadRequests;
use crate::writing::compacting::read::row_order::key_merge::{KeyMerge, NextRun, RowGroupOfFile};
use crate::writing::compacting::read::row_order::output_row_group::{ColumnBatch, OutputRowGroup};
use crate::writing::compacting::settings::MergeSortSettings;
use crate::writing::error::WriteResult;

/// How many merged batches may be released, counted from the oldest whose
/// rows were not cut for the decoders in every file yet. The pages of that
/// many batches are on their way to the cutter at once: each holds a block
/// of the cache from when it is asked for until it is decompressed, and
/// its decompressed bytes until its rows are cut. The budget is asked only
/// at the cut, so this bounds what is held before it.
const MOST_BATCHES_RELEASED_AHEAD: usize = 32;

/// A merged batch of a column whose rows the read released to be decoded.
struct ReleasedBatch {
    column: usize,
    /// The files the batch takes rows from that were not found cut yet.
    files: Vec<usize>,
}

/// A compaction's read of its input files in merge order.
pub(crate) struct CompactionRead {
    /// The table columns the files are sorted by, in sort order.
    sort_columns: Vec<usize>,
    /// The input files, in the table's order, with what was read of each.
    files: Vec<InputFile>,
    /// What the files send their requests and releases through, and count
    /// their memory in.
    requests: ReadRequests,
    merge: KeyMerge,
    /// Every row group of every file, in the order the merge takes its
    /// rows from them.
    row_groups_in_merge_order: Vec<RowGroupOfFile>,
    /// Every column of every row group before this place in that order
    /// was requested.
    next_row_group_to_fetch_ahead: usize,
    /// Whether rows were ordered since the sort columns of the row groups
    /// the merge takes its next rows from were last requested. The merge
    /// moves on to other row groups only as it orders rows.
    has_ordered_rows_since_sort_columns_were_fetched: bool,
    /// Whether [`start_decoding_sort_keys_ahead`](Self::start_decoding_sort_keys_ahead)
    /// found every key it releases ahead released, with none held back by
    /// a cut or by the budget, and the merge has not asked for a key or
    /// ordered a row since. Until one of those happens it has no key to
    /// release.
    are_sort_keys_ahead_released: bool,
    /// The merged batch, with the number of its output row group, whose
    /// rows [`require_rows_the_output_waits_for`](Self::require_rows_the_output_waits_for)
    /// marked as required when every one of them was released. Marking
    /// them again changes nothing.
    batch_required_whole: Option<(usize, ColumnBatch)>,
    /// The output row group whose row order is being decided.
    row_group_being_ordered: OutputRowGroup,
    /// The output row groups whose row order is decided and that are not
    /// sent on in every column yet, oldest first.
    output_row_groups: VecDeque<OutputRowGroup>,
    /// For each column, whether rows of it arrived decoded, or an output
    /// row group was ordered, since its merged batches were last checked
    /// for sending.
    has_rows_to_check: Vec<bool>,
    /// The merged batches whose rows
    /// [`start_decoding_other_columns`](Self::start_decoding_other_columns)
    /// released, from the oldest that was not found cut for the decoders
    /// in every file yet, in the order they were released.
    released_batches: VecDeque<ReleasedBatch>,
}

impl CompactionRead {
    /// Set up the read of the files of `table`, each sorted by the table
    /// columns `sort_columns`, into output row groups of
    /// `output_row_group_rows` rows. Nothing is requested yet. The files
    /// ask through `requests`, and the read holds to its memory budget.
    pub(crate) fn new(
        table: &ParquetTable,
        sort_columns: Vec<usize>,
        settings: MergeSortSettings,
        output_row_group_rows: usize,
        requests: ReadRequests,
    ) -> WriteResult<Self> {
        let files = InputFile::list_files_of(table, &sort_columns)?;
        let key_types: Vec<DataType> = sort_columns
            .iter()
            .map(|&column| table.schema().field(column).data_type().clone())
            .collect();
        let key_bounds_per_file = files
            .iter()
            .map(|file| file.read_key_bounds(table, &sort_columns, &key_types))
            .collect::<WriteResult<_>>()?;
        let column_count = table.schema().fields().len();
        let merge = KeyMerge::new(&key_types, key_bounds_per_file)?;
        Ok(Self {
            row_groups_in_merge_order: merge.list_row_groups_in_merge_order(),
            next_row_group_to_fetch_ahead: 0,
            has_ordered_rows_since_sort_columns_were_fetched: true,
            are_sort_keys_ahead_released: false,
            batch_required_whole: None,
            merge,
            row_group_being_ordered: OutputRowGroup::new(
                column_count,
                files.len(),
                output_row_group_rows,
                settings.pull_rows,
            ),
            output_row_groups: VecDeque::new(),
            has_rows_to_check: vec![false; column_count],
            released_batches: VecDeque::new(),
            files,
            requests,
            sort_columns,
        })
    }

    /// Whether every row of every input file was sent on: the merge has no
    /// row group left to merge, and no ordered output row group is left to
    /// send. The last rows the merge orders are moved to the ordered output
    /// row groups at once, so none is left in the one being ordered.
    pub(crate) fn has_sent_every_row(&self) -> bool {
        self.merge.row_groups_to_merge().is_empty() && self.output_row_groups.is_empty()
    }

    /// Do as much of each step of the read as can be done without waiting
    /// (see the [module](self)). Returns whether anything was done.
    ///
    /// The steps run in this order so that memory is given back first, and
    /// so that the columns of rows whose order is decided take the room in
    /// the budget before sort keys and chunks further ahead do.
    pub(crate) fn run_ready_steps(
        &mut self,
        sender: &mut dyn Sender<MergedBatchColumn>,
    ) -> UnaryResult<bool> {
        let mut has_progressed = self.send_decoded_columns(sender)?;
        has_progressed |= self.fetch_sort_columns_of_overlapping_row_groups();
        has_progressed |= self.decide_row_order_of_output_row_groups()?;
        has_progressed |= self.start_decoding_other_columns();
        has_progressed |= self.require_rows_the_output_waits_for();
        has_progressed |= self.start_decoding_sort_keys_ahead();
        has_progressed |= self.fetch_other_columns_ahead();
        self.requests.wake_workers_told_of_reads();
        if self.has_sent_every_row() {
            self.requests.close();
        }
        Ok(has_progressed)
    }

    /// Keep the decoded values that came back from the pipeline, with the
    /// file they are of. Values of a sort column are also given to the
    /// merge as keys.
    pub(crate) fn store_decoded_values(&mut self, decoded: DecodedValues) -> UnaryResult<()> {
        let row_group = self.find_row_group_at(decoded.row_group);
        let file_row_group = &mut self.files[row_group.file].row_groups[row_group.row_group];
        let sort_column = self
            .sort_columns
            .iter()
            .position(|&sort_column| sort_column == decoded.column);
        if let Some(sort_column) = sort_column {
            self.merge.add_decoded_keys(
                row_group.file,
                sort_column,
                file_row_group.rows.start + decoded.first_row as u64,
                &decoded.values,
            )?;
        }
        self.has_rows_to_check[decoded.column] = true;
        file_row_group.store_decoded_values(decoded, &mut self.requests)?;
        Ok(())
    }

    /// Which row group of which file the row group at `table_row_group` in
    /// the table's list of row groups is.
    fn find_row_group_at(&self, table_row_group: usize) -> RowGroupOfFile {
        let file = self
            .files
            .partition_point(|file| file.row_groups[0].table_index <= table_row_group)
            - 1;
        let row_group = self.files[file]
            .row_groups
            .partition_point(|row_group| row_group.table_index < table_row_group);
        RowGroupOfFile { file, row_group }
    }

    /// Send on every merged batch whose rows of a column have all arrived
    /// decoded, as a [`MergedBatchColumn`], and drop the output row groups
    /// that were sent on in every column. Returns whether anything was
    /// sent on or dropped.
    ///
    /// The merged batches of a column are sent in output order, so that
    /// each input file's rows are taken in file order.
    fn send_decoded_columns(
        &mut self,
        sender: &mut dyn Sender<MergedBatchColumn>,
    ) -> UnaryResult<bool> {
        let mut has_sent = false;
        for column in 0..self.has_rows_to_check.len() {
            if !std::mem::take(&mut self.has_rows_to_check[column]) {
                continue;
            }
            for position in 0..self.output_row_groups.len() {
                while self.is_next_merged_batch_decoded(position, column) {
                    self.send_next_merged_batch(position, column, sender)?;
                    has_sent = true;
                }
                let row_group = &self.output_row_groups[position];
                if row_group.find_next_to_send(column).is_some() {
                    break;
                }
            }
        }
        Ok(self.drop_sent_output_row_groups() || has_sent)
    }

    /// Whether the ordered output row group at `position` has a merged
    /// batch still to send in `column`, and the rows of the next such batch
    /// have all arrived decoded.
    fn is_next_merged_batch_decoded(&self, position: usize, column: usize) -> bool {
        let Some((_, batch)) = self.output_row_groups[position].find_next_to_send(column) else {
            return false;
        };
        let mut rows_per_file = batch.rows_per_file.iter().enumerate();
        rows_per_file
            .all(|(file, rows)| rows.is_empty() || self.files[file].is_decoded(column, rows))
    }

    /// Send on the next merged batch of the ordered output row group at
    /// `position` in `column`: the values its rows were decoded as, with
    /// the runs that say in which order they go out.
    fn send_next_merged_batch(
        &mut self,
        position: usize,
        column: usize,
        sender: &mut dyn Sender<MergedBatchColumn>,
    ) -> UnaryResult<()> {
        let row_group = &mut self.output_row_groups[position];
        let (batch_index, batch) = row_group
            .find_next_to_send(column)
            .expect("a merged batch is sent after it was found decoded");
        let mut sources = Vec::new();
        let mut first_source_per_file = Vec::with_capacity(batch.rows_per_file.len());
        for (file, rows) in batch.rows_per_file.iter().enumerate() {
            first_source_per_file.push(sources.len());
            if rows.is_empty() {
                continue;
            }
            self.files[file].take_input_values(column, rows.clone(), &mut sources);
        }
        sender.send(MergedBatchColumn {
            row_group: row_group.output_idx,
            batch: batch_index,
            row_group_batch_count: row_group.merged_batches.len(),
            column,
            sources,
            first_source_per_file,
            runs: batch.runs.clone(),
        })?;
        row_group.record_sent(column);
        Ok(())
    }

    /// Drop the oldest ordered output row groups that were sent on in every
    /// column. From then on they are in flight: being encoded or stored.
    /// Returns whether any was dropped.
    fn drop_sent_output_row_groups(&mut self) -> bool {
        let mut has_dropped = false;
        while self
            .output_row_groups
            .pop_front_if(|row_group| row_group.find_first_unsent().is_none())
            .is_some()
        {
            self.requests.memory_budget.record_output_row_group_sent();
            has_dropped = true;
        }
        has_dropped
    }

    /// Request, from disk, the sort columns of the row groups the merge
    /// takes its next rows from: the input row group that starts first in
    /// key order and every row group that overlaps it. Returns whether
    /// anything was requested.
    ///
    /// These requests are always made: the first row group cannot be merged
    /// without them. A table without sort columns has none to request.
    ///
    /// The row groups are looked at once the read starts and every time
    /// rows were ordered since: they are others only then.
    fn fetch_sort_columns_of_overlapping_row_groups(&mut self) -> bool {
        if !std::mem::take(&mut self.has_ordered_rows_since_sort_columns_were_fetched) {
            return false;
        }
        let mut has_requested = false;
        for &row_group in self.merge.row_groups_to_merge() {
            let file_row_group = &mut self.files[row_group.file].row_groups[row_group.row_group];
            for &column in &self.sort_columns {
                has_requested |= file_row_group.request_column(column, &mut self.requests);
            }
        }
        has_requested
    }

    /// Have the merge decide the order of the next rows of the output: at
    /// most one merged batch per call, so that the compaction worker gets
    /// back to its gates in between. Returns whether the order of any row
    /// was decided or the decoding of any key was started.
    ///
    /// How much room the budget must have for this depends on how much
    /// the rows are needed:
    ///
    /// - While no ordered output row group waits to be sent on, the output
    ///   cannot go on without them. Unless the budget is over its limit
    ///   and an output row group is being encoded or stored, which gives
    ///   memory back, the keys the merge needs are released and marked as
    ///   required: they are decoded whatever the memory budget says.
    /// - While the decoding of every ordered row was started, the workers
    ///   that decode and encode are about to run out of rows: the next
    ///   rows are ordered, and the keys that takes released, as long as
    ///   the budget is within its limit.
    ///
    /// No row is ordered further ahead than that: the sort keys of ordered
    /// rows are held until the rows are sent on.
    ///
    /// A key that is not required is released only once the rows released
    /// of its read before were cut (see
    /// [`InputFile::is_ready_to_release_rows`]).
    fn decide_row_order_of_output_row_groups(&mut self) -> WriteResult<bool> {
        let is_every_row_ordered = self.merge.row_groups_to_merge().is_empty();
        let memory_budget = &self.requests.memory_budget;
        let is_required = self.output_row_groups.is_empty()
            && (memory_budget.has_room_for(0) || !memory_budget.has_output_row_group_in_flight());
        let mut output_row_groups = self.output_row_groups.iter();
        let is_every_ordered_row_decoding =
            output_row_groups.all(|row_group| row_group.find_next_to_decode().is_none());
        let is_wanted =
            is_required || (is_every_ordered_row_decoding && memory_budget.has_room_for(0));
        if is_every_row_ordered || !is_wanted {
            return Ok(false);
        }
        let mut has_ordered_rows = false;
        let mut has_started_decoding_keys = false;
        loop {
            let room = self.row_group_being_ordered.count_room_for_next_run();
            match self.merge.plan_next_run(room as u64)? {
                NextRun::Found { file, rows } => {
                    self.row_group_being_ordered.append_run(file, rows as u32);
                    has_ordered_rows = true;
                    self.has_ordered_rows_since_sort_columns_were_fetched = true;
                    self.are_sort_keys_ahead_released = false;
                    if rows as usize == room {
                        break;
                    }
                }
                NextRun::NeedsKeys(needed_keys) => {
                    self.are_sort_keys_ahead_released = false;
                    for needed_key in needed_keys {
                        let file = &mut self.files[needed_key.file];
                        let column = self.sort_columns[needed_key.sort_column];
                        let rows_end = needed_key.row + 1;
                        let unrequested_bytes = file.count_unrequested_bytes(column, rows_end);
                        let has_room = self.requests.memory_budget.has_room_for(unrequested_bytes);
                        let is_ready =
                            file.is_ready_to_release_rows(column, rows_end, &self.requests);
                        if is_required || (has_room && is_ready) {
                            has_started_decoding_keys |= file.start_decoding_rows(
                                column,
                                rows_end,
                                rows_end,
                                &mut self.requests,
                            );
                        }
                        if is_required {
                            let key_row = needed_key.row..rows_end;
                            has_started_decoding_keys |=
                                file.require_rows(column, &key_row, &mut self.requests);
                        }
                    }
                    break;
                }
                NextRun::NoRowsLeft => break,
            }
        }
        // The last output row group is kept when the merge has ordered its
        // last row, full or not.
        let is_every_row_ordered = self.merge.row_groups_to_merge().is_empty();
        let has_rows = !self.row_group_being_ordered.merged_batches.is_empty();
        if self.row_group_being_ordered.is_full() || (is_every_row_ordered && has_rows) {
            self.keep_ordered_row_group();
        }
        Ok(has_ordered_rows || has_started_decoding_keys)
    }

    /// Move the output row group whose row order was being decided to the
    /// ordered ones, and start the next.
    fn keep_ordered_row_group(&mut self) {
        let next_row_group = self.row_group_being_ordered.start_next();
        let row_group = std::mem::replace(&mut self.row_group_being_ordered, next_row_group);
        self.output_row_groups.push_back(row_group);
        self.has_rows_to_check.fill(true);
    }

    /// Let the workers decompress and decode the rows of the ordered output
    /// row groups, fetching the chunks that hold them if they were not
    /// requested. Returns whether the decoding of any merged batch was
    /// started.
    ///
    /// The output row groups are gone through in output order: a row group
    /// a column at a time, in schema order, and a column a merged batch at
    /// a time. The rows of a merged batch that are not released yet are
    /// released, in every file at once, only while all of these hold:
    ///
    /// - The memory budget is within its limit and has room for the chunks
    ///   the release asks of the files.
    /// - Fewer than [`MOST_BATCHES_RELEASED_AHEAD`] merged batches are
    ///   released from the oldest whose rows were not cut for the decoders
    ///   in every file yet. So no more than that many are released without
    ///   their cutters having asked the budget, and how far ahead the
    ///   workers decode is what the budget granted them.
    ///
    /// The one exception is released regardless, while no output row group
    /// is being encoded or stored: the next merged batch to send of the
    /// first unsent column of the oldest output row group.
    ///
    /// A release reaches no further than the rows its output row group
    /// takes from the file.
    ///
    /// The sort columns are columns like the others here. Their rows were
    /// mostly released already, for the merge to compare. The rows whose
    /// order the merge decided from statistics were not, and are released
    /// here.
    fn start_decoding_other_columns(&mut self) -> bool {
        self.forget_cut_batches();
        let mut has_started = false;
        for position in 0..self.output_row_groups.len() {
            while let Some(next) = self.output_row_groups[position].find_next_to_decode() {
                if self.has_unreleased_rows(position, next) {
                    if !self.may_release(position, next) {
                        return has_started;
                    }
                    self.release_merged_batch(position, next);
                }
                self.output_row_groups[position].record_decoding_started();
                has_started = true;
            }
        }
        has_started
    }

    /// Whether any row of the merged batch `batch` of the ordered output
    /// row group at `position` is not released yet.
    ///
    /// The batch's rows end, in every file, where the output has got to in
    /// that file, so every file is looked at alike.
    fn has_unreleased_rows(&self, position: usize, batch: ColumnBatch) -> bool {
        let rows_per_file =
            &self.output_row_groups[position].merged_batches[batch.batch].rows_per_file;
        let mut rows_of_files = rows_per_file.iter().zip(&self.files);
        rows_of_files.any(|(rows, file)| rows.end > file.released_rows_end[batch.column])
    }

    /// Whether the unreleased rows of the merged batch `batch` of the
    /// ordered output row group at `position` may be released now (see
    /// [`start_decoding_other_columns`](Self::start_decoding_other_columns)).
    fn may_release(&self, position: usize, batch: ColumnBatch) -> bool {
        let row_group = &self.output_row_groups[position];
        let memory_budget = &self.requests.memory_budget;
        let is_required = position == 0
            && row_group.find_first_unsent() == Some(batch)
            && !memory_budget.has_output_row_group_in_flight();
        if is_required {
            return true;
        }
        if self.released_batches.len() >= MOST_BATCHES_RELEASED_AHEAD {
            return false;
        }
        let rows_per_file = &row_group.merged_batches[batch.batch].rows_per_file;
        let unrequested_bytes: usize = rows_per_file
            .iter()
            .zip(&self.files)
            .map(|(rows, file)| file.count_unrequested_bytes(batch.column, rows.end))
            .sum();
        memory_budget.has_room_for(unrequested_bytes)
    }

    /// Release the rows of the merged batch `batch` of the ordered output
    /// row group at `position`, in every file it takes rows from, and keep
    /// it among the released merged batches until those files are cut.
    fn release_merged_batch(&mut self, position: usize, batch: ColumnBatch) {
        let row_group = &self.output_row_groups[position];
        let rows_per_file = &row_group.merged_batches[batch.batch].rows_per_file;
        let mut files = Vec::new();
        for (file, rows) in rows_per_file.iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            self.files[file].start_decoding_rows(
                batch.column,
                rows.end,
                row_group.find_rows_end_of_file(file),
                &mut self.requests,
            );
            files.push(file);
        }
        let column = batch.column;
        self.released_batches
            .push_back(ReleasedBatch { column, files });
    }

    /// Forget the released merged batches, from the oldest, whose rows were
    /// cut for the decoders in every file they take rows from. It stops at
    /// the first batch with a file that is not cut yet, and at that file:
    /// this runs every time the compacter does, so it looks at no file it
    /// has found cut before, and at no batch behind one that still waits.
    fn forget_cut_batches(&mut self) {
        while let Some(batch) = self.released_batches.front_mut() {
            while let Some(&file) = batch.files.last() {
                if !self.files[file].is_cut_through(batch.column, &self.requests) {
                    return;
                }
                batch.files.pop();
            }
            self.released_batches.pop_front();
        }
    }

    /// Mark as required the rows the output cannot go on without, so that
    /// they are cut for the decoders whatever the memory budget says: the
    /// released rows of the next merged batch to send of the first unsent
    /// column of the oldest output row group. Their cutters may have been
    /// refused room for them.
    ///
    /// The batch is required once any of these holds:
    ///
    /// - Part of it has arrived decoded. That part cannot be sent on
    ///   without the rest, so finishing the batch is the only way its
    ///   memory is given back.
    /// - The budget is within its limit.
    /// - No output row group is being encoded or stored, so nothing else
    ///   would give memory back.
    ///
    /// Otherwise the read waits for the row group that is being stored.
    ///
    /// Returns whether any row became required that was not.
    fn require_rows_the_output_waits_for(&mut self) -> bool {
        let Some(row_group) = self.output_row_groups.front() else {
            return false;
        };
        let Some(next) = row_group.find_first_unsent() else {
            return false;
        };
        let batch = (row_group.output_idx, next);
        if self.batch_required_whole == Some(batch) {
            return false;
        }
        let rows_per_file = &row_group.merged_batches[next.batch].rows_per_file;
        let rows_of_files = rows_per_file
            .iter()
            .enumerate()
            .filter(|(_, rows)| !rows.is_empty());
        let memory_budget = &self.requests.memory_budget;
        let waits_for_stored_row_group = memory_budget.has_output_row_group_in_flight()
            && !memory_budget.has_room_for(0)
            && !rows_of_files
                .clone()
                .any(|(file, rows)| self.files[file].is_decoded(next.column, rows));
        if waits_for_stored_row_group {
            return false;
        }
        let is_every_row_released = rows_of_files
            .clone()
            .all(|(file, rows)| rows.end <= self.files[file].released_rows_end[next.column]);
        let mut has_required_rows = false;
        for (file, rows) in rows_of_files {
            has_required_rows |=
                self.files[file].require_rows(next.column, rows, &mut self.requests);
        }
        if is_every_row_released {
            self.batch_required_whole = Some(batch);
        }
        has_required_rows
    }

    /// Let the workers decompress and decode sort keys further ahead than
    /// the merge has asked for, so that it does not have to wait for them.
    /// Returns whether the decoding of any key was started.
    ///
    /// The keys of the row groups to merge are released a range of rows at
    /// a time, each row group in turn, while the memory budget is within
    /// its limit, and the next range of a read once the range before it
    /// was cut for the decoders.
    /// They are released for as many rows ahead of the merge as one output
    /// row group holds, split evenly among the files being merged: the
    /// next output row group takes about that many rows of each. Keys
    /// decoded further ahead would stay in memory for longer. The merge
    /// needs these keys for certain, and every worker waits with it when
    /// it has to wait for them, so they are not held to the room for work
    /// ahead.
    fn start_decoding_sort_keys_ahead(&mut self) -> bool {
        if self.are_sort_keys_ahead_released {
            return false;
        }
        let mut has_started = false;
        let mut is_key_held_back = false;
        let output_row_group_rows = self.row_group_being_ordered.row_limit;
        let key_rows_ahead = output_row_group_rows / self.merge.count_files_to_merge().max(1);
        loop {
            let mut has_started_range = false;
            for &row_group in self.merge.row_groups_to_merge() {
                let file = &mut self.files[row_group.file];
                let row_group_rows = file.row_groups[row_group.row_group].rows.clone();
                let rows_end = row_group_rows
                    .end
                    .min(self.merge.count_merged_rows(row_group.file) + key_rows_ahead as u64);
                for &column in &self.sort_columns {
                    let released_rows_end = file.released_rows_end[column];
                    // The file's rows are released in file order, so a row
                    // group waits until the one before it is released.
                    if released_rows_end < row_group_rows.start || rows_end <= released_rows_end {
                        continue;
                    }
                    let next_rows_end = released_rows_end + 1;
                    let unrequested_bytes = file.count_unrequested_bytes(column, next_rows_end);
                    if !self.requests.memory_budget.has_room_for(unrequested_bytes) {
                        return has_started;
                    }
                    if !file.is_ready_to_release_rows(column, next_rows_end, &self.requests) {
                        is_key_held_back = true;
                        continue;
                    }
                    file.start_decoding_rows(
                        column,
                        next_rows_end,
                        next_rows_end,
                        &mut self.requests,
                    );
                    has_started_range = true;
                    has_started = true;
                }
            }
            if !has_started_range {
                self.are_sort_keys_ahead_released = !is_key_held_back;
                return has_started;
            }
        }
    }

    /// Request, from disk, column chunks before their rows are to be
    /// decoded. Returns whether anything was requested.
    ///
    /// Every chunk is needed for certain, so this only moves its disk read
    /// earlier. The chunks are requested in the order the merge takes rows
    /// from their row groups, every column of a row group before the next
    /// row group, for as long as there is room to fetch ahead (see
    /// [`ReadRequests::has_room_to_fetch_ahead`]). They then wait,
    /// compressed, until their rows are released.
    fn fetch_other_columns_ahead(&mut self) -> bool {
        let mut has_requested = false;
        while let Some(&row_group) = self
            .row_groups_in_merge_order
            .get(self.next_row_group_to_fetch_ahead)
        {
            let file_row_group = &mut self.files[row_group.file].row_groups[row_group.row_group];
            for column in 0..file_row_group.columns.len() {
                let read = &file_row_group.columns[column];
                if read.is_requested {
                    continue;
                }
                if !self.requests.has_room_to_fetch_ahead(read.compressed_bytes) {
                    return has_requested;
                }
                has_requested |= file_row_group.request_column(column, &mut self.requests);
            }
            self.next_row_group_to_fetch_ahead += 1;
        }
        has_requested
    }
}
