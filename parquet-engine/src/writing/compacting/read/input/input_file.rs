//! One input file of a compaction, and what was read of it.
//!
//! An [`InputFile`] is what the compaction read gets a file's rows from. It
//! is told which columns of which row groups to fetch
//! ([`FileRowGroup::request_column`]) and which rows of a column to decode
//! ([`InputFile::start_decoding_rows`]), which it does for a read only
//! once the rows it released before are cut for the decoders: pages are
//! then not decompressed further ahead than the memory budget lets them
//! be used. It keeps the decoded values that
//! come back ([`FileRowGroup::store_decoded_values`]) and hands them out
//! ([`InputFile::take_input_values`]).
//!
//! It does not know why rows are wanted: the merge order and the output row
//! groups are the compaction read's. It fetches, decompresses and decodes
//! nothing itself: it asks through the [`ReadRequests`] that all files
//! share.
//!
//! Rows are numbered per file here ("file rows"): row 0 is the first row of
//! the file's first row group, and the numbering continues through the
//! file's later row groups. A [`ColumnRead`] numbers the rows of its own
//! row group from 0.

use std::collections::BTreeMap;
use std::ops::Range;

use arrow_array::Array;
use arrow_schema::DataType;
use dispatch::Projection;

use super::decoded_values::DecodedValues;
use super::read_requests::ReadRequests;
use crate::ParquetTable;
use crate::reading::DECODE_RANGE_ROWS;
use crate::types::leaves::projected_leaves;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::writing::compacting::read::decoded_size::DecodedSize;
use crate::writing::compacting::read::output::InputValues;
use crate::writing::compacting::read::pipeline::gated_reads::SORT_KEY_RANGE_ROWS;
use crate::writing::compacting::read::row_order::key_merge::{RowGroupKeyBounds, SortKeyBounds};
use crate::writing::error::{WriteError, WriteResult};

/// The fewest rows of a read that are released at a time, unless the
/// place in the output of fewer of them is decided. Rows are
/// released as the output takes them, and when many files are merged
/// together it takes few rows of each at a time: a release of a handful
/// of rows would cost more to pass through the pipeline than to decode.
const LEAST_ROWS_RELEASED: u32 = 1024;

/// The most rows of a read that are released at a time while memory has
/// room for work ahead, when more are asked for or the place in the
/// output of more is decided: as many as a scan decodes in one go.
const MOST_ROWS_RELEASED_AHEAD: u32 = DECODE_RANGE_ROWS;

/// The read of one column of one input row group.
pub(crate) struct ColumnRead {
    /// The size of the column's chunk in the file, from the footer. A
    /// request for the column fetches exactly this many bytes.
    pub(crate) compressed_bytes: usize,
    /// What the column's decoded values own. The read's cutter counts
    /// that for the rows it cuts, and it is given back as they arrive
    /// decoded.
    decoded_size: DecodedSize,
    /// How many rows the row group holds.
    row_count: u32,
    /// Whether the files are sorted by the column. The merge compares the
    /// keys of the same rows of every sort column, so the rows of a sort
    /// column are released in ranges of the same rows in each:
    /// [`SORT_KEY_RANGE_ROWS`] at a time. How many keys the merge will need
    /// is not known before it has compared them.
    is_sort_column: bool,
    /// Whether the column's chunk was requested from the pipeline.
    pub(crate) is_requested: bool,
    /// Every row before this one was released to be decompressed and
    /// decoded.
    released_rows_end: u32,
    /// Every row before this one has arrived decoded.
    decoded_rows_end: u32,
    /// The decoded values that still hold rows to send on, by their first
    /// row. They arrive in any order.
    unsent_values: BTreeMap<u32, InputValues>,
}

impl ColumnRead {
    /// The read of table column `column` of the row group at `row_group` in
    /// the list of row groups of `table`, with nothing requested yet. The
    /// chunk's size is the footer's, summed over the column's leaves.
    /// The decoded size is that of the column's type in this row group.
    /// `is_sort_column` says whether the files are sorted by the column.
    fn new(
        table: &ParquetTable,
        row_group: usize,
        column: usize,
        is_sort_column: bool,
    ) -> WriteResult<Self> {
        let row_group = QueryRowGroupMetadata::new(table, row_group, RowSelection::All);
        let fields = row_group.get_metadata().schema.fields();
        let mut compressed_bytes = 0;
        for leaf in projected_leaves(fields, &row_group, &Projection::columns([column])) {
            let chunk = &row_group.columns()[leaf];
            if !chunk.absent {
                compressed_bytes += chunk.total_compressed_size as usize;
            }
        }
        Ok(Self {
            compressed_bytes,
            decoded_size: DecodedSize::compute_for_field(&fields[column])?,
            row_count: row_group.num_rows() as u32,
            is_sort_column,
            is_requested: false,
            released_rows_end: 0,
            decoded_rows_end: 0,
            unsent_values: BTreeMap::new(),
        })
    }

    /// The end of the released rows if every row before `rows_end` were
    /// released: `rows_end`, or [`LEAST_ROWS_RELEASED`] rows past the rows
    /// already released if that is further, but not past
    /// `rows_end_limit`. That is the end of the rows that the output row
    /// group being decoded takes: a row past it would stay in memory,
    /// decoded, until every other column of that row group is written.
    /// For a sort column, whose rows are decoded to decide the order of
    /// the output, `rows_end` rounded up to the end of the range of
    /// [`SORT_KEY_RANGE_ROWS`] rows it falls in. Where the rows already
    /// released end, if those include `rows_end`.
    fn find_released_rows_end_for(&self, rows_end: u32, rows_end_limit: u32) -> u32 {
        if rows_end <= self.released_rows_end {
            return self.released_rows_end;
        }
        if self.is_sort_column {
            return rows_end
                .next_multiple_of(SORT_KEY_RANGE_ROWS)
                .min(self.row_count);
        }
        let least_rows_end = (self.released_rows_end + LEAST_ROWS_RELEASED).min(rows_end_limit);
        rows_end.max(least_rows_end)
    }

    /// Keep `values`, decoded values of the column that arrived, whose
    /// first row is row `first_row` of the row group.
    fn store_values(&mut self, first_row: u32, values: InputValues) {
        self.unsent_values.insert(first_row, values);
        while let Some(next) = self.unsent_values.get(&self.decoded_rows_end) {
            self.decoded_rows_end += next.values.len() as u32;
        }
    }

    /// Append the decoded rows `rows` of the row group to `sources`, as
    /// slices of the values they arrived in, and let go of the values whose
    /// last row is among them. The memory budget counts values until every
    /// slice of them is dropped too.
    ///
    /// Rows are taken in row order, each once, so values whose last row is
    /// taken hold no row that is still to be taken.
    fn take_rows(&mut self, rows: Range<u32>, sources: &mut Vec<InputValues>) {
        let mut first_row = rows.start;
        while first_row < rows.end {
            let (&values_first_row, unsent) = self
                .unsent_values
                .range(..=first_row)
                .next_back()
                .expect("rows are taken after they have arrived decoded");
            let values_rows_end = values_first_row + unsent.values.len() as u32;
            let taken_rows_end = rows.end.min(values_rows_end);
            sources.push(InputValues {
                values: unsent.values.slice(
                    (first_row - values_first_row) as usize,
                    (taken_rows_end - first_row) as usize,
                ),
            });
            if taken_rows_end == values_rows_end {
                self.unsent_values.remove(&values_first_row);
            }
            first_row = taken_rows_end;
        }
    }
}

/// One row group of an input file, with the reads of its columns.
pub(crate) struct FileRowGroup {
    /// The row group's index in the table's list of row groups.
    pub(crate) table_index: usize,
    /// The file rows the row group holds.
    pub(crate) rows: Range<u64>,
    /// The read of each column of the table.
    pub(crate) columns: Vec<ColumnRead>,
}

impl FileRowGroup {
    /// The row of the row group that file row `file_rows_end` is, or the
    /// row group's end if that file row is past it.
    fn find_rows_end_within(&self, file_rows_end: u64) -> u32 {
        (file_rows_end.min(self.rows.end) - self.rows.start) as u32
    }

    /// Request the chunk of table column `column` from the pipeline. Does
    /// nothing if it was requested before. Returns whether the request was
    /// made now.
    pub(crate) fn request_column(&mut self, column: usize, requests: &mut ReadRequests) -> bool {
        let read = &mut self.columns[column];
        if read.is_requested {
            return false;
        }
        read.is_requested = true;
        requests.request_column(self.table_index, column, read.compressed_bytes);
        true
    }

    /// How many bytes a release of rows of table column `column` would
    /// have requested of its file: the size of the column's chunk, if it
    /// was not requested yet.
    fn count_unrequested_bytes(&self, column: usize) -> usize {
        let read = &self.columns[column];
        match read.is_requested {
            true => 0,
            false => read.compressed_bytes,
        }
    }

    /// Whether every released row of table column `column` was cut for the
    /// decoders. More rows of a read are released only then: a read whose
    /// cutter waits for room would otherwise have page after page
    /// decompressed behind the rows that wait.
    fn is_cut_through(&self, column: usize, requests: &ReadRequests) -> bool {
        let read = requests.gated_reads.index_read(self.table_index, column);
        requests.gated_reads.find_cut_rows_end(read) >= self.columns[column].released_rows_end
    }

    /// Let every row of table column `column` before `rows_end` be
    /// decompressed, and cut for the decoders once the memory budget has
    /// room, requesting the column's chunk first if it was not requested.
    ///
    /// The rows asked for are released, and no fewer than
    /// [`LEAST_ROWS_RELEASED`] unless that reaches past `rows_end_limit`,
    /// the end of the rows the output row group being decoded takes. While
    /// the memory budget has room for work ahead, the rows after them up
    /// to there are released too, [`MOST_ROWS_RELEASED_AHEAD`] rows in
    /// all: the output takes them next, and more rows decoded in one go
    /// cost less per row. Without that room, rows released beyond those
    /// asked for would only stay in memory, decoded, until the output
    /// gets to them.
    fn start_decoding_rows(
        &mut self,
        column: usize,
        rows_end: u32,
        rows_end_limit: u32,
        requests: &mut ReadRequests,
    ) {
        self.request_column(column, requests);
        let read = &mut self.columns[column];
        let asked_rows_end = read.find_released_rows_end_for(rows_end, rows_end_limit);
        let ahead_rows_end = (read.released_rows_end + MOST_ROWS_RELEASED_AHEAD)
            .min(rows_end_limit)
            .max(asked_rows_end);
        read.released_rows_end = match requests.memory_budget.has_room_ahead_for(0) {
            true => ahead_rows_end,
            false => asked_rows_end,
        };
        requests.release_rows_before(self.table_index, column, read.released_rows_end);
    }

    /// Keep the decoded values of one of the row group's columns that came
    /// back from the pipeline, until their rows are taken. What their
    /// cutter counted for them in the memory budget, the most their type
    /// lets them own, is given back: the budget counts the blocks they lie
    /// in by now.
    pub(crate) fn store_decoded_values(
        &mut self,
        decoded: DecodedValues,
        requests: &mut ReadRequests,
    ) -> WriteResult<()> {
        let read = &mut self.columns[decoded.column];
        let rows = decoded.first_row..decoded.first_row + decoded.values.len() as u32;
        if rows.end > read.released_rows_end {
            return Err(WriteError::CompactionRowCountMismatch);
        }
        requests
            .memory_budget
            .subtract(read.decoded_size.count_bytes_of_rows(&rows));
        let values = InputValues {
            values: decoded.values,
        };
        read.store_values(rows.start, values);
        Ok(())
    }
}

/// One input file of a compaction.
pub(crate) struct InputFile {
    /// The file's row groups that hold rows, in file order.
    pub(crate) row_groups: Vec<FileRowGroup>,
}

impl InputFile {
    /// The files of `table` that hold rows, in the table's order, with
    /// nothing requested of them yet.
    ///
    /// A table lists the row groups of all its files in one list, each
    /// file's row groups together and in file order. A row group whose index
    /// within its file is not higher than the previous row group's therefore
    /// starts a new file. `sort_columns` are the table columns the files
    /// are sorted by.
    pub(crate) fn list_files_of(
        table: &ParquetTable,
        sort_columns: &[usize],
    ) -> WriteResult<Vec<InputFile>> {
        let column_count = table.schema().fields().len();
        let mut files: Vec<InputFile> = Vec::new();
        let mut previous_index_in_file = None;
        for (table_index, row_group) in table.row_groups().iter().enumerate() {
            let starts_new_file = previous_index_in_file
                .is_none_or(|previous| row_group.file_row_group_idx <= previous);
            previous_index_in_file = Some(row_group.file_row_group_idx);
            if starts_new_file {
                files.push(InputFile {
                    row_groups: Vec::new(),
                });
            }
            let file = files.last_mut().unwrap();
            let row_group_rows = row_group.num_rows as u64;
            if row_group_rows > 0 {
                let first_row = file.count_rows();
                file.row_groups.push(FileRowGroup {
                    table_index,
                    rows: first_row..first_row + row_group_rows,
                    columns: (0..column_count)
                        .map(|column| {
                            let is_sort_column = sort_columns.contains(&column);
                            ColumnRead::new(table, table_index, column, is_sort_column)
                        })
                        .collect::<WriteResult<_>>()?,
                });
            }
        }
        files.retain(|file| !file.row_groups.is_empty());
        Ok(files)
    }

    /// How many rows the file holds: its last row group ends with the
    /// file's last row.
    fn count_rows(&self) -> u64 {
        self.row_groups
            .last()
            .map_or(0, |row_group| row_group.rows.end)
    }

    /// What the file's statistics say about each of its row groups, in
    /// file order: its row count and the bounds of the first sort column.
    /// `sort_columns` are the table columns the file is sorted by, and
    /// `key_types` their types.
    pub(crate) fn read_key_bounds(
        &self,
        table: &ParquetTable,
        sort_columns: &[usize],
        key_types: &[DataType],
    ) -> WriteResult<Vec<RowGroupKeyBounds>> {
        self.row_groups
            .iter()
            .map(|file_row_group| {
                let row_group = &table.row_groups()[file_row_group.table_index];
                Ok(RowGroupKeyBounds {
                    row_count: file_row_group.rows.end - file_row_group.rows.start,
                    first_key_bounds: sort_columns
                        .first()
                        .zip(key_types.first())
                        .map(|(&column, key_type)| {
                            SortKeyBounds::from_statistics(row_group, column, key_type)
                        })
                        .transpose()?,
                })
            })
            .collect()
    }

    /// The places, among the file's row groups, of those that hold the
    /// file rows `rows`, which must not be empty.
    fn find_row_groups_of_rows(&self, rows: &Range<u64>) -> Range<usize> {
        let first = self
            .row_groups
            .partition_point(|row_group| row_group.rows.end <= rows.start);
        let end = self
            .row_groups
            .partition_point(|row_group| row_group.rows.start < rows.end);
        first..end
    }

    /// Every file row of table column `column` before this one was released
    /// to be decompressed and decoded.
    ///
    /// A file's rows are released in file order, so this is where the
    /// released rows end in the file's first row group that is not released
    /// whole.
    pub(crate) fn find_released_rows_end(&self, column: usize) -> u64 {
        let first_partly_released = self.row_groups.partition_point(|row_group| {
            let read = &row_group.columns[column];
            read.released_rows_end == read.row_count
        });
        match self.row_groups.get(first_partly_released) {
            Some(row_group) => {
                row_group.rows.start + row_group.columns[column].released_rows_end as u64
            }
            None => self.count_rows(),
        }
    }

    /// The file's row groups that hold the file rows of table column
    /// `column` before `rows_end` that are not released yet. None if every
    /// such row is released.
    fn find_row_groups_to_release(&self, column: usize, rows_end: u64) -> &[FileRowGroup] {
        let released_rows_end = self.find_released_rows_end(column);
        if rows_end <= released_rows_end {
            return &[];
        }
        &self.row_groups[self.find_row_groups_of_rows(&(released_rows_end..rows_end))]
    }

    /// How many bytes releasing every file row of table column `column`
    /// before `rows_end` would request of the file: the chunks of the
    /// column that hold rows not released yet and were not requested.
    pub(crate) fn count_unrequested_bytes(&self, column: usize, rows_end: u64) -> usize {
        let row_groups = self.find_row_groups_to_release(column, rows_end).iter();
        row_groups
            .map(|row_group| row_group.count_unrequested_bytes(column))
            .sum()
    }

    /// Whether the file rows of table column `column` before `rows_end`
    /// that are not released yet may be released now: every row released
    /// of their reads before was cut for the decoders (see
    /// [`FileRowGroup::is_cut_through`]).
    pub(crate) fn is_ready_to_release_rows(
        &self,
        column: usize,
        rows_end: u64,
        requests: &ReadRequests,
    ) -> bool {
        let mut row_groups = self.find_row_groups_to_release(column, rows_end).iter();
        row_groups.all(|row_group| row_group.is_cut_through(column, requests))
    }

    /// Whether every released row of table column `column` was cut for the
    /// decoders, in every row group of the file.
    pub(crate) fn is_cut_through(&self, column: usize, requests: &ReadRequests) -> bool {
        let mut row_groups = self.row_groups.iter();
        row_groups.all(|row_group| row_group.is_cut_through(column, requests))
    }

    /// Let every file row of table column `column` before `rows_end` be
    /// decompressed, and cut for the decoders once the memory budget has
    /// room, requesting the chunks that hold them first if they were not
    /// requested. Does nothing for rows that were released
    /// before. Returns whether any row was released. `rows_end_limit` is
    /// the file row right after the last that the output row group being
    /// decoded takes from the file, or `rows_end` for the rows of a sort
    /// column that are decoded to decide the order of the output: no
    /// other row past it is released.
    pub(crate) fn start_decoding_rows(
        &mut self,
        column: usize,
        rows_end: u64,
        rows_end_limit: u64,
        requests: &mut ReadRequests,
    ) -> bool {
        let released_rows_end = self.find_released_rows_end(column);
        if rows_end <= released_rows_end {
            return false;
        }
        let row_groups = self.find_row_groups_of_rows(&(released_rows_end..rows_end));
        for row_group in &mut self.row_groups[row_groups] {
            let rows_end = row_group.find_rows_end_within(rows_end);
            let rows_end_limit = row_group.find_rows_end_within(rows_end_limit);
            row_group.start_decoding_rows(column, rows_end, rows_end_limit, requests);
        }
        true
    }

    /// Mark the file rows `rows` of table column `column`, which must not
    /// be empty and are released, as rows the output cannot go on
    /// without: they are cut for the decoders whatever the memory budget
    /// says.
    ///
    /// So are the rows that were released along with them: the rows of a
    /// read are cut up to where its released rows end, so the rows asked
    /// for are not cut while a later released row waits for room.
    pub(crate) fn require_rows(
        &self,
        column: usize,
        rows: &Range<u64>,
        requests: &mut ReadRequests,
    ) {
        for row_group in &self.row_groups[self.find_row_groups_of_rows(rows)] {
            let released_rows_end = row_group.columns[column].released_rows_end;
            requests.require_rows_before(row_group.table_index, column, released_rows_end);
        }
    }

    /// Whether the file rows `rows` of table column `column`, which must
    /// not be empty, have all arrived decoded.
    pub(crate) fn is_decoded(&self, column: usize, rows: &Range<u64>) -> bool {
        self.row_groups[self.find_row_groups_of_rows(rows)]
            .iter()
            .all(|row_group| {
                row_group.find_rows_end_within(rows.end)
                    <= row_group.columns[column].decoded_rows_end
            })
    }

    /// Append the decoded file rows `rows` of table column `column`, which
    /// must not be empty, to `sources`, in file order, as slices of the
    /// values they arrived in.
    pub(crate) fn take_input_values(
        &mut self,
        column: usize,
        rows: Range<u64>,
        sources: &mut Vec<InputValues>,
    ) {
        let row_groups = self.find_row_groups_of_rows(&rows);
        for row_group in &mut self.row_groups[row_groups] {
            let first_row = rows.start.saturating_sub(row_group.rows.start) as u32;
            let rows_end = row_group.find_rows_end_within(rows.end);
            row_group.columns[column].take_rows(first_row..rows_end, sources);
        }
    }
}
