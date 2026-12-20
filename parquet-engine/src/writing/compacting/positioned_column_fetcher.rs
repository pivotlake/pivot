//! Restore output order and request non-key columns a fetch at a time: the
//! first [`OUTPUT_ROW_GROUPS_IN_FIRST_FETCH`] output row groups, then
//! [`OUTPUT_ROW_GROUPS_PER_FETCH`] at a time. Each fetch can span several
//! merges.
//!
//! The merge preserves each input file's order. Even when files interleave,
//! each input row group contributes one contiguous range per fetch.
//!
//! The fetcher lists each fetch's reads and hands them to the
//! [`ReadScheduler`], which requests them and allows their rows to be
//! decoded as the output advances.
//!
//! A column chunk is one read, unless it is one leaf of several pages with
//! no dictionary page. Such a column chunk, which is where most of the bytes
//! are, is read a few pages at a time, each read starting where a page
//! begins.
//!
//! A fetch usually ends inside an input row group, and inside a page of
//! each of its columns. A read of a column chunk read by page runs on to the
//! end of that page. Its rows past the fetch wait, as pages, for the next
//! fetch, which allows them to be decoded instead of reading the page again.
//! A column chunk read whole is read again by the next fetch that takes
//! rows from it: until that fetch got to its column, all of it would wait
//! decompressed, and so would every other column's.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use crossbeam_queue::ArrayQueue;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory};
use indexmap::IndexMap;

use super::MergedRows;
use super::read_scheduler::{ColumnReads, ReadScheduler};
use crate::reading::record_batch_metadata::{
    global_row_group, global_row_group_column, row_index, row_position_column,
};
use crate::types::metadata::{DecodeLimit, QueryRowGroupMetadata, RowSelection};
use crate::writing::encoder::SourceRun;
use crate::{ParquetTable, op_err};

/// Output row groups whose non-key columns are requested together, once the
/// merge has ordered all their rows. The inputs of a whole fetch are in
/// memory at its peak, so a larger fetch holds more. A fetch boundary splits
/// the input row groups it falls in, and a page that both sides need is read
/// and decoded for both, so a smaller fetch repeats more work.
const OUTPUT_ROW_GROUPS_PER_FETCH: usize = 64;

/// Output row groups in the first fetch. Until it is requested only the sort
/// columns can be encoded, so it is small and the other columns start early.
const OUTPUT_ROW_GROUPS_IN_FIRST_FETCH: usize = 16;

/// The most compressed bytes one read of a column chunk of many pages asks
/// for, when that is more than one page. The rows a read brings in beyond the
/// output row group being filled wait decoded for the next ones, for every
/// input file at once, so a smaller read holds less.
const MAX_BYTES_OF_A_READ_BY_PAGE: usize = 512 * 1024;

/// How far the rows of one column chunk may be decoded: up to the end of
/// the output row groups the scheduler has allowed the column to decode.
/// Every read of the column chunk shares it.
struct OutputOrderLimit {
    /// The column's index in the table schema.
    column: usize,
    /// The rows each fetch takes from the input row group, in row order. A
    /// fetch that takes rows a read of an earlier fetch already brought in
    /// adds itself here, which is what allows those rows to be decoded.
    rows_by_fetch: RwLock<Vec<FetchRows>>,
}

/// The rows one fetch takes from an input row group.
struct FetchRows {
    /// For each table column, how many of the fetch's output row groups,
    /// from the first, the scheduler has allowed the column to decode.
    groups_allowed_by_column: Arc<[AtomicUsize]>,
    /// The rows go to consecutive output row groups of the fetch: the
    /// exclusive end row of each run, and which output row group takes it.
    output_groups: Arc<[(u32, usize)]>,
}

impl DecodeLimit for OutputOrderLimit {
    /// The rows of every output row group allowed so far, and never past
    /// the fetch that takes `first_row`.
    fn find_end_of_rows_to_decode_from(&self, first_row: u32) -> Option<u32> {
        let rows_by_fetch = self.rows_by_fetch.read().unwrap();
        // No fetch has taken the rows a read brought in past its own fetch.
        let fetch_rows = rows_by_fetch.iter().find(|fetch_rows| {
            fetch_rows
                .output_groups
                .last()
                .is_some_and(|&(end_row, _)| end_row > first_row)
        })?;
        let runs = &fetch_rows.output_groups;
        let first_run = runs.partition_point(|&(end_row, _)| end_row <= first_row);
        let groups_allowed =
            fetch_rows.groups_allowed_by_column[self.column].load(Ordering::Relaxed);
        runs[first_run..]
            .iter()
            .take_while(|&&(_, output_group)| output_group < groups_allowed)
            .last()
            .map(|&(end_row, _)| end_row)
    }
}

/// A column chunk some read has brought in further than the fetches so far
/// take its rows.
struct ColumnChunkReadPastItsFetch {
    limit: Arc<OutputOrderLimit>,
    /// The exclusive end row of the column chunk's last read.
    end_row: u32,
}

pub(super) struct FetchOrder {
    /// One contiguous row range per input group, in order of first appearance
    /// in the merged output. Every non-key column requests groups in this order.
    pub rows_to_read: IndexMap<usize, Range<u32>>,
    /// Row order shared by all non-key columns, in output row group order.
    pub(super) output_groups: Vec<OutputRowGroupOrder>,
    /// First output row group in this fetch, relative to the whole compaction.
    pub(super) first_output_group: usize,
    /// For each table column, how many of the fetch's output row groups, from
    /// the first, the scheduler has allowed the column to decode.
    pub(super) groups_allowed_by_column: Arc<[AtomicUsize]>,
}

/// For sources [(2, 10..12), (7, 4..5)], one row of source 0, one of source
/// 1 and one of source 0 select row 10 from group 2, row 4 from group 7,
/// then row 11 from group 2. Each source advances in order, so we need no
/// per-row offsets.
pub(super) struct OutputRowGroupOrder {
    /// Global input row group and the rows it contributes to this output group.
    pub source_ranges: Vec<(u32, Range<u32>)>,
    /// The output rows as runs of rows from one source, each an index into
    /// source_ranges. Empty when fragments are already in output order.
    pub source_runs: Arc<Vec<SourceRun>>,
}

pub(super) type FetchOrderQueue = ArrayQueue<Arc<FetchOrder>>;

pub(super) struct PositionedColumnFetcher {
    /// Supplies the metadata for each input row group we request.
    table: Arc<ParquetTable>,
    /// Rows in each full output group. The final group may be shorter.
    output_row_group_rows: usize,
    /// One single-column projection per non-key column, in schema order.
    non_key_projections: Vec<Arc<dispatch::Projection>>,
    /// Requests the reads of each fetch as the output advances.
    read_scheduler: Arc<Mutex<ReadScheduler>>,

    /// Merged batches waiting for earlier output rows, keyed by their first
    /// output row. Forward each batch when its key matches `next_output_row`.
    out_of_order_batches: BTreeMap<u64, MergedRows>,
    /// Zero-based position of the next output row to forward.
    next_output_row: u64,

    /// Output groups being assembled for the next fetch.
    current_output_groups: Vec<OutputRowGroupOrder>,
    /// Input row groups and their ranges for the unfinished output group.
    current_source_ranges: Vec<(u32, Range<u32>)>,
    /// The rows of the unfinished output group as runs of one source, each
    /// an index into current_source_ranges, when sources interleave.
    current_source_runs: Vec<SourceRun>,
    /// Indexed by global input row group. Only sources in the current group have an index.
    source_index_by_input_group: Vec<Option<usize>>,
    /// Orders published to the coordinator before the corresponding reads.
    fetch_orders: Arc<FetchOrderQueue>,
    /// For each input file schema, by its address, the leaves each non-key
    /// column is stored in.
    leaves_by_schema: HashMap<usize, Vec<Vec<usize>>>,
    /// The column chunks read further than the fetches so far take, by
    /// column and input row group.
    column_chunks_read_past_their_fetch: HashMap<(usize, u32), ColumnChunkReadPastItsFetch>,
}

impl PositionedColumnFetcher {
    pub(super) fn new(
        table: Arc<ParquetTable>,
        output_row_group_rows: usize,
        non_key_projections: Vec<Arc<dispatch::Projection>>,
        fetch_orders: Arc<FetchOrderQueue>,
        read_scheduler: Arc<Mutex<ReadScheduler>>,
    ) -> Self {
        let input_group_count = table.row_groups().len();
        Self {
            table,
            output_row_group_rows,
            fetch_orders,
            non_key_projections,
            read_scheduler,
            out_of_order_batches: BTreeMap::new(),
            next_output_row: 0,
            current_output_groups: Vec::new(),
            current_source_ranges: Vec::new(),
            current_source_runs: Vec::new(),
            source_index_by_input_group: vec![None; input_group_count],
            leaves_by_schema: HashMap::new(),
            column_chunks_read_past_their_fetch: HashMap::new(),
        }
    }

    /// Fetches that `total_rows` output rows are requested in.
    pub(super) fn count_fetches(total_rows: usize, output_row_group_rows: usize) -> usize {
        let first_fetch_rows = OUTPUT_ROW_GROUPS_IN_FIRST_FETCH * output_row_group_rows;
        let later_fetch_rows = OUTPUT_ROW_GROUPS_PER_FETCH * output_row_group_rows;
        1 + total_rows
            .saturating_sub(first_fetch_rows)
            .div_ceil(later_fetch_rows)
    }

    /// Whether the output rows so far complete a fetch.
    fn ends_fetch(&self) -> bool {
        let output_rows = self.next_output_row as usize;
        let first_fetch_rows = OUTPUT_ROW_GROUPS_IN_FIRST_FETCH * self.output_row_group_rows;
        let later_fetch_rows = OUTPUT_ROW_GROUPS_PER_FETCH * self.output_row_group_rows;
        output_rows >= first_fetch_rows
            && (output_rows - first_fetch_rows).is_multiple_of(later_fetch_rows)
    }

    /// With no sort keys, the row counts alone determine every output group.
    /// Split input ranges at output boundaries without building per-row indices.
    pub(super) fn request_in_input_order(mut self) -> dispatch::UnaryResult<()> {
        for input_group in 0..self.table.row_groups().len() {
            let rows = self.table.row_groups()[input_group].num_rows as usize;
            let mut first_row = 0;
            while first_row < rows {
                let room = self.output_row_group_rows
                    - self.next_output_row as usize % self.output_row_group_rows;
                let length = room.min(rows - first_row);
                let end = first_row + length;
                self.current_source_ranges
                    .push((input_group as u32, first_row as u32..end as u32));
                self.next_output_row += length as u64;
                first_row = end;
                if length == room {
                    self.finish_output_group();
                }
                if self.ends_fetch() {
                    self.queue_fetch()?;
                }
            }
        }
        self.finish_output_group();
        self.queue_fetch()?;
        self.read_scheduler.lock().unwrap().finish_queuing()
    }

    /// Record where each row of the current output group comes from.
    ///
    /// The merge interleaves files but preserves the order within each file.
    /// For example, suppose five output rows come from these input positions.
    ///
    /// ```text
    /// Input row group    2   2   7   2   2
    /// Row within group  10  11   4  12  13
    /// ```
    ///
    /// Group 2 contributes 10..14 and group 7 contributes 4..5.
    /// Three runs preserve their interleaving. Take two rows from source 0,
    /// one from source 1, then two more from source 0.
    fn record_output_order(&mut self, rows: &RecordBatch) {
        // Arrow stores one group index per run of consecutive rows from the
        // same group. In the example the indices are [2, 7, 2] and the
        // exclusive run ends are [2, 3, 5]. A slice can start mid-run, so
        // pair its run ends with the first group index visible in the slice.
        let row_group_runs = global_row_group(rows);
        let row_group_indices = row_group_runs.values().as_primitive::<UInt32Type>();
        let first_run = row_group_runs.get_start_physical_index();
        let run_ends = row_group_runs.run_ends().sliced_values();
        let input_positions = row_index(rows).values();

        // A group can reappear later in this batch or in the next one.
        // Its next run always continues where its previous run ended.
        let mut run_start = 0;
        for (run_end, &row_group) in run_ends.zip(&row_group_indices.values()[first_run..]) {
            let run_end = run_end as usize;
            let first_row = input_positions[run_start];
            let last_row = input_positions[run_end - 1];

            let source_index = *self.source_index_by_input_group[row_group as usize]
                .get_or_insert_with(|| {
                    self.current_source_ranges
                        .push((row_group, first_row..first_row));
                    self.current_source_ranges.len() - 1
                });
            let source_rows = &mut self.current_source_ranges[source_index].1;
            debug_assert_eq!(source_rows.end, first_row);
            source_rows.end = last_row + 1;

            // Until a second source appears, all rows come from source zero.
            if self.current_source_ranges.len() > 1 {
                if self.current_source_runs.is_empty() {
                    self.current_source_runs.push(SourceRun {
                        source: 0,
                        rows: self.current_source_ranges[0].1.len() as u32,
                    });
                }
                let run_length = (run_end - run_start) as u32;
                match self.current_source_runs.last_mut() {
                    Some(last) if last.source == source_index as u32 => last.rows += run_length,
                    _ => self.current_source_runs.push(SourceRun {
                        source: source_index as u32,
                        rows: run_length,
                    }),
                }
            }
            run_start = run_end;
        }
    }

    fn finish_output_group(&mut self) {
        if self.current_source_ranges.is_empty() {
            return;
        }
        // Reset only the entries used by this output group.
        for &(input_group, _) in &self.current_source_ranges {
            self.source_index_by_input_group[input_group as usize] = None;
        }
        self.current_output_groups.push(OutputRowGroupOrder {
            source_ranges: std::mem::take(&mut self.current_source_ranges),
            source_runs: Arc::new(std::mem::take(&mut self.current_source_runs)),
        });
    }

    /// Split at output group boundaries so the sort columns and the non-key
    /// requests describe exactly the same input rows.
    fn send_sort_columns(
        &mut self,
        rows: &RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
    ) -> dispatch::UnaryResult<()> {
        let mut offset = 0;
        while offset < rows.num_rows() {
            let remaining = self.output_row_group_rows
                - self.next_output_row as usize % self.output_row_group_rows;
            let length = remaining.min(rows.num_rows() - offset);
            let slice = if length == rows.num_rows() {
                rows
            } else {
                &rows.slice(offset, length)
            };

            if !self.non_key_projections.is_empty() {
                self.record_output_order(slice);
                if length == remaining {
                    self.finish_output_group();
                }
            }

            let row_group = global_row_group_column(slice);
            let position = row_position_column(slice);
            for key in 0..row_group {
                sender.send(slice.project(&[key, row_group, position])?)?;
            }
            self.next_output_row += length as u64;
            if self.ends_fetch() {
                self.queue_fetch()?;
            }
            offset += length;
        }
        Ok(())
    }

    fn queue_fetch(&mut self) -> dispatch::UnaryResult<()> {
        if self.current_output_groups.is_empty() {
            return Ok(());
        }

        // Consecutive contributions from one input group are adjacent even
        // when they span multiple output groups. Combine them once per fetch
        // so every non-key column can request the same contiguous read.
        let output_groups = std::mem::take(&mut self.current_output_groups);
        let mut rows_to_read = IndexMap::<usize, Range<u32>>::new();
        for group in &output_groups {
            for (input_group, rows) in &group.source_ranges {
                rows_to_read
                    .entry(*input_group as usize)
                    .and_modify(|previous| {
                        debug_assert_eq!(previous.end, rows.start);
                        previous.end = rows.end;
                    })
                    .or_insert_with(|| rows.clone());
            }
        }
        // Include the final group even when it is only partially filled.
        let groups_so_far = (self.next_output_row as usize).div_ceil(self.output_row_group_rows);
        let first_output_group = groups_so_far - output_groups.len();
        let column_count = self.table.schema().fields().len();
        let order = Arc::new(FetchOrder {
            rows_to_read,
            output_groups,
            first_output_group,
            groups_allowed_by_column: (0..column_count).map(|_| AtomicUsize::new(0)).collect(),
        });

        // A read can reach the coordinator as soon as its request is queued.
        self.fetch_orders
            .push(order.clone())
            .map_err(|_| op_err(std::io::Error::other("fetch order queue full")))?;
        self.queue_reads_of(&order)
    }

    /// List the reads of a fetch's non-key columns and hand them to the
    /// scheduler.
    fn queue_reads_of(&mut self, order: &Arc<FetchOrder>) -> dispatch::UnaryResult<()> {
        // Input rows stay in order across output groups, so each input row
        // group's rows go to consecutive output groups: the exclusive end row
        // of each, and which output group of the fetch it is.
        let mut output_group_runs = HashMap::<u32, Vec<(u32, usize)>>::new();
        for (output_group, group) in order.output_groups.iter().enumerate() {
            for (input_group, rows) in &group.source_ranges {
                output_group_runs
                    .entry(*input_group)
                    .or_default()
                    .push((rows.end, output_group));
            }
        }
        let output_groups_by_input_group: HashMap<u32, Arc<[(u32, usize)]>> = output_group_runs
            .into_iter()
            .map(|(input_group, runs)| (input_group, runs.into()))
            .collect();
        let follows_output = self.read_scheduler.lock().unwrap().follows_output();

        let mut columns_read_whole = Vec::new();
        let mut columns_read_by_page = Vec::new();
        for (non_key_column, projection) in self.non_key_projections.iter().enumerate() {
            let column = projection.indices()[0];
            let mut reads = Vec::new();
            let mut leaf_count = 1;
            let mut is_read_by_page = false;
            let mut compressed_bytes = 0;
            // A column chunk is decompressed from the first output row group
            // that takes its rows to the last. The bytes that begin to be
            // decompressed at each output row group of the fetch, less the
            // ones that were for the last time at the one before.
            let mut change_in_decompressed_bytes = vec![0isize; order.output_groups.len() + 1];
            for (&row_group, input_rows) in &order.rows_to_read {
                let input_projection = super::input_projection(&self.table, row_group, projection)?;
                let metadata = &self.table.row_groups()[row_group];
                let schema_address = Arc::as_ptr(&metadata.schema).addr();
                if !self.leaves_by_schema.contains_key(&schema_address) {
                    let mut leaves_by_column = Vec::with_capacity(self.non_key_projections.len());
                    for projection in &self.non_key_projections {
                        leaves_by_column.push(
                            QueryRowGroupMetadata::new(
                                &self.table,
                                row_group,
                                RowSelection::All,
                                super::input_projection(&self.table, row_group, projection)?,
                            )
                            .projected_leaves(),
                        );
                    }
                    self.leaves_by_schema
                        .insert(schema_address, leaves_by_column);
                }
                let leaves = &self.leaves_by_schema[&schema_address][non_key_column];
                leaf_count = leaf_count.max(leaves.len());
                let mut uncompressed_bytes = 0;
                for &leaf in leaves {
                    compressed_bytes += metadata.columns[leaf].total_compressed_size as usize;
                    uncompressed_bytes += metadata.columns[leaf].total_uncompressed_size as isize;
                }

                // An earlier fetch's read may have brought in the first rows
                // this fetch takes from the column chunk, up to the end of
                // the page that fetch ended in.
                let read_past_earlier_fetch = self
                    .column_chunks_read_past_their_fetch
                    .remove(&(column, row_group as u32));
                let first_row_to_read = match &read_past_earlier_fetch {
                    Some(read) => read.end_row,
                    None => input_rows.start,
                };

                // The pages of a column chunk read by page. A column of
                // several leaves is read whole: its leaves' pages begin at
                // different rows. So is a column chunk with a dictionary
                // page, which every read of it would fetch again.
                let pages_read_apart = match leaves[..] {
                    [leaf] if metadata.columns[leaf].dictionary_page_offset.is_none() => {
                        Some(metadata.list_pages(leaf)).filter(|pages| pages.len() > 1)
                    }
                    _ => None,
                };
                is_read_by_page |= pages_read_apart.is_some();

                // The reads of a column chunk read by page end where a page
                // begins, so the next fetch reads no page again. Reads
                // requested all at once have no fetch to wait for, and end
                // with their fetch.
                let mut last_row_to_read = input_rows.end.max(first_row_to_read);
                if follows_output && let Some(pages) = pages_read_apart {
                    last_row_to_read = pages
                        .iter()
                        .map(|page| page.first_row)
                        .find(|&first_row| first_row >= last_row_to_read)
                        .unwrap_or(metadata.num_rows as u32);
                }

                // Where the reads of this column chunk begin.
                let mut first_rows = Vec::new();
                if first_row_to_read < last_row_to_read {
                    first_rows.push(first_row_to_read);
                }
                if let Some(pages) = pages_read_apart {
                    let mut bytes_in_read = 0;
                    for (index, page) in pages.iter().enumerate() {
                        let page_end = pages
                            .get(index + 1)
                            .map_or(u32::MAX, |next_page| next_page.first_row);
                        if page_end <= first_row_to_read || page.first_row >= last_row_to_read {
                            continue;
                        }
                        // The page holding the first row begins the first read.
                        if page.first_row > first_row_to_read
                            && bytes_in_read + page.compressed_size as usize
                                > MAX_BYTES_OF_A_READ_BY_PAGE
                        {
                            first_rows.push(page.first_row);
                            bytes_in_read = 0;
                        }
                        bytes_in_read += page.compressed_size as usize;
                    }
                }

                let output_groups = &output_groups_by_input_group[&(row_group as u32)];
                let (_, first_output_group) = output_groups[0];
                let (_, last_output_group) = output_groups[output_groups.len() - 1];
                change_in_decompressed_bytes[first_output_group] += uncompressed_bytes;
                change_in_decompressed_bytes[last_output_group + 1] -= uncompressed_bytes;
                let first_read_of_column_chunk = reads.len();
                for (index, &first_row) in first_rows.iter().enumerate() {
                    let end_row = first_rows
                        .get(index + 1)
                        .copied()
                        .unwrap_or(last_row_to_read);
                    let (_, first_output_group) = output_groups
                        [output_groups.partition_point(|&(end_row, _)| end_row <= first_row)];
                    reads.push((
                        first_output_group,
                        QueryRowGroupMetadata::new(
                            &self.table,
                            row_group,
                            RowSelection::Range(first_row..end_row),
                            input_projection.clone(),
                        ),
                    ));
                }

                // The column chunk's limit learns which rows this fetch
                // takes. A column chunk read past them keeps its limit for
                // the fetch that takes the rest.
                if follows_output {
                    let fetch_rows = FetchRows {
                        groups_allowed_by_column: order.groups_allowed_by_column.clone(),
                        output_groups: output_groups.clone(),
                    };
                    let limit = match read_past_earlier_fetch {
                        Some(read) => {
                            read.limit.rows_by_fetch.write().unwrap().push(fetch_rows);
                            read.limit
                        }
                        None => Arc::new(OutputOrderLimit {
                            column,
                            rows_by_fetch: RwLock::new(vec![fetch_rows]),
                        }),
                    };
                    for (_, request) in &mut reads[first_read_of_column_chunk..] {
                        request.limit_decoding(limit.clone());
                    }
                    if last_row_to_read > input_rows.end {
                        self.column_chunks_read_past_their_fetch.insert(
                            (column, row_group as u32),
                            ColumnChunkReadPastItsFetch {
                                limit,
                                end_row: last_row_to_read,
                            },
                        );
                    }
                }
            }
            // Stable, so reads that start in the same output row group stay
            // in the order their input row groups first appear in the output.
            reads.sort_by_key(|&(first_output_group, _)| first_output_group);
            let reads = reads.into_iter().collect();
            let column_reads = ColumnReads {
                column,
                leaf_count,
                compressed_bytes,
                most_bytes_decompressed_at_once: change_in_decompressed_bytes
                    .iter()
                    .scan(0, |bytes, change| {
                        *bytes += change;
                        Some(*bytes as usize)
                    })
                    .max()
                    .unwrap(),
                reads,
            };
            if is_read_by_page {
                columns_read_by_page.push(column_reads);
            } else {
                columns_read_whole.push(column_reads);
            }
        }
        // The encoded pages of a column wait for the columns after it, so
        // the columns with the fewest bytes go first.
        columns_read_whole.sort_by_key(|column| column.compressed_bytes);
        self.read_scheduler.lock().unwrap().queue_fetch(
            order.clone(),
            columns_read_whole,
            columns_read_by_page,
        )
    }
}

impl UnaryFactory<MergedRows, RecordBatch> for PositionedColumnFetcher {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<MergedRows, RecordBatch> for PositionedColumnFetcher {
    fn consume(
        &mut self,
        merged: MergedRows,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        if merged.first_row != self.next_output_row {
            self.out_of_order_batches.insert(merged.first_row, merged);
            return Ok(());
        }

        let mut next_batch = Some(merged);
        while let Some(batch) = next_batch {
            self.send_sort_columns(&batch.rows, sender)?;
            next_batch = self.out_of_order_batches.remove(&self.next_output_row);
        }
        Ok(())
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RecordBatch>) -> dispatch::UnaryResult<bool> {
        if !self.out_of_order_batches.is_empty() {
            return Err(op_err(std::io::Error::other(format!(
                "missing merged sort keys at output row {}",
                self.next_output_row
            ))));
        }
        self.finish_output_group();
        self.queue_fetch()?;
        if let Some((column, row_group)) = self.column_chunks_read_past_their_fetch.keys().next() {
            return Err(op_err(std::io::Error::other(format!(
                "rows of column {column} of input row group {row_group} were read and never merged"
            ))));
        }
        self.read_scheduler.lock().unwrap().finish_queuing()?;
        Ok(true)
    }
}
