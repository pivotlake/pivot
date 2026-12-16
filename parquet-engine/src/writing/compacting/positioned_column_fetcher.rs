//! Restore output order and request non-key columns a fetch at a time: the
//! first [`OUTPUT_ROW_GROUPS_IN_FIRST_FETCH`] output row groups, then
//! [`OUTPUT_ROW_GROUPS_PER_FETCH`] at a time. Each fetch can span several
//! merges.
//!
//! The merge preserves each input file's order. Even when files interleave,
//! each input row group contributes one contiguous range per fetch.
//!
//! The fetcher lists each fetch's reads and hands them to the
//! [`ReadScheduler`], which requests them and lets their rows be decoded as
//! the output advances.
//!
//! A column chunk of one page is one read. A column chunk of many pages,
//! which is where most of the bytes are, is read a few pages at a time, cut
//! where its own pages begin, so no page is read twice.
//!
//! A fetch usually ends inside an input row group, and inside a page of
//! each of its columns. The read that brings such a page in runs on to the
//! end of the page. Its rows past the fetch wait, as pages, for the next
//! fetch, which lets them be decoded instead of reading the page again.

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
use super::read_scheduler::{ColumnReads, OUTPUT_GROUPS_PER_STRIPE, ReadScheduler};
use crate::reading::record_batch_metadata::{
    global_row_group, global_row_group_column, row_index, row_position_column,
};
use crate::types::metadata::{DecodeGate, QueryRowGroupMetadata, RowSelection};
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

/// The most compressed bytes one read of a chunk of many pages asks for,
/// when that is more than one page. The rows a read brings in beyond the
/// output row group being filled wait decoded for the next ones, for every
/// input file at once, so a smaller read holds less.
const MAX_BYTES_OF_A_READ_CUT_AT_PAGES: usize = 512 * 1024;

/// Holds the decoding of the rows of one column of one input row group back
/// until the scheduler lets the column decode the output row group that
/// takes them. Every read of that column chunk shares the gate.
struct OutputOrderGate {
    /// The column's index in the table schema.
    column: usize,
    /// The rows each fetch takes from the input row group, in row order. A
    /// fetch that takes rows a read of an earlier fetch already brought in
    /// adds itself here, which is what lets those rows be decoded.
    rows_by_fetch: RwLock<Vec<FetchRows>>,
}

/// The rows one fetch takes from an input row group.
struct FetchRows {
    /// For each table column, how many of the fetch's output row groups the
    /// scheduler has let the column's rows be decoded for.
    decodable_groups_by_column: Arc<[AtomicUsize]>,
    /// The rows go to consecutive output row groups of the fetch: the
    /// exclusive end row of each run, and which output row group takes it.
    output_groups: Arc<[(u32, usize)]>,
    /// How many output row groups the scheduler lets the column decode at a
    /// time: a stripe, or one for a column read a few pages at a time.
    output_groups_let_through_together: usize,
}

impl DecodeGate for OutputOrderGate {
    /// The rows are let through a lot of output row groups at a time, and
    /// never past the fetch that takes `first_row`.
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
        let (_, output_group) = runs[first_run];
        if output_group
            >= fetch_rows.decodable_groups_by_column[self.column].load(Ordering::Relaxed)
        {
            return None;
        }
        let lot = fetch_rows.output_groups_let_through_together;
        runs[first_run..]
            .iter()
            .take_while(|&&(_, group)| group / lot == output_group / lot)
            .last()
            .map(|&(end_row, _)| end_row)
    }
}

/// A column chunk some read has brought in further than the fetches so far
/// take its rows.
struct ChunkReadAhead {
    gate: Arc<OutputOrderGate>,
    /// The exclusive end row of the chunk's last read.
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
    /// the first, the scheduler has let the column's rows be decoded for.
    pub(super) decodable_groups_by_column: Arc<[AtomicUsize]>,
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
    chunks_read_ahead: HashMap<(usize, u32), ChunkReadAhead>,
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
            chunks_read_ahead: HashMap::new(),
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
        // Nothing runs yet whose progress the reads could follow.
        self.read_scheduler
            .lock()
            .unwrap()
            .request_every_read_at_once();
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
            decodable_groups_by_column: (0..column_count).map(|_| AtomicUsize::new(0)).collect(),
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

        let mut whole_chunk_columns = Vec::new();
        let mut page_cut_columns = Vec::new();
        for (non_key_column, projection) in self.non_key_projections.iter().enumerate() {
            let column = projection.indices()[0];
            let mut reads = Vec::new();
            let mut chunks = Vec::new();
            let mut leaf_count = 1;
            let mut is_cut_at_pages = false;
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

                // An earlier fetch's read may have brought in the first rows
                // this fetch takes from the chunk, up to the end of the page
                // that fetch ended in.
                let chunk_read_ahead = self.chunks_read_ahead.remove(&(column, row_group as u32));
                let first_row_to_read = match &chunk_read_ahead {
                    Some(read_ahead) => read_ahead.end_row,
                    None => input_rows.start,
                };

                // The reads end where every leaf of the column begins a page,
                // so the next fetch reads no page again. Reads requested all
                // at once have no fetch to wait for, and end with their fetch.
                let mut last_row_to_read = input_rows.end.max(first_row_to_read);
                while follows_output {
                    let page_boundary = leaves
                        .iter()
                        .map(|&leaf| {
                            metadata
                                .list_pages(leaf)
                                .iter()
                                .map(|page| page.first_row)
                                .find(|&first_row| first_row >= last_row_to_read)
                                .unwrap_or(metadata.num_rows as u32)
                        })
                        .max()
                        .unwrap_or(metadata.num_rows as u32);
                    if page_boundary == last_row_to_read {
                        break;
                    }
                    last_row_to_read = page_boundary;
                }

                // Where the reads of this chunk begin. A column of several
                // leaves is one read: its leaves' pages begin at different
                // rows. So is a chunk with a dictionary page, which every
                // read of the chunk would fetch again.
                let mut first_rows = Vec::new();
                if first_row_to_read < last_row_to_read {
                    first_rows.push(first_row_to_read);
                }
                if let [leaf] = leaves[..]
                    && metadata.columns[leaf].dictionary_page_offset.is_none()
                {
                    let pages = metadata.list_pages(leaf);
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
                                > MAX_BYTES_OF_A_READ_CUT_AT_PAGES
                        {
                            first_rows.push(page.first_row);
                            bytes_in_read = 0;
                        }
                        bytes_in_read += page.compressed_size as usize;
                    }
                }

                let output_groups = &output_groups_by_input_group[&(row_group as u32)];
                is_cut_at_pages |= first_rows.len() > 1;
                let first_read_of_chunk = reads.len();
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
                chunks.push((
                    row_group as u32,
                    chunk_read_ahead.map(|read_ahead| read_ahead.gate),
                    first_read_of_chunk..reads.len(),
                    last_row_to_read,
                    input_rows.end,
                    output_groups.clone(),
                ));
            }

            // Each chunk's gate learns which rows this fetch takes. A chunk
            // read past them keeps its gate for the fetch that takes the rest.
            if follows_output {
                for (row_group, gate, chunk_reads, last_row_read, last_row_taken, output_groups) in
                    chunks
                {
                    let fetch_rows = FetchRows {
                        decodable_groups_by_column: order.decodable_groups_by_column.clone(),
                        output_groups,
                        output_groups_let_through_together: if is_cut_at_pages {
                            1
                        } else {
                            OUTPUT_GROUPS_PER_STRIPE
                        },
                    };
                    let gate = match gate {
                        Some(gate) => {
                            gate.rows_by_fetch.write().unwrap().push(fetch_rows);
                            gate
                        }
                        None => Arc::new(OutputOrderGate {
                            column,
                            rows_by_fetch: RwLock::new(vec![fetch_rows]),
                        }),
                    };
                    for (_, request) in &mut reads[chunk_reads] {
                        request.gate_decoding(gate.clone());
                    }
                    if last_row_read > last_row_taken {
                        self.chunks_read_ahead.insert(
                            (column, row_group),
                            ChunkReadAhead {
                                gate,
                                end_row: last_row_read,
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
                reads,
            };
            if is_cut_at_pages {
                page_cut_columns.push(column_reads);
            } else {
                whole_chunk_columns.push(column_reads);
            }
        }
        self.read_scheduler.lock().unwrap().queue_fetch(
            order.clone(),
            whole_chunk_columns,
            page_cut_columns,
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
        if let Some((column, row_group)) = self.chunks_read_ahead.keys().next() {
            return Err(op_err(std::io::Error::other(format!(
                "rows of column {column} of input row group {row_group} were read and never merged"
            ))));
        }
        self.read_scheduler.lock().unwrap().finish_queuing()?;
        Ok(true)
    }
}
