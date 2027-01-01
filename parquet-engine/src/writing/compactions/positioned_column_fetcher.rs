//! Restore output order and request non-key columns a fetch at a time: the
//! first [`OUTPUT_ROW_GROUPS_IN_FIRST_FETCH`] output row groups, then
//! [`OUTPUT_ROW_GROUPS_PER_FETCH`] at a time. Each fetch can span several
//! merges.
//!
//! The merge preserves each input file's order. Even when files interleave,
//! each input row group contributes one contiguous range per fetch. Queue each
//! column in full before moving to the next one.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use crossbeam_queue::ArrayQueue;
use dispatch::{
    Built, BuiltUnary, ChannelInputSender, OperatorBuildContext, OperatorIO, Sender, Unary,
    UnaryFactory, WorkStatus,
};
use indexmap::IndexMap;

use super::shredding_plan::OutputLayout;
use super::sort_key_merge_executor::MergedRows;
use crate::reading::record_batch_metadata::{
    global_row_group, global_row_group_column, row_index, row_position_column,
};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::writing::encoder::SourceRun;
use crate::{ParquetTable, op_err};

/// Larger fetches retain more input data. Smaller fetches can read and
/// decode the same page twice when a fetch boundary falls inside that page.
const OUTPUT_ROW_GROUPS_PER_FETCH: usize = 64;

/// Start non-key reads early by requesting fewer groups in the first fetch.
pub(super) const OUTPUT_ROW_GROUPS_IN_FIRST_FETCH: usize = 16;

pub(super) struct FetchOrder {
    /// One contiguous row range per input group, in order of first appearance
    /// in the merged output. Every non-key column requests groups in this order.
    pub rows_to_read: IndexMap<usize, Range<u32>>,
    /// Row order shared by all non-key columns, in output row group order.
    pub(super) output_groups: Vec<OutputRowGroupOrder>,
    /// First output row group in this fetch, relative to the whole compaction.
    pub(super) first_output_group: usize,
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
    layout: Arc<OutputLayout>,
    /// One single-column projection per non-key column, in schema order.
    non_key_projections: Vec<Arc<dispatch::Projection>>,
    /// Sends one range request per input row group contributing to a column.
    non_key_request_sender: ChannelInputSender<QueryRowGroupMetadata>,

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
    /// Input ranges with columns still to request, oldest first.
    fetches_to_request: VecDeque<Arc<FetchOrder>>,
    /// Orders published to the coordinator before the corresponding reads.
    fetch_orders: Arc<FetchOrderQueue>,
    /// Index in non_key_projections for the oldest fetch still being requested.
    next_non_key_column: usize,
    /// Sequence across all non-key reads, including every column and fetch.
    next_request_number: usize,
}

impl PositionedColumnFetcher {
    pub(super) fn new(
        table: Arc<ParquetTable>,
        layout: Arc<OutputLayout>,
        non_key_projections: Vec<Arc<dispatch::Projection>>,
        fetch_orders: Arc<FetchOrderQueue>,
        non_key_request_sender: ChannelInputSender<QueryRowGroupMetadata>,
    ) -> Self {
        let input_group_count = table.row_groups().len();
        Self {
            table,
            layout,
            fetch_orders,
            non_key_projections,
            non_key_request_sender,
            out_of_order_batches: BTreeMap::new(),
            next_output_row: 0,
            current_output_groups: Vec::new(),
            current_source_ranges: Vec::new(),
            current_source_runs: Vec::new(),
            source_index_by_input_group: vec![None; input_group_count],
            fetches_to_request: VecDeque::new(),
            next_non_key_column: 0,
            next_request_number: 0,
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
        let first_fetch_rows = OUTPUT_ROW_GROUPS_IN_FIRST_FETCH * self.layout.row_group_rows;
        let later_fetch_rows = OUTPUT_ROW_GROUPS_PER_FETCH * self.layout.row_group_rows;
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
                let room = self.layout.row_group_rows
                    - self.next_output_row as usize % self.layout.row_group_rows;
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
        while !self.fetches_to_request.is_empty() {
            self.request_non_key_columns()?;
        }
        self.non_key_request_sender.close();
        Ok(())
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
            let remaining = self.layout.row_group_rows
                - self.next_output_row as usize % self.layout.row_group_rows;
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
        let groups_so_far = (self.next_output_row as usize).div_ceil(self.layout.row_group_rows);
        let first_output_group = groups_so_far - output_groups.len();
        let order = Arc::new(FetchOrder {
            rows_to_read,
            output_groups,
            first_output_group,
        });

        // A read can reach the coordinator as soon as its request is queued.
        self.fetch_orders
            .push(order.clone())
            .map_err(|_| op_err(std::io::Error::other("fetch order queue full")))?;
        self.fetches_to_request.push_back(order);
        Ok(())
    }

    /// Visit columns in schema order for each fetch, oldest first.
    fn request_non_key_columns(&mut self) -> dispatch::UnaryResult<WorkStatus> {
        let Some(order) = self.fetches_to_request.front() else {
            return Ok(WorkStatus::Pending);
        };
        // Decoded columns would accumulate in the coordinator until it can
        // send them to the encoders. Keep only the read ranges until then.
        if self.layout.find_planned().is_none() {
            return Ok(WorkStatus::Pending);
        }
        let projection = &self.non_key_projections[self.next_non_key_column];
        for (&row_group, input_rows) in &order.rows_to_read {
            let mut request = QueryRowGroupMetadata::new(
                &self.table,
                row_group,
                RowSelection::Range(input_rows.clone()),
                super::scan::input_projection(&self.table, row_group, projection)?,
            );
            request.request_number = self.next_request_number;
            self.non_key_request_sender.try_send(request)?;
            self.next_request_number += 1;
        }
        self.next_non_key_column += 1;
        if self.next_non_key_column == self.non_key_projections.len() {
            self.fetches_to_request.pop_front();
            self.next_non_key_column = 0;
        }
        Ok(WorkStatus::Ran)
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
        self.request_non_key_columns()?;
        Ok(())
    }

    // Queue one column per turn even when no new keys arrive.
    fn run(
        &mut self,
        _sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
        _worker_is_on_query: bool,
    ) -> dispatch::UnaryResult<WorkStatus> {
        self.request_non_key_columns()
    }

    // A short merge can finish before sampling. Wait for the layout wakeup
    // instead of repeatedly trying to drain the final fetch in finish().
    fn has_pending_work(&self) -> bool {
        self.layout.find_planned().is_none()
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
        self.request_non_key_columns()?;
        if !self.fetches_to_request.is_empty() {
            return Ok(false);
        }
        self.non_key_request_sender.close();
        Ok(true)
    }
}
