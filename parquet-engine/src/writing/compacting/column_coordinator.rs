//! Collect Arrow fragments for one output row group and column at a time.
//! The coordinator only slices batches where output groups meet.
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult,
    WorkStatus,
};
use std::collections::HashMap;
use std::sync::Arc;

use super::positioned_column_fetcher::{FetchOrder, FetchOrderQueue, OutputRowGroupOrder};
use super::shredding_plan::OutputLayout;
use crate::op_err;
use crate::reading::ReleaseOrder;
use crate::reading::record_batch_metadata::{global_row_group, row_index};
use crate::writing::encoder::SourceRun;
use crate::writing::shredding::FileShredding;
use arrow_array::{ArrayRef, RecordBatch, cast::AsArray, types::UInt32Type};

/// A complete column of one output row group, still in source order.
pub(super) struct ColumnJob {
    /// Output schema and variant layouts shared by all output groups.
    pub shredding: Arc<FileShredding>,
    /// Fragments grouped by source, in input row order within each source.
    pub fragments: Vec<ArrayRef>,
    pub plan: ColumnPlan,
}

/// All leaves of this column use the same row order and flush counters.
pub(super) struct ColumnPlan {
    /// Zero-based position of the row group in the sorted output.
    pub row_group_index: usize,
    /// Top-level column in the output schema.
    pub column_index: usize,
    /// Index into fragments for each source in the output group's source_ranges.
    pub first_fragment_by_source: Vec<usize>,
    /// The output rows as runs of one source. Empty for sort keys and other
    /// single-source groups.
    pub source_runs: Arc<Vec<SourceRun>>,
}

pub(super) struct ColumnCoordinator {
    /// Number of distinct non-key projections requested for each fetch.
    non_key_column_count: usize,
    layout: Arc<OutputLayout>,
    /// Complete columns that arrived before the output layout was planned.
    held_columns: Vec<(Vec<ArrayRef>, ColumnPlan)>,
    /// Column indices that already arrive in output order.
    sort_columns: Arc<[usize]>,
    /// Rows across all input files, including the last partial group.
    total_rows: usize,
    /// Rows in a full output group, matching the fetcher.
    output_row_group_rows: usize,
    fetch_orders: Arc<FetchOrderQueue>,
    /// Sort column fragments by schema index.
    sort_values: HashMap<usize, SortValues>,
    active_fetches: Vec<Fetch>,
    /// Told which rows of the non-key columns arrive here and which go on to
    /// be encoded, so the scan sends as many reads as the workers have room
    /// for.
    release_order: Arc<ReleaseOrder>,
}

#[derive(Default)]
struct SortValues {
    /// Rows received for this sort column across all fetches.
    received: usize,
    /// Sort-key fragments already in order for the current output group.
    fragments: Vec<ArrayRef>,
}

struct Fetch {
    order: Arc<FetchOrder>,
    /// For each input row group, the exclusive end row and destination output
    /// group (within this fetch) of each consecutive range. Shared by all columns.
    destinations: HashMap<u32, Vec<(u32, usize)>>,
    /// Columns with at least one decoded fragment, by schema index.
    columns: HashMap<usize, ColumnInputs>,
    /// Non-key columns still to schedule, including those not yet requested.
    columns_left: usize,
}

struct ColumnInputs {
    /// Decoded batches by input row group and first row within it.
    decoded: HashMap<(u32, u32), ArrayRef>,
    /// Number of values still missing from each output group in this fetch.
    missing_rows: Vec<usize>,
}

impl ColumnInputs {
    fn new(groups: &[OutputRowGroupOrder]) -> Self {
        let missing_rows = groups
            .iter()
            .map(|group| group.source_ranges.iter().map(|(_, rows)| rows.len()).sum())
            .collect();
        Self {
            decoded: HashMap::new(),
            missing_rows,
        }
    }

    /// All rows are present. Walk the sources in merge order and take each
    /// source's fragments in input order, regardless of their arrival order.
    fn take_group(
        &mut self,
        group: &OutputRowGroupOrder,
    ) -> UnaryResult<(Vec<ArrayRef>, Vec<usize>)> {
        let mut fragments = Vec::with_capacity(group.source_ranges.len());
        let mut first_fragment_by_source = Vec::with_capacity(group.source_ranges.len());
        for (input_group, rows) in &group.source_ranges {
            first_fragment_by_source.push(fragments.len());
            let mut row = rows.start;
            while row < rows.end {
                let values = self.decoded.remove(&(*input_group, row)).ok_or_else(|| {
                    op_err(std::io::Error::other(format!(
                        "missing decoded fragment for input group {input_group} at row {row}"
                    )))
                })?;
                row += values.len() as u32;
                fragments.push(values);
            }
        }
        Ok((fragments, first_fragment_by_source))
    }
}

impl UnaryFactory<RecordBatch, ColumnJob> for ColumnCoordinator {
    type Unary = Self;
    fn build_unary(self, _: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl ColumnCoordinator {
    pub(super) fn new(
        total_rows: usize,
        output_row_group_rows: usize,
        layout: Arc<OutputLayout>,
        sort_columns: Arc<[usize]>,
        non_key_column_count: usize,
        fetch_orders: Arc<FetchOrderQueue>,
        release_order: Arc<ReleaseOrder>,
    ) -> Self {
        Self {
            release_order,
            total_rows,
            output_row_group_rows,
            layout,
            held_columns: Vec::new(),
            sort_columns,
            non_key_column_count,
            fetch_orders,
            active_fetches: Vec::new(),
            sort_values: HashMap::new(),
        }
    }

    fn sort_column(
        &mut self,
        column_index: usize,
        values: ArrayRef,
        output: &mut dyn Sender<ColumnJob>,
    ) -> UnaryResult<()> {
        let column = self.sort_values.entry(column_index).or_default();
        let row_group_index = column.received / self.output_row_group_rows;
        column.received += values.len();
        column.fragments.push(values);
        if column.received.is_multiple_of(self.output_row_group_rows)
            || column.received == self.total_rows
        {
            self.held_columns.push((
                std::mem::take(&mut column.fragments),
                ColumnPlan {
                    row_group_index,
                    column_index,
                    first_fragment_by_source: vec![0],
                    source_runs: Arc::default(),
                },
            ));
            Self::send_held_columns(&self.layout, &mut self.held_columns, output)?;
        }
        Ok(())
    }

    /// Send the complete columns on with the output layout, once it is planned.
    fn send_held_columns(
        layout: &OutputLayout,
        held_columns: &mut Vec<(Vec<ArrayRef>, ColumnPlan)>,
        output: &mut dyn Sender<ColumnJob>,
    ) -> UnaryResult<WorkStatus> {
        let Some(shredding) = layout.find_planned()? else {
            return Ok(WorkStatus::Pending);
        };
        if held_columns.is_empty() {
            return Ok(WorkStatus::Pending);
        }
        for (fragments, plan) in held_columns.drain(..) {
            output.send(ColumnJob {
                shredding: shredding.clone(),
                fragments,
                plan,
            })?;
        }
        Ok(WorkStatus::Ran)
    }

    /// Input ranges for successive fetches are disjoint. A later fetch's
    /// decoder may finish first, so keep all earlier orders until complete.
    fn matching_fetch(&mut self, group: usize, first_row: u32, count: usize) -> UnaryResult<usize> {
        loop {
            if let Some(index) = self.active_fetches.iter().position(|fetch| {
                fetch.order.rows_to_read.get(&group).is_some_and(|rows| {
                    rows.contains(&first_row) && count <= (rows.end - first_row) as usize
                })
            }) {
                return Ok(index);
            }
            let order = self.fetch_orders.pop().ok_or_else(|| {
                op_err(std::io::Error::other(format!(
                    "no active fetch for group {group}, row {first_row}"
                )))
            })?;
            // Input rows stay in order across output groups. For example,
            // [(12, 0), (25, 2)] sends rows through 11 to group 0 and
            // rows 12..25 to group 2. No per-row index is needed.
            let mut destinations = HashMap::new();
            for (output_group, group) in order.output_groups.iter().enumerate() {
                for (input_group, rows) in &group.source_ranges {
                    destinations
                        .entry(*input_group)
                        .or_insert_with(Vec::new)
                        .push((rows.end, output_group));
                }
            }
            self.active_fetches.push(Fetch {
                order,
                destinations,
                columns: HashMap::new(),
                columns_left: self.non_key_column_count,
            });
        }
    }
}

impl Unary<RecordBatch, ColumnJob> for ColumnCoordinator {
    fn consume(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<ColumnJob>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let column_index = self
            .layout
            .declared_schema
            .index_of(batch.schema_ref().field(0).name())?;
        let values = batch.column(0);
        if self.sort_columns.contains(&column_index) {
            return self.sort_column(column_index, values.clone(), output);
        }

        let input_group = global_row_group(&batch)
            .values()
            .as_primitive::<UInt32Type>()
            .value(0);
        let first_row = row_index(&batch).value(0);
        let rows = batch.num_rows();
        let index = self.matching_fetch(input_group as usize, first_row, rows)?;
        let fetch = &mut self.active_fetches[index];
        let groups = &fetch.order.output_groups;
        let column = fetch
            .columns
            .entry(column_index)
            .or_insert_with(|| ColumnInputs::new(groups));

        // A batch can span several output groups. Split it only at those
        // boundaries and send each group as soon as its last fragment arrives.
        let destinations = &fetch.destinations[&input_group];
        let first_destination = destinations.partition_point(|&(end, _)| end <= first_row);
        let mut offset = 0;
        for &(end, group_index) in &destinations[first_destination..] {
            let row = first_row + offset as u32;
            let length = ((end - row) as usize).min(rows - offset);
            // Slice before extracting leaves so nulls still occupy their input rows.
            let fragment = if length == rows {
                values.clone()
            } else {
                values.slice(offset, length)
            };
            column.decoded.insert((input_group, row), fragment);
            column.missing_rows[group_index] -= length;
            if column.missing_rows[group_index] == 0 {
                let group = &groups[group_index];
                let (fragments, first_fragment_by_source) = column.take_group(group)?;
                self.release_order
                    .rows_entered_work(fragments.iter().map(|fragment| fragment.len()).sum());
                self.held_columns.push((
                    fragments,
                    ColumnPlan {
                        row_group_index: fetch.order.first_output_group + group_index,
                        column_index,
                        first_fragment_by_source,
                        source_runs: group.source_runs.clone(),
                    },
                ));
                Self::send_held_columns(&self.layout, &mut self.held_columns, output)?;
            }
            offset += length;
            if offset == rows {
                break;
            }
        }

        // The batch's rows are decoded, and those that complete no output
        // group wait here for the rest of theirs.
        self.release_order.rows_left_work(rows);

        if column.decoded.is_empty() && column.missing_rows.iter().all(|&count| count == 0) {
            fetch.columns.remove(&column_index);
            fetch.columns_left -= 1;
            if fetch.columns_left == 0 {
                self.active_fetches.swap_remove(index);
            }
        }
        Ok(())
    }

    // Columns held for the output layout go on when it is planned, even when
    // no input arrives then.
    fn run(
        &mut self,
        output: &mut dyn Sender<ColumnJob>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        Self::send_held_columns(&self.layout, &mut self.held_columns, output)
    }

    fn finish(&mut self, output: &mut dyn Sender<ColumnJob>) -> UnaryResult<bool> {
        Self::send_held_columns(&self.layout, &mut self.held_columns, output)?;
        if !self.held_columns.is_empty() {
            return Ok(false);
        }
        if !self.active_fetches.is_empty()
            || !self.fetch_orders.is_empty()
            || self
                .sort_values
                .values()
                .any(|column| column.received != self.total_rows)
        {
            return Err(op_err(std::io::Error::other(
                "incomplete columns at end of compaction",
            )));
        }
        Ok(true)
    }
}
