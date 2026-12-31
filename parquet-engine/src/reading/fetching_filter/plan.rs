//! [`FetchingFilterPlan`]: what a scan with a `FetchingFilter` decides
//! before it runs. It fixes the order the scan's columns are read in, and
//! the columns each condition waits for.

use crate::ParquetTable;
use crate::reading::fetching::has_data_files_awaiting_deletes;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use dispatch::Projection;
use planner::compile::ExprFn;
use planner::expression::Expression;
use std::ops::Range;
use std::sync::Arc;

/// Conditions that are checked together, in the same read.
pub(super) struct ConditionGroup {
    /// The conditions. Each entry builds a worker's evaluator of one
    /// condition.
    pub(super) conditions: Vec<ExprFn>,
    /// The columns a read has to bring to check this group after the
    /// groups before it. They are the columns these conditions read that
    /// no earlier group reads. The last group also has the integer, date
    /// and time columns that no condition reads (see
    /// [`FetchingFilterPlan::try_new`]). A range of the plan's read order,
    /// never empty.
    pub(super) columns: Range<usize>,
}

/// The plan of a scan with a `FetchingFilter`. Every worker of the scan
/// shares it.
pub struct FetchingFilterPlan {
    pub(super) table: Arc<ParquetTable>,
    /// The columns the scan emits, in the order its reads bring them. This
    /// is the plan's "read order": the columns of the first condition
    /// group, then those of the second, and so on, and last the other
    /// columns no condition reads.
    ///
    /// A read always brings the next few columns in this order. So the
    /// rows kept between reads always hold the first few, with no column
    /// missing in between. The conditions name a column by its index in
    /// this order.
    pub(super) columns_in_read_order: Projection,
    /// The conditions, grouped. The reads of a row group check the groups
    /// in this order.
    pub(super) condition_groups: Vec<ConditionGroup>,
    /// Where each column the scan emits is in the read order. Entry `i` is
    /// the read-order index of the `i`-th column the scan emits.
    pub(super) read_order_of_output_columns: Vec<usize>,
}

impl FetchingFilterPlan {
    /// Plans a scan of `table` that emits the columns of `projection`, for
    /// the rows that pass every condition in `conditions`. The conditions
    /// name a column by its index in `projection`.
    ///
    /// Returns `None` when the scan cannot apply the conditions, or would
    /// gain nothing by it. The caller then runs an ordinary scan with a
    /// filter above it. That is the case when:
    ///
    /// - There is no condition, or the table has no row group.
    /// - A condition reads no column.
    /// - A condition cannot be compiled. The filter above reports why.
    /// - A single read would check every condition and bring every column
    ///   the scan emits. Every row group would then be read in one read
    ///   anyway.
    /// - The table has deleted positions still to be read.
    ///
    /// An integer, date or time column that no condition reads comes with
    /// the columns of the last condition group, and not in a read after
    /// it. Such a column costs less to decode whole than to pick out of
    /// its pages row by row, so a read of its own would save nothing. Only
    /// the other columns, such as strings, wait for the rows that pass
    /// every condition.
    pub fn try_new(
        table: &Arc<ParquetTable>,
        projection: &Projection,
        conditions: &[Expression],
    ) -> Option<Self> {
        if conditions.is_empty()
            || table.row_groups.is_empty()
            || has_data_files_awaiting_deletes(table, &[])
        {
            return None;
        }
        let mut columns_of_conditions = Vec::with_capacity(conditions.len());
        for condition in conditions {
            let mut columns = Vec::new();
            condition.collect_column_refs(&mut columns);
            if columns.is_empty() {
                return None;
            }
            columns_of_conditions.push(columns);
        }
        let mut column_groups =
            Self::group_columns_by_read(table, projection, columns_of_conditions);
        let output_column_count = projection.column_indices.len();
        let columns_of_groups = column_groups.concat();
        let (integer_or_time_columns, other_columns): (Vec<usize>, Vec<usize>) = (0
            ..output_column_count)
            .filter(|column| !columns_of_groups.contains(column))
            .partition(|&column| Self::are_integer_or_time_columns(table, projection, &[column]));
        let last_group = column_groups.last_mut();
        let last_group = last_group.expect("a condition reads a column, so there is a group");
        last_group.extend(integer_or_time_columns);

        // The read order: the columns of each group, then the other
        // columns no condition reads.
        let mut read_order = column_groups.concat();
        read_order.extend(other_columns);
        let mut read_order_of_output_columns = vec![0; output_column_count];
        for (read_order_index, &output_column) in read_order.iter().enumerate() {
            read_order_of_output_columns[output_column] = read_order_index;
        }

        let mut plan = Self {
            table: table.clone(),
            columns_in_read_order: projection.select_outputs(&read_order),
            condition_groups: Vec::with_capacity(column_groups.len()),
            read_order_of_output_columns,
        };
        for columns in &column_groups {
            let groups = &mut plan.condition_groups;
            let first_column = groups.last().map_or(0, |previous| previous.columns.end);
            groups.push(ConditionGroup {
                conditions: Vec::new(),
                columns: first_column..first_column + columns.len(),
            });
        }
        for condition in conditions {
            plan.add_condition(condition.clone()).ok()?;
        }
        let reads_everything_at_once =
            column_groups.len() == 1 && column_groups[0].len() == output_column_count;
        (!reads_everything_at_once).then_some(plan)
    }

    /// Splits the columns the conditions read into groups. Each group is
    /// the columns one read brings, and the groups are in the order they
    /// are read.
    ///
    /// `columns_of_conditions` lists, for each condition, the columns it
    /// reads. Here a column is named by its index in `projection`, in the
    /// input and in the result.
    ///
    /// - Conditions that read only integer, date or time columns share
    ///   one group. These columns are small and cheap to compare, so a
    ///   separate read for each condition would cost more than it saves.
    ///   Every other condition starts a group of its own.
    /// - The groups are ordered by the compressed size of their columns,
    ///   smallest first. The cheapest read then gets to rule rows out
    ///   before the more expensive columns are fetched. The size of a
    ///   group is the sum over the table's row groups: one row group can
    ///   hold unusually much or little of a column.
    /// - A column stays only in the first group that has it, since a
    ///   later read does not bring it again. A group left with no column
    ///   is dropped.
    fn group_columns_by_read(
        table: &Arc<ParquetTable>,
        projection: &Projection,
        columns_of_conditions: Vec<Vec<usize>>,
    ) -> Vec<Vec<usize>> {
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut cheap_columns = Vec::new();
        for columns in columns_of_conditions {
            if Self::are_integer_or_time_columns(table, projection, &columns) {
                cheap_columns.extend(columns);
            } else {
                groups.push(columns);
            }
        }
        if !cheap_columns.is_empty() {
            groups.push(cheap_columns);
        }
        for group in &mut groups {
            group.sort_unstable();
            group.dedup();
        }
        groups.sort_by_cached_key(|columns| {
            let columns = Arc::new(projection.select_outputs(columns));
            (0..table.row_groups.len())
                .map(|row_group_index| {
                    let rows = RowSelection::All;
                    QueryRowGroupMetadata::new(table, row_group_index, rows, columns.clone())
                        .compute_projected_bytes()
                })
                .sum::<usize>()
        });
        let mut is_in_earlier_group = vec![false; projection.column_indices.len()];
        for group in &mut groups {
            group.retain(|&column| !is_in_earlier_group[column]);
            for &column in group.iter() {
                is_in_earlier_group[column] = true;
            }
        }
        groups.retain(|group| !group.is_empty());
        groups
    }

    /// Returns whether every column in `columns` is a whole integer, date
    /// or time column. A value extracted from a variant column does not
    /// count. `columns` are indices in `projection`.
    fn are_integer_or_time_columns(
        table: &ParquetTable,
        projection: &Projection,
        columns: &[usize],
    ) -> bool {
        columns.iter().all(|&column| {
            let table_column = projection.column_indices[column];
            let data_type = table.schema().field(table_column).data_type();
            projection.extract_at(column).is_none()
                && (data_type.is_integer() || data_type.is_temporal())
        })
    }

    /// Adds `condition` to the group it is checked with.
    ///
    /// The columns the condition reads are renumbered to their index in
    /// the read order. The condition can be checked once all of them have
    /// been read. So it joins the group that brings the last of them.
    fn add_condition(&mut self, mut condition: Expression) -> Result<(), planner::compile::Error> {
        let mut last_column = 0;
        condition.visit_column_refs_mut(&mut |column| {
            column.column_idx = self.read_order_of_output_columns[column.column_idx];
            last_column = last_column.max(column.column_idx);
        });
        let mut groups = self.condition_groups.iter_mut();
        let group = groups.find(|group| group.columns.contains(&last_column));
        let group = group.expect("a column a condition reads belongs to a group");
        group.conditions.push(condition.compile()?);
        Ok(())
    }
}
