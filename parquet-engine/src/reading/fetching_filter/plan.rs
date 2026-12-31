//! [`FetchingFilterPlan`]: what a scan with a `FetchingFilter` decides
//! before it runs. It fixes the order the scan's columns are read in, and
//! the columns each condition waits for.

use crate::ParquetTable;
use crate::reading::fetching::has_data_files_awaiting_deletes;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use dispatch::Projection;
use planner::expression::Expression;
use planner::operator::ConditionPlan;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// The plan of a scan with a `FetchingFilter`. Every worker of the scan
/// shares it.
///
/// The plan splits the conditions into "condition groups". A group is the
/// conditions that are checked together, and a read of a row group checks
/// one group or several consecutive ones.
pub struct FetchingFilterPlan {
    pub(super) table: Arc<ParquetTable>,
    /// The columns the scan emits, in the order its reads bring them. This
    /// is the plan's "read order": the columns of the first condition
    /// group, then those of the second, and so on, and last the other
    /// columns no condition reads.
    ///
    /// A read always brings the next few columns in this order. So the
    /// rows kept between reads always hold the first few, with no column
    /// missing in between.
    pub(super) columns_in_read_order: Projection,
    /// For each condition group, in the order the groups are checked: the
    /// columns a read has to bring to check it. They are the columns the
    /// group's conditions read. The last group also has the integer, date
    /// and time columns that no condition reads (see [`Self::try_new`]).
    /// Each entry is a range of the read order, never empty, and starts
    /// where the entry before it ends.
    pub(super) columns_of_condition_groups: Vec<Range<usize>>,
    /// The conditions of every run of consecutive condition groups, ready
    /// to be checked on a decoded batch of a read that checks those
    /// groups. The key is the range of groups.
    ///
    /// The conditions name a column by its index in such a batch. The
    /// batch starts with the first column of the read's first group.
    pub(super) conditions_of_reads: HashMap<Range<usize>, Arc<ConditionPlan>>,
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
        let reads_everything_at_once =
            column_groups.len() == 1 && column_groups[0].len() == output_column_count;
        if reads_everything_at_once {
            return None;
        }

        // The read order: the columns of each group, then the other
        // columns no condition reads.
        let mut read_order = column_groups.concat();
        read_order.extend(other_columns);
        let mut read_order_of_output_columns = vec![0; output_column_count];
        for (read_order_index, &output_column) in read_order.iter().enumerate() {
            read_order_of_output_columns[output_column] = read_order_index;
        }
        let mut columns_of_condition_groups: Vec<Range<usize>> = Vec::new();
        for columns in &column_groups {
            let groups = &columns_of_condition_groups;
            let first_column = groups.last().map_or(0, |previous| previous.end);
            columns_of_condition_groups.push(first_column..first_column + columns.len());
        }
        let conditions_of_reads = Self::compile_conditions_of_reads(
            conditions,
            &read_order_of_output_columns,
            &columns_of_condition_groups,
        );
        Some(Self {
            table: table.clone(),
            columns_in_read_order: projection.select_outputs(&read_order),
            columns_of_condition_groups,
            conditions_of_reads: conditions_of_reads.ok()?,
            read_order_of_output_columns,
        })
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
    /// - Groups that have a column in common become one group. A
    ///   condition then never reads a column that an earlier read
    ///   brought, so it can be checked on a decoded batch alone.
    /// - The groups are ordered by the compressed size of their columns,
    ///   smallest first. The cheapest read then gets to rule rows out
    ///   before the more expensive columns are decoded. The size of a
    ///   group is the sum over the table's row groups: one row group can
    ///   hold unusually much or little of a column.
    fn group_columns_by_read(
        table: &Arc<ParquetTable>,
        projection: &Projection,
        columns_of_conditions: Vec<Vec<usize>>,
    ) -> Vec<Vec<usize>> {
        let mut columns_checked_together: Vec<Vec<usize>> = Vec::new();
        let mut integer_or_time_columns = Vec::new();
        for columns in columns_of_conditions {
            if Self::are_integer_or_time_columns(table, projection, &columns) {
                integer_or_time_columns.extend(columns);
            } else {
                columns_checked_together.push(columns);
            }
        }
        if !integer_or_time_columns.is_empty() {
            columns_checked_together.push(integer_or_time_columns);
        }
        let mut groups: Vec<Vec<usize>> = Vec::new();
        for mut columns in columns_checked_together {
            let (with_common_column, without): (Vec<_>, Vec<_>) = groups
                .into_iter()
                .partition(|group| group.iter().any(|column| columns.contains(column)));
            columns.extend(with_common_column.concat());
            columns.sort_unstable();
            columns.dedup();
            groups = without;
            groups.push(columns);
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

    /// Compiles the conditions of every run of consecutive condition
    /// groups (see `conditions_of_reads`).
    ///
    /// `conditions` name a column by its index among the columns the scan
    /// emits. `columns_of_condition_groups` is the plan's.
    fn compile_conditions_of_reads(
        conditions: &[Expression],
        read_order_of_output_columns: &[usize],
        columns_of_condition_groups: &[Range<usize>],
    ) -> Result<HashMap<Range<usize>, Arc<ConditionPlan>>, planner::compile::Error> {
        // Each condition goes to the group that brings its columns, and
        // names a column by its index in the read order from here on.
        let group_count = columns_of_condition_groups.len();
        let mut conditions_of_groups: Vec<Vec<Expression>> = vec![Vec::new(); group_count];
        for condition in conditions {
            let mut condition = condition.clone();
            let mut read_column = 0;
            condition.visit_column_refs_mut(&mut |column| {
                column.column_idx = read_order_of_output_columns[column.column_idx];
                read_column = column.column_idx;
            });
            let mut groups = columns_of_condition_groups.iter();
            let group = groups.position(|columns| columns.contains(&read_column));
            let group = group.expect("a column a condition reads belongs to a group");
            conditions_of_groups[group].push(condition);
        }

        let mut conditions_of_reads = HashMap::new();
        for first_group in 0..group_count {
            // A batch of a read that starts with this group has the
            // group's first column as its column 0.
            let first_column = columns_of_condition_groups[first_group].start;
            for end_group in first_group + 1..=group_count {
                let mut conditions = conditions_of_groups[first_group..end_group].concat();
                for condition in &mut conditions {
                    condition
                        .visit_column_refs_mut(&mut |column| column.column_idx -= first_column);
                }
                let conditions = Arc::new(ConditionPlan::new(&conditions)?);
                conditions_of_reads.insert(first_group..end_group, conditions);
            }
        }
        Ok(conditions_of_reads)
    }
}
