//! Tests a query's conditions between the reads of a scan, so that a row
//! group's other columns are read only for the rows that pass.
//!
//! The [`FetchingFilter`] sits after the decoder. A row group goes from the
//! fetchers to it once per condition:
//!
//! 1. The first request for a row group asks only for the columns of the first
//!    condition.
//! 2. The filter tests the condition on the decoded rows and keeps the positions
//!    of those that pass.
//! 3. Once it has tested every row of the row group, it sends the fetchers a
//!    request for the columns of the next condition, for the passing rows only.
//!    A row group with no passing row is done.
//! 4. After the last condition it asks for the scan's own columns, and passes
//!    those batches on.
//!
//! Every request is an ordinary one for some columns and some rows of a row
//! group, so nothing between the fetchers and the filter knows about conditions.
//! The fetchers and the range cutter only keep count of the reads (see
//! [`RepeatedReads`]).
//!
//! Waiting for a condition that most rows pass costs more than it saves. Once a
//! few row groups have shown that of a condition, no read waits for it alone: its
//! columns are read together with those of the next condition worth waiting for,
//! or not at all when there is none.
//!
//! The conditions are tested in the query's order, each only on the rows that
//! passed those before it, because one that fails the query over some values may
//! count on an earlier one to drop them. The query tests every condition again
//! above the scan, so the filter may leave out the last ones without changing
//! the result.

use crate::reading::fetching::RepeatedReads;
use crate::reading::record_batch_metadata::{global_row_group, global_row_group_column, row_index};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::table::ParquetTable;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_select::filter::filter_record_batch;
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, Sender, SharedWorkQueueChannelFactory,
    SharedWorkQueueSender, Unary, UnaryFactory,
};
use planner::compile::{Error as CompileError, ExprEvalFn, ExprFn};
use planner::expression::Expression;
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// How many row groups a condition is tested on before it is judged by how many
/// rows pass.
const ROW_GROUPS_TO_SAMPLE: usize = 8;

/// The largest share of its rows a condition may pass and still be waited for.
const MAX_PASSING_PERCENT: usize = 20;

/// A condition the query tests on the rows a scan emits.
pub struct ScanCondition {
    /// The columns it reads, by position in the scan's projection.
    columns: Vec<usize>,
    /// Evaluates it over a batch of just those columns.
    create_evaluator: ExprFn,
}

impl ScanCondition {
    /// Compiles `conditions`, which name a column by its position in the scan's
    /// projection.
    pub fn compile_all(
        conditions: &[Expression],
    ) -> Result<Vec<Self>, Box<dyn std::error::Error + Send + Sync>> {
        let compiled: Result<Vec<Self>, CompileError> =
            conditions.iter().map(Self::compile).collect();
        Ok(compiled?)
    }

    fn compile(condition: &Expression) -> Result<Self, CompileError> {
        let mut columns = Vec::new();
        condition.collect_column_refs(&mut columns);
        columns.sort_unstable();
        columns.dedup();
        let mut condition = condition.clone();
        condition.visit_column_refs_mut(&mut |column| {
            column.column_idx = columns
                .binary_search(&column.column_idx)
                .expect("every referenced column was collected");
        });
        Ok(Self {
            columns,
            create_evaluator: condition.compile()?,
        })
    }
}

/// A condition the scan tests, and what its tests have shown so far.
struct TestedCondition {
    condition: ScanCondition,
    row_groups_tested: AtomicUsize,
    rows_tested: AtomicUsize,
    rows_passed: AtomicUsize,
    /// Whether to find the rows that pass before reading any later column.
    is_worth_waiting_for: AtomicBool,
}

impl TestedCondition {
    fn new(condition: ScanCondition) -> Self {
        Self {
            condition,
            row_groups_tested: AtomicUsize::new(0),
            rows_tested: AtomicUsize::new(0),
            rows_passed: AtomicUsize::new(0),
            is_worth_waiting_for: AtomicBool::new(true),
        }
    }

    /// Counts a row group with rows that reached this condition, once all were
    /// tested, and gives the condition up when enough of them show that most
    /// rows pass it.
    fn count_row_group(&self) {
        let row_groups_tested = self.row_groups_tested.fetch_add(1, Ordering::Relaxed) + 1;
        let rows_tested = self.rows_tested.load(Ordering::Relaxed);
        let rows_passed = self.rows_passed.load(Ordering::Relaxed);
        if row_groups_tested >= ROW_GROUPS_TO_SAMPLE
            && rows_passed * 100 > rows_tested * MAX_PASSING_PERCENT
        {
            self.is_worth_waiting_for.store(false, Ordering::Relaxed);
        }
    }
}

/// What a row group is being read for.
#[derive(Default)]
struct RowGroupProgress {
    /// The conditions whose columns were asked for, in turn. Empty when the
    /// scan's own columns were.
    conditions: Range<usize>,
    /// The rows that passed so far, in no order: the batches of a row group
    /// arrive on any worker.
    passing_rows: Vec<u32>,
    /// The end of the conditions that any of its rows was tested with. A
    /// condition is not reached when those before it drop every row.
    reached_conditions_end: usize,
}

/// A scan whose conditions are tested between its reads, shared by its workers.
pub(crate) struct FilteredScan {
    table: Arc<ParquetTable>,
    projection: Arc<Projection>,
    conditions: Vec<TestedCondition>,
    /// One per row group of `table`.
    row_groups: Vec<Mutex<RowGroupProgress>>,
}

impl FilteredScan {
    /// Plans a scan of `projection` around the first of `conditions`. Returns
    /// `None` when not even the first is worth testing ahead of the scan.
    ///
    /// The columns of a condition are read once more with the scan's own. That
    /// pays off only while most of the bytes are still to be read, for which the
    /// first row group stands in for all of them.
    pub(crate) fn plan(
        table: &Arc<ParquetTable>,
        projection: &Projection,
        conditions: Vec<ScanCondition>,
    ) -> Option<Self> {
        if conditions.is_empty() || table.row_groups().is_empty() {
            return None;
        }
        let count_bytes = |columns: Projection| {
            QueryRowGroupMetadata::new(table, 0, RowSelection::All, Arc::new(columns))
                .compute_projected_bytes()
        };
        let projected_bytes = count_bytes(projection.clone());
        let mut columns_read = Vec::new();
        let conditions: Vec<_> = conditions
            .into_iter()
            .take_while(|condition| {
                columns_read.extend_from_slice(&condition.columns);
                !condition.columns.is_empty()
                    && count_bytes(select_columns(projection, &columns_read)) * 2 <= projected_bytes
            })
            .map(TestedCondition::new)
            .collect();
        (!conditions.is_empty()).then(|| Self {
            table: table.clone(),
            projection: Arc::new(projection.clone()),
            conditions,
            row_groups: table
                .row_groups()
                .iter()
                .map(|_| Mutex::default())
                .collect(),
        })
    }

    /// The columns to read first of `row_group`, by its index in the table.
    pub(crate) fn choose_first_columns(&self, row_group: usize) -> Arc<Projection> {
        let conditions = self.choose_conditions(0);
        let columns = self.project_conditions(conditions.clone());
        self.row_groups[row_group].lock().unwrap().conditions = conditions;
        columns
    }

    /// The conditions to read the columns of next, from `first` on: up to one
    /// worth waiting for, and any after it that needs no other column. Empty when
    /// none is worth waiting for.
    fn choose_conditions(&self, first: usize) -> Range<usize> {
        let end = self.conditions.len();
        let Some(awaited) = (first..end).find(|&idx| {
            self.conditions[idx]
                .is_worth_waiting_for
                .load(Ordering::Relaxed)
        }) else {
            return end..end;
        };
        let columns_read = self.list_columns(first..awaited + 1);
        let next = (awaited + 1..end).find(|&idx| {
            let mut columns = self.conditions[idx].condition.columns.iter();
            columns.any(|column| !columns_read.contains(column))
        });
        first..next.unwrap_or(end)
    }

    /// The columns of each of `conditions` in turn.
    fn list_columns(&self, conditions: Range<usize>) -> Vec<usize> {
        self.conditions[conditions]
            .iter()
            .flat_map(|tested| tested.condition.columns.iter().copied())
            .collect()
    }

    /// What to read for `conditions`: the scan's own columns when there are none.
    fn project_conditions(&self, conditions: Range<usize>) -> Arc<Projection> {
        if conditions.is_empty() {
            self.projection.clone()
        } else {
            let columns = self.list_columns(conditions);
            Arc::new(select_columns(&self.projection, &columns))
        }
    }
}

/// The columns at `positions` of `projection`.
fn select_columns(projection: &Projection, positions: &[usize]) -> Projection {
    Projection::columns_with_extracts(
        positions
            .iter()
            .map(|&position| projection.column_indices[position]),
        positions
            .iter()
            .map(|&position| projection.extract_at(position).cloned())
            .collect(),
    )
}

/// Builds one worker's [`FetchingFilter`].
pub(crate) struct FetchingFilterFactory {
    pub(crate) scan: Arc<FilteredScan>,
    pub(crate) reads: Arc<RepeatedReads>,
    /// The queue every worker's fetcher takes its reads from first.
    pub(crate) requests_channel: SharedWorkQueueChannelFactory<QueryRowGroupMetadata>,
}

impl UnaryFactory<RecordBatch, RecordBatch> for FetchingFilterFactory {
    type Unary = FetchingFilter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<FetchingFilter> {
        let conditions = self.scan.conditions.iter();
        Built::new(FetchingFilter {
            evaluators: conditions
                .map(|tested| (tested.condition.create_evaluator)())
                .collect(),
            scan: self.scan,
            reads: self.reads,
            requests: self.requests_channel.build_sender(),
        })
    }
}

/// Tests the conditions of a [`FilteredScan`] and asks for the rows that pass
/// (see the [module docs](self)). Its input batches carry their source
/// coordinates; its output batches do not.
pub(crate) struct FetchingFilter {
    scan: Arc<FilteredScan>,
    /// This worker's evaluator of each condition.
    evaluators: Vec<ExprEvalFn>,
    reads: Arc<RepeatedReads>,
    requests: SharedWorkQueueSender<QueryRowGroupMetadata>,
}

impl FetchingFilter {
    /// The rows of `batch` that pass `conditions`, by position in their row
    /// group, and the end of the conditions they were tested with. The batch
    /// holds the columns of each condition in turn.
    fn select_passing_rows(
        &mut self,
        conditions: Range<usize>,
        batch: RecordBatch,
    ) -> dispatch::UnaryResult<(UInt32Array, usize)> {
        let mut reached_conditions_end = conditions.start;
        let mut rows = batch;
        rows.remove_column(global_row_group_column(&rows));
        for idx in conditions {
            if rows.num_rows() == 0 {
                break;
            }
            let tested = &self.scan.conditions[idx];
            let (own_columns, later_columns): (Vec<_>, Vec<_>) =
                (0..rows.num_columns()).partition(|&i| i < tested.condition.columns.len());
            let own_columns = rows.project(&own_columns).map_err(crate::op_err)?;
            let result = self.evaluators[idx](&own_columns).into_array(rows.num_rows());
            let passes = result.as_boolean_opt().ok_or_else(|| {
                crate::op_err(std::io::Error::other(format!(
                    "a condition of the query evaluated to {}, not BOOLEAN",
                    result.data_type()
                )))
            })?;
            let rows_tested = rows.num_rows();
            let later_columns = rows.project(&later_columns).map_err(crate::op_err)?;
            rows = filter_record_batch(&later_columns, passes).map_err(crate::op_err)?;
            tested.rows_tested.fetch_add(rows_tested, Ordering::Relaxed);
            tested
                .rows_passed
                .fetch_add(rows.num_rows(), Ordering::Relaxed);
            reached_conditions_end = idx + 1;
        }
        Ok((row_index(&rows).clone(), reached_conditions_end))
    }

    /// Asks for the next columns of the rows of `row_group` that passed every
    /// condition so far. With none, the row group is finished.
    fn request_passing_rows(
        &mut self,
        row_group: usize,
        progress: &mut RowGroupProgress,
    ) -> dispatch::UnaryResult<()> {
        let mut passing_rows = mem::take(&mut progress.passing_rows);
        if passing_rows.is_empty() {
            self.reads.finish_row_group();
            return Ok(());
        }
        progress.conditions = self.scan.choose_conditions(progress.conditions.end);
        let metadata = &self.scan.table.row_groups()[row_group];
        let selection =
            if passing_rows.len() as i64 == metadata.num_rows && metadata.deletes.is_none() {
                // Workers can share the decoding of a whole row group, but not of
                // listed rows. Of a file with deletes, only listed rows are read
                // without waiting for its deleted positions again.
                RowSelection::All
            } else {
                passing_rows.sort_unstable();
                RowSelection::Indices(passing_rows.into())
            };
        self.requests.send(QueryRowGroupMetadata::new(
            &self.scan.table,
            row_group,
            selection,
            self.scan.project_conditions(progress.conditions.clone()),
        ))?;
        Ok(())
    }
}

impl Unary<RecordBatch, RecordBatch> for FetchingFilter {
    fn consume(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let scan = self.scan.clone();
        let rows = batch.num_rows();
        // The decoder emits the rows of one row group per batch.
        let row_groups = global_row_group(&batch).values();
        let row_group = row_groups.as_primitive::<UInt32Type>().value(0) as usize;
        let conditions = scan.row_groups[row_group]
            .lock()
            .unwrap()
            .conditions
            .clone();
        if conditions.is_empty() {
            let own_columns: Vec<usize> = (0..scan.projection.column_indices.len()).collect();
            output.send(batch.project(&own_columns).map_err(crate::op_err)?)?;
            if self.reads.count_emitted_rows(row_group, rows) {
                self.reads.finish_row_group();
            }
            return Ok(());
        }

        let (passing_rows, reached_conditions_end) =
            self.select_passing_rows(conditions.clone(), batch)?;
        let mut progress = scan.row_groups[row_group].lock().unwrap();
        progress
            .passing_rows
            .extend_from_slice(passing_rows.values());
        progress.reached_conditions_end =
            progress.reached_conditions_end.max(reached_conditions_end);
        if !self.reads.count_emitted_rows(row_group, rows) {
            return Ok(());
        }
        for tested in &scan.conditions[conditions.start..progress.reached_conditions_end] {
            tested.count_row_group();
        }
        self.request_passing_rows(row_group, &mut progress)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::decoding::tests::{i32_schema, make_test_table};
    use planner::expression::Ref;
    use planner::types::Type;

    /// The columns the first read of a row group takes, of a scan of four equal
    /// columns, once each of the first two was tested as a condition on
    /// `row_groups` row groups. `passing_percents` are the rows each lets pass.
    fn columns_read_first_after(row_groups: usize, passing_percents: [usize; 2]) -> Vec<usize> {
        let table = make_test_table(i32_schema(&["a", "b", "c", "d"]), 100);
        let conditions = [0, 1].map(|column_idx| {
            Expression::Ref(Ref {
                column_idx,
                return_type: Type::Int32,
                name: None,
            })
        });
        let conditions = ScanCondition::compile_all(&conditions).unwrap();
        let scan = FilteredScan::plan(&table, &Projection::columns(0..4), conditions).unwrap();
        for (tested, percent) in scan.conditions.iter().zip(passing_percents) {
            for _ in 0..row_groups {
                tested.rows_tested.fetch_add(100, Ordering::Relaxed);
                tested.rows_passed.fetch_add(percent, Ordering::Relaxed);
                tested.count_row_group();
            }
        }
        scan.choose_first_columns(0).column_indices.clone()
    }

    #[test]
    fn a_condition_few_rows_pass_is_read_alone() {
        let columns = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, [5, 95]);

        assert_eq!(columns, [0]);
    }

    #[test]
    fn a_condition_most_rows_pass_is_read_with_the_next_one_once_sampled() {
        let while_sampling = columns_read_first_after(ROW_GROUPS_TO_SAMPLE - 1, [95, 5]);
        let once_sampled = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, [95, 5]);

        assert_eq!(while_sampling, [0]);
        assert_eq!(once_sampled, [0, 1]);
    }

    #[test]
    fn conditions_most_rows_pass_are_not_tested_once_sampled() {
        let columns = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, [95, 95]);

        assert_eq!(columns, [0, 1, 2, 3]);
    }
}
