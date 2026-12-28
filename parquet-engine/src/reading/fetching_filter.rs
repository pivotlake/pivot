//! Per-worker staged filter that reads condition columns first and remaining
//! projected columns only for surviving rows, evaluating each condition once.

use crate::reading::fetching::QueryRowGroupMetadataBuilder;
use crate::reading::record_batch_metadata::{global_row_group, global_row_group_column, row_index};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::table::ParquetTable;
use ahash::HashMap;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_select::filter::filter_record_batch;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory, UnaryResult};
use planner::compile::{Error as CompileError, ExprEvalFn, ExprFn};
use planner::expression::Expression;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// How many row groups a worker samples a condition on before judging selectivity.
const ROW_GROUPS_TO_SAMPLE: usize = 2;
/// Maximum passing percentage for a condition to keep its own IO stage.
const MAX_PASSING_PERCENT: usize = 20;

/// Describes which scan-projection columns are present in a `RecordBatch`.
#[derive(Clone, Copy)]
enum BatchColumns<'a> {
    /// All projected columns `0..num_cols` are present in order.
    Full,
    /// Only these sorted scan-projection column indices are present in the batch.
    Subset(&'a [usize]),
}

#[derive(Clone)]
struct Condition {
    /// Sorted, deduplicated column positions in the scan's projection.
    columns: Vec<usize>,
    /// Evaluates on a batch of just `columns` (remapped to `0..columns.len()`).
    eval: Arc<ExprFn>,
    groups_sampled: usize,
    rows_tested: usize,
    rows_passed: usize,
}

impl Condition {
    fn compile(cond: &Expression) -> Result<Self, CompileError> {
        let mut columns = Vec::new();
        cond.collect_column_refs(&mut columns);
        columns.sort_unstable();
        columns.dedup();
        // Remap column references to dense `0..columns.len()` so one compiled
        // evaluator works on both narrow stage batches and full batches after
        // a zero-copy `RecordBatch::project`.
        let mut narrow = cond.clone();
        narrow.visit_column_refs_mut(&mut |r| {
            r.column_idx = columns
                .binary_search(&r.column_idx)
                .expect("collected column ref must be present");
        });
        Ok(Self {
            columns,
            eval: Arc::new(narrow.compile()?),
            groups_sampled: 0,
            rows_tested: 0,
            rows_passed: 0,
        })
    }

    fn is_selective(&self) -> bool {
        self.groups_sampled < ROW_GROUPS_TO_SAMPLE
            || self.rows_tested == 0
            || self.rows_passed * 100 <= self.rows_tested * MAX_PASSING_PERCENT
    }

    fn project_batch(
        &self,
        rows: &RecordBatch,
        batch_columns: BatchColumns<'_>,
    ) -> UnaryResult<RecordBatch> {
        match batch_columns {
            BatchColumns::Full => rows.project(&self.columns).map_err(crate::op_err),
            BatchColumns::Subset(cols) => {
                let positions: Vec<usize> = self
                    .columns
                    .iter()
                    .map(|c| cols.binary_search(c).expect("stage contains cond col"))
                    .collect();
                rows.project(&positions).map_err(crate::op_err)
            }
        }
    }
}

struct RowGroupProgress {
    conditions: Range<usize>,
    remaining_rows: usize,
    passing_rows: Vec<u32>,
}

struct WorkerFilterState {
    table: Arc<ParquetTable>,
    projection: Arc<Projection>,
    emit_row_group_metadata: bool,
    conditions: Vec<Condition>,
    in_flight: HashMap<usize, RowGroupProgress>,
    pending_followups: VecDeque<QueryRowGroupMetadata>,
}

impl WorkerFilterState {
    fn num_cols(&self) -> usize {
        self.projection.indices().len()
    }

    fn sub_projection(&self, positions: &[usize]) -> Arc<Projection> {
        if positions.len() == self.num_cols()
            && positions.iter().enumerate().all(|(i, &p)| i == p)
        {
            return self.projection.clone();
        }
        Arc::new(Projection::columns_with_extracts(
            positions
                .iter()
                .map(|&p| self.projection.column_indices[p]),
            positions
                .iter()
                .map(|&p| self.projection.extract_at(p).cloned())
                .collect(),
        ))
    }

    fn stage_columns(&self, conditions: Range<usize>) -> Vec<usize> {
        let mut cols = Vec::new();
        for c in &self.conditions[conditions] {
            cols.extend_from_slice(&c.columns);
        }
        cols.sort_unstable();
        cols.dedup();
        cols
    }

    /// Choose the next `(conditions, columns)` to read starting at `from`.
    ///
    /// Conditions must run in query order (e.g. `b <> 0` before `a / b > 2`),
    /// so an unselective condition (>20% pass) is bundled with the next
    /// selective one instead of getting its own IO round-trip. Once no
    /// selective subset smaller than the full projection remains, read all
    /// columns so the arriving batch emits directly.
    fn choose_stage(&self, from: usize) -> (Range<usize>, Vec<usize>) {
        let total = self.conditions.len();
        let num_cols = self.num_cols();
        if from >= total {
            return (total..total, (0..num_cols).collect());
        }
        let Some(selective) = (from..total).find(|&k| self.conditions[k].is_selective()) else {
            return (from..total, (0..num_cols).collect());
        };
        let end = selective + 1;
        let cols = self.stage_columns(from..end);
        if cols.is_empty() || cols.len() >= num_cols {
            return (from..total, (0..num_cols).collect());
        }
        (from..end, cols)
    }

    fn schedule_stage(
        &mut self,
        row_group: usize,
        from: usize,
        selection: RowSelection,
        expected_rows: usize,
    ) -> QueryRowGroupMetadata {
        let (conditions, columns) = self.choose_stage(from);
        self.in_flight.insert(
            row_group,
            RowGroupProgress {
                conditions,
                remaining_rows: expected_rows,
                passing_rows: Vec::new(),
            },
        );
        QueryRowGroupMetadata::new(
            &self.table,
            row_group,
            selection,
            self.sub_projection(&columns),
        )
    }

    fn start_row_group(&mut self, row_group: usize) -> Option<QueryRowGroupMetadata> {
        let live_rows = self.table.row_groups[row_group].live_rows().max(0) as usize;
        (live_rows > 0).then(|| self.schedule_stage(row_group, 0, RowSelection::All, live_rows))
    }

    fn complete_full_batch(&mut self, row_group: usize, input_rows: usize) {
        let progress = self
            .in_flight
            .get_mut(&row_group)
            .expect("full batch belongs to an in-flight row group");
        progress.remaining_rows -= input_rows;
        if progress.remaining_rows == 0 {
            self.in_flight.remove(&row_group);
        }
    }

    fn complete_narrow_batch(
        &mut self,
        row_group: usize,
        input_rows: usize,
        conditions: Range<usize>,
        surviving: &[u32],
    ) {
        let progress = self
            .in_flight
            .get_mut(&row_group)
            .expect("narrow batch belongs to an in-flight row group");
        progress.passing_rows.extend_from_slice(surviving);
        progress.remaining_rows -= input_rows;
        if progress.remaining_rows > 0 {
            return;
        }
        for k in conditions.clone() {
            self.conditions[k].groups_sampled += 1;
        }
        let mut passing = self
            .in_flight
            .remove(&row_group)
            .expect("row group present")
            .passing_rows;
        if passing.is_empty() {
            return;
        }
        let row_group_metadata = &self.table.row_groups[row_group];
        let count = passing.len();
        // If every row survived and the row group has no deletes, use `All` to
        // skip building a per-row filter mask in the indexer/decoder.
        let selection = if count as i64 == row_group_metadata.num_rows
            && row_group_metadata.deleted_rows.is_none()
        {
            RowSelection::All
        } else {
            passing.sort_unstable();
            RowSelection::Indices(passing.into())
        };
        let request = self.schedule_stage(row_group, conditions.end, selection, count);
        self.pending_followups.push_back(request);
    }
}

/// Per-worker handle shared by that worker's [`RowGroupInjector`],
/// [`RangeCutter`], and [`FetchingFilter`]. Uses one `Mutex` per worker so it
/// is never contended.
#[derive(Clone)]
pub(crate) struct WorkerFilter(Arc<Mutex<WorkerFilterState>>);

impl WorkerFilter {
    /// Build one handle per worker, or return `Ok(None)` when staging cannot
    /// save IO (empty table, no conditions, or condition 0 already reads every
    /// projected column).
    pub(crate) fn try_new_for_workers(
        table: Arc<ParquetTable>,
        projection: Arc<Projection>,
        conditions: &[Expression],
        emit_row_group_metadata: bool,
        workers: usize,
    ) -> Result<Option<Vec<Self>>, CompileError> {
        let num_cols = projection.indices().len();
        if conditions.is_empty() || table.row_groups().is_empty() {
            return Ok(None);
        }
        let compiled: Vec<_> = conditions
            .iter()
            .map(Condition::compile)
            .collect::<Result<_, _>>()?;
        if compiled[0].columns.is_empty() || compiled[0].columns.len() >= num_cols {
            return Ok(None);
        }
        Ok(Some(
            (0..workers)
                .map(|_| {
                    Self(Arc::new(Mutex::new(WorkerFilterState {
                        table: table.clone(),
                        projection: projection.clone(),
                        emit_row_group_metadata,
                        conditions: compiled.clone(),
                        in_flight: HashMap::default(),
                        pending_followups: VecDeque::new(),
                    })))
                })
                .collect(),
        ))
    }

    pub(crate) fn finish_row_group(&self, row_group: usize) {
        self.0.lock().unwrap().in_flight.remove(&row_group);
    }
}

impl QueryRowGroupMetadataBuilder for WorkerFilter {
    fn build(&self, row_group_idx: usize) -> Option<QueryRowGroupMetadata> {
        self.0.lock().unwrap().start_row_group(row_group_idx)
    }

    fn pop_followup(&self) -> Option<QueryRowGroupMetadata> {
        self.0.lock().unwrap().pending_followups.pop_front()
    }

    fn has_unfinished(&self) -> bool {
        !self.0.lock().unwrap().in_flight.is_empty()
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for WorkerFilter {
    type Unary = FetchingFilter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<FetchingFilter> {
        let (num_cols, emit_row_group_metadata, evals) = {
            let state = self.0.lock().unwrap();
            let evals = state.conditions.iter().map(|c| (c.eval)()).collect();
            (state.num_cols(), state.emit_row_group_metadata, evals)
        };
        Built::new(FetchingFilter {
            worker: self,
            num_cols,
            emit_row_group_metadata,
            evals,
        })
    }
}

pub(crate) struct FetchingFilter {
    worker: WorkerFilter,
    num_cols: usize,
    emit_row_group_metadata: bool,
    evals: Vec<ExprEvalFn>,
}

impl FetchingFilter {
    fn eval_bool(eval: &mut ExprEvalFn, batch: &RecordBatch) -> UnaryResult<ArrayRef> {
        let arr = eval(batch).into_array(batch.num_rows());
        if arr.as_boolean_opt().is_none() {
            return Err(crate::op_err(std::io::Error::other(format!(
                "a WHERE condition evaluated to {}, not BOOLEAN",
                arr.data_type()
            ))));
        }
        Ok(arr)
    }

    fn apply_conditions(
        &mut self,
        mut rows: RecordBatch,
        conditions: Range<usize>,
        batch_columns: BatchColumns<'_>,
        record_stats: bool,
    ) -> UnaryResult<RecordBatch> {
        for k in conditions {
            if rows.num_rows() == 0 {
                break;
            }
            let own_batch = self.worker.0.lock().unwrap().conditions[k]
                .project_batch(&rows, batch_columns)?;
            let mask = Self::eval_bool(&mut self.evals[k], &own_batch)?;
            let before = rows.num_rows();
            rows = filter_record_batch(&rows, mask.as_boolean()).map_err(crate::op_err)?;
            if record_stats {
                let mut state = self.worker.0.lock().unwrap();
                state.conditions[k].rows_tested += before;
                state.conditions[k].rows_passed += rows.num_rows();
            }
        }
        Ok(rows)
    }

    fn emit_full_batch(
        &mut self,
        row_group: usize,
        batch: RecordBatch,
        conditions: Range<usize>,
        output: &mut dyn Sender<RecordBatch>,
    ) -> UnaryResult<()> {
        let input_rows = batch.num_rows();
        let out = if self.emit_row_group_metadata {
            batch
        } else {
            let own_columns: Vec<usize> = (0..self.num_cols).collect();
            batch.project(&own_columns).map_err(crate::op_err)?
        };
        let out = self.apply_conditions(out, conditions, BatchColumns::Full, false)?;
        if out.num_rows() > 0 {
            output.send(out)?;
        }
        self.worker
            .0
            .lock()
            .unwrap()
            .complete_full_batch(row_group, input_rows);
        Ok(())
    }

    fn advance_narrow_batch(
        &mut self,
        row_group: usize,
        mut batch: RecordBatch,
        conditions: Range<usize>,
    ) -> UnaryResult<()> {
        let input_rows = batch.num_rows();
        let stage_columns = self.worker.0.lock().unwrap().stage_columns(conditions.clone());
        // Drop `global_row_group` (every row in this batch shares `row_group`),
        // keeping the data columns and trailing `row_index` aligned through
        // `filter_record_batch`.
        batch.remove_column(global_row_group_column(&batch));
        let rows = self.apply_conditions(
            batch,
            conditions.clone(),
            BatchColumns::Subset(&stage_columns),
            true,
        )?;
        let surviving: &[u32] = if rows.num_rows() > 0 {
            row_index(&rows).values()
        } else {
            &[]
        };
        self.worker
            .0
            .lock()
            .unwrap()
            .complete_narrow_batch(row_group, input_rows, conditions, surviving);
        Ok(())
    }
}

impl Unary<RecordBatch, RecordBatch> for FetchingFilter {
    fn consume(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
        _io: &mut dispatch::OperatorIO,
    ) -> UnaryResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let row_group = global_row_group(&batch)
            .values()
            .as_primitive::<UInt32Type>()
            .value(0) as usize;
        let conditions = self.worker.0.lock().unwrap().in_flight[&row_group]
            .conditions
            .clone();
        // The decoder appends the two metadata columns right after the data
        // columns, so `global_row_group_column(&batch)` is the number of data
        // columns in this batch. Narrow stages always request strictly fewer
        // than `num_cols`, so seeing all `num_cols` means this is the final
        // full-projection pass ready to emit downstream.
        if global_row_group_column(&batch) == self.num_cols {
            self.emit_full_batch(row_group, batch, conditions, output)
        } else {
            self.advance_narrow_batch(row_group, batch, conditions)
        }
    }
}
