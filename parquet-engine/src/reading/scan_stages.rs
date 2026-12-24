//! Reads a row group's filter columns first, and its other columns only for
//! the rows that pass.
//!
//! A scan's pushed-down filters are split into [`FilterStage`]s, one per set of
//! columns they read. A row group goes through the fetcher once per stage:
//!
//! 1. A [`FilterRead`] fetches only the columns of the next stage's filters.
//! 2. The decoders test the filters on the decoded rows and keep the positions
//!    of the rows that pass. No batch leaves the scan.
//! 3. The row group goes back to the fetchers with the passing rows selected.
//!    The next read leaves out the pages that hold none of them.
//!
//! Waiting for a filter that most rows pass costs more than it saves. Once
//! enough row groups have shown that of a stage, no read waits for it alone:
//! its columns are read along with those of the next stage that is worth
//! waiting for, or by the last read when there is none.
//!
//! The last read takes the scan's own projection, the filter columns included.
//! Their pages were just decompressed, so they usually come from the cache. A
//! row group with no passing row is not read again.
//!
//! Some filters can fail the query over some values, and may count on the other
//! filters to drop those. Each has a stage of its own after all the others, and
//! is tested only on the rows that passed those.
//!
//! The query's `Filter` still tests every row the scan emits, so a filter may
//! be left out of the stages without changing the result.

use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::table::ParquetTable;
use ahash::HashMap;
use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_buffer::BooleanBuffer;
use arrow_select::take::take_record_batch;
use crossbeam_deque::{Injector, Steal};
use dispatch::VariantExtract;
use dispatch::waker::waker_set;
use dispatch::worker::current_node;
use planner::compile::{Error as CompileError, ExprEvalFn, ExprFn};
use planner::expression::{Expression, Function, Ref, VariantGet};
use planner::types::{Type, physical_arrow_type};
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// How many row groups a stage filters before it is judged by how many rows
/// pass.
const ROW_GROUPS_TO_SAMPLE: usize = 8;

/// The largest share of its rows a stage may pass and still be waited for.
const MAX_PASSING_PERCENT: usize = 20;

/// A column, or a path of a variant column, that a scan or a filter reads.
type ColumnRead = (usize, Option<VariantExtract>);

fn list_column_reads(projection: &Projection) -> Vec<ColumnRead> {
    let columns = projection.column_indices.iter().enumerate();
    columns
        .map(|(position, &column)| (column, projection.extract_at(position).cloned()))
        .collect()
}

/// A filter split into what it reads and what it tests.
struct StagedFilter {
    column_reads: Vec<ColumnRead>,
    /// The filter over a batch of just `column_reads`.
    filter: Expression,
    /// Whether testing it can fail the query over some values.
    can_fail: bool,
}

impl StagedFilter {
    /// Splits `filter` for a scan of `output_reads`. Returns `None` for a filter
    /// that reads no column, or one the scan does not read.
    fn split(filter: &Expression, output_reads: &[ColumnRead]) -> Option<Self> {
        let mut filter = filter.clone();
        let mut column_reads: Vec<ColumnRead> = Vec::new();
        let mut can_fail = false;
        filter.visit_mut(&mut |expression| {
            let Some(found) = FoundColumnRead::find(expression, output_reads) else {
                can_fail |= expression.can_fail();
                return true;
            };
            can_fail |= found.conversion.is_some();
            let position = column_reads
                .iter()
                .position(|known| *known == found.column_read)
                .unwrap_or(column_reads.len());
            let column = Expression::Ref(Ref {
                column_idx: position,
                return_type: found.emitted_type,
                name: None,
            });
            if position == column_reads.len() {
                column_reads.push(found.column_read);
            }
            *expression = match found.conversion {
                Some(as_type) => Expression::Function(Function::VariantGet(VariantGet {
                    input: Box::new(column),
                    path: Vec::new(),
                    as_type: Some(as_type),
                })),
                None => column,
            };
            false
        });
        let is_scanned = |column: usize| output_reads.iter().any(|(scanned, _)| *scanned == column);
        let can_be_staged =
            !column_reads.is_empty() && column_reads.iter().all(|(column, _)| is_scanned(*column));
        can_be_staged.then_some(Self {
            column_reads,
            filter,
            can_fail,
        })
    }
}

/// What one expression of a filter reads of a column.
struct FoundColumnRead {
    column_read: ColumnRead,
    /// The type the scan emits for it.
    emitted_type: Type,
    /// The type the filter still has to convert it to.
    conversion: Option<Type>,
}

impl FoundColumnRead {
    /// Returns `None` when `expression` is neither a column nor a path of one.
    ///
    /// The scan converts every row it decodes. So a conversion that can fail is
    /// left to the filter, which sees only the rows that passed the others,
    /// unless `output_reads` makes the same one anyway.
    fn find(expression: &Expression, output_reads: &[ColumnRead]) -> Option<Self> {
        match expression {
            Expression::Ref(column) => Some(Self {
                column_read: (column.column_idx, None),
                emitted_type: column.return_type.clone(),
                conversion: None,
            }),
            Expression::Function(Function::VariantGet(get)) => {
                let Expression::Ref(column) = get.input.as_ref() else {
                    return None;
                };
                let read_path_as = |as_type: Option<&Type>| {
                    let extract = VariantExtract {
                        path: get.path.clone(),
                        as_type: as_type.map(physical_arrow_type),
                    };
                    (column.column_idx, Some(extract))
                };
                let converted_read = read_path_as(get.as_type.as_ref());
                Some(
                    if !get.can_fail() || output_reads.contains(&converted_read) {
                        Self {
                            column_read: converted_read,
                            emitted_type: get.result_type(),
                            conversion: None,
                        }
                    } else {
                        Self {
                            column_read: read_path_as(None),
                            emitted_type: Type::Variant,
                            conversion: get.as_type.clone(),
                        }
                    },
                )
            }
            _ => None,
        }
    }
}

/// Filters that read the same columns.
struct FilterStage {
    column_reads: Vec<ColumnRead>,
    /// The filters, compiled over batches holding just `column_reads`.
    filters: Vec<ExprFn>,
    /// The row groups tested so far, and how many of their rows were tested
    /// and passed.
    row_groups_tested: AtomicUsize,
    rows_tested: AtomicUsize,
    rows_passed: AtomicUsize,
}

impl FilterStage {
    /// The stages of a scan of `output_reads` for `filters`, those that read the
    /// fewest bytes first. The filters that can fail come after all the others,
    /// in the order of the query.
    fn create_for_filters(
        filters: &[Expression],
        output_reads: &[ColumnRead],
        count_bytes: impl Fn(&[ColumnRead]) -> usize,
    ) -> Result<Vec<Self>, CompileError> {
        let mut stages: Vec<Self> = Vec::new();
        let mut stages_that_can_fail = Vec::new();
        for filter in filters {
            let Some(staged) = StagedFilter::split(filter, output_reads) else {
                continue;
            };
            let filter = staged.filter.compile()?;
            let same_columns = stages
                .iter_mut()
                .find(|stage| stage.column_reads == staged.column_reads);
            match same_columns {
                Some(stage) if !staged.can_fail => stage.filters.push(filter),
                _ => {
                    let stage = Self {
                        column_reads: staged.column_reads,
                        filters: vec![filter],
                        row_groups_tested: AtomicUsize::new(0),
                        rows_tested: AtomicUsize::new(0),
                        rows_passed: AtomicUsize::new(0),
                    };
                    if staged.can_fail {
                        stages_that_can_fail.push(stage);
                    } else {
                        stages.push(stage);
                    }
                }
            }
        }
        stages.sort_by_cached_key(|stage| count_bytes(&stage.column_reads));
        stages.append(&mut stages_that_can_fail);
        Ok(stages)
    }

    /// Whether to find the rows that pass before reading any later column.
    fn is_worth_waiting_for(&self) -> bool {
        let rows_tested = self.rows_tested.load(Ordering::Relaxed);
        let rows_passed = self.rows_passed.load(Ordering::Relaxed);
        self.row_groups_tested.load(Ordering::Relaxed) < ROW_GROUPS_TO_SAMPLE
            || rows_passed * 100 <= rows_tested * MAX_PASSING_PERCENT
    }

    /// Drops from `rows`, positions in `batch`, those that fail a filter. The
    /// filters see no other row. `batch` holds just the stage's columns.
    fn retain_passing_rows(
        &self,
        batch: RecordBatch,
        rows: &mut Vec<u32>,
        evaluators: &mut [ExprEvalFn],
    ) -> dispatch::UnaryResult<()> {
        let batch = if rows.len() < batch.num_rows() {
            let positions = UInt32Array::from_iter_values(rows.iter().copied());
            take_record_batch(&batch, &positions).map_err(crate::op_err)?
        } else {
            batch
        };
        let mut passing = BooleanBuffer::new_set(rows.len());
        for evaluate in evaluators {
            let result = evaluate(&batch).into_array(rows.len());
            let mask = result.as_boolean_opt().ok_or_else(|| {
                crate::op_err(std::io::Error::other(format!(
                    "a pushed-down filter evaluated to {}, not BOOLEAN",
                    result.data_type()
                )))
            })?;
            passing = &passing & mask.values();
            // A row whose filter is NULL does not pass.
            if let Some(nulls) = mask.nulls() {
                passing = &passing & nulls.inner();
            }
        }
        self.rows_tested.fetch_add(rows.len(), Ordering::Relaxed);
        *rows = passing.set_indices().map(|row| rows[row]).collect();
        self.rows_passed.fetch_add(rows.len(), Ordering::Relaxed);
        Ok(())
    }
}

/// The filter stages of one scan, shared by its workers.
pub struct ScanStages {
    /// In the order they are read.
    stages: Vec<FilterStage>,
    /// Row groups with passing rows, waiting for their next read.
    selected_row_groups: Injector<SelectedRowGroup>,
    /// The row groups whose first read was planned and whose last was not yet.
    /// The fetchers must not finish while there are any, because the decoders
    /// may still send one back.
    row_groups_in_stages: AtomicUsize,
}

/// A row group with rows that passed every stage before `next_stage`.
struct SelectedRowGroup {
    /// The read of the scan's own projection, for the passing rows.
    last_read: QueryRowGroupMetadata,
    next_stage: usize,
}

impl ScanStages {
    /// Plans the stages of a scan of `output` that `filters` were pushed into.
    /// Returns `None` when no filter is worth testing ahead of the scan.
    pub fn create(
        table: &ParquetTable,
        filters: &[Expression],
        output: &Projection,
    ) -> Result<Option<Arc<Self>>, CompileError> {
        if table.row_groups().is_empty() {
            return Ok(None);
        }
        let output_reads = list_column_reads(output);
        // The first row group stands in for all of them.
        let count_bytes = |column_reads: &[ColumnRead]| {
            let projection = Arc::new(project(column_reads));
            QueryRowGroupMetadata::new(table, 0, RowSelection::All, projection)
                .compute_projected_bytes()
        };
        let mut stages = FilterStage::create_for_filters(filters, &output_reads, count_bytes)?;
        // Every stage's columns are decoded once more by the last read. That
        // pays off only while most of the output is still to be read.
        let output_bytes = count_bytes(&output_reads);
        let mut bytes_read = 0;
        let worthwhile_stages = stages
            .iter()
            .take_while(|stage| {
                bytes_read += count_bytes(&stage.column_reads);
                bytes_read * 2 <= output_bytes
            })
            .count();
        stages.truncate(worthwhile_stages);
        if stages.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            stages,
            selected_row_groups: Injector::new(),
            row_groups_in_stages: AtomicUsize::new(0),
        })))
    }

    /// The first read of a row group `output_read` would read whole: that one
    /// when no stage is worth waiting for.
    pub fn plan_first_read(
        self: &Arc<Self>,
        output_read: QueryRowGroupMetadata,
    ) -> QueryRowGroupMetadata {
        // An empty row group reaches no decoder that could end its stage.
        if output_read.num_rows() == 0 {
            return output_read;
        }
        match self.plan_filter_read(&output_read, 0) {
            Some(filter_read) => {
                self.row_groups_in_stages.fetch_add(1, Ordering::Relaxed);
                filter_read
            }
            None => output_read,
        }
    }

    /// The next read of a row group with passing rows, if one is waiting.
    pub fn take_next_read(self: &Arc<Self>) -> Option<QueryRowGroupMetadata> {
        loop {
            match self.selected_row_groups.steal() {
                Steal::Success(SelectedRowGroup {
                    last_read,
                    next_stage,
                }) => {
                    let filter_read = self.plan_filter_read(&last_read, next_stage);
                    return Some(filter_read.unwrap_or_else(|| {
                        self.count_out_row_group();
                        last_read
                    }));
                }
                Steal::Retry => continue,
                Steal::Empty => return None,
            }
        }
    }

    /// Whether a row group may still come back for another read.
    pub fn has_row_groups_in_stages(&self) -> bool {
        self.row_groups_in_stages.load(Ordering::Acquire) > 0
    }

    /// The read that tests the filters from `next_stage` up to the first worth
    /// waiting for. `None` when none is left.
    fn plan_filter_read(
        self: &Arc<Self>,
        last_read: &QueryRowGroupMetadata,
        next_stage: usize,
    ) -> Option<QueryRowGroupMetadata> {
        let stage_to_wait_for = (next_stage..self.stages.len())
            .find(|&stage| self.stages[stage].is_worth_waiting_for())?;
        let stages = next_stage..stage_to_wait_for + 1;
        let column_reads: Vec<ColumnRead> = self.stages[stages.clone()]
            .iter()
            .flat_map(|stage| stage.column_reads.iter().cloned())
            .collect();
        Some(QueryRowGroupMetadata::for_filter_read(
            FilterRead {
                scan: self.clone(),
                stages,
                last_read: last_read.clone(),
                passing_rows: Mutex::default(),
            },
            Arc::new(project(&column_reads)),
        ))
    }

    /// Counts a row group out of the stages. The last one wakes every worker,
    /// because each has to finish its own fetcher.
    fn count_out_row_group(&self) {
        if self.row_groups_in_stages.fetch_sub(1, Ordering::AcqRel) == 1 {
            waker_set().notify_all();
        }
    }
}

fn project(column_reads: &[ColumnRead]) -> Projection {
    let (columns, extracts): (Vec<_>, Vec<_>) = column_reads.iter().cloned().unzip();
    Projection::columns_with_extracts(columns, extracts)
}

/// A read that finds the rows of a row group passing the filters of some
/// stages, and emits no batch.
pub struct FilterRead {
    scan: Arc<ScanStages>,
    /// The stages tested. The read holds the columns of each in turn.
    stages: Range<usize>,
    /// The read of the scan's own projection that this one selects rows for.
    last_read: QueryRowGroupMetadata,
    /// The rows found to pass so far, by position in the row group. Several
    /// workers can decode the row group, so they are in no order.
    passing_rows: Mutex<Vec<u32>>,
}

impl FilterRead {
    /// The read of the scan's own projection that this one selects rows for.
    pub fn last_read(&self) -> &QueryRowGroupMetadata {
        &self.last_read
    }

    /// Tests the stages' filters on `batch` and keeps the rows that pass. The
    /// first row of `batch` is the `first_row`th this read decodes, and
    /// `live_rows` has a bit per row when the table format deleted some.
    pub fn test_rows(
        &self,
        batch: &RecordBatch,
        first_row: usize,
        live_rows: Option<BooleanBuffer>,
        evaluators: &mut StageEvaluators,
    ) -> dispatch::UnaryResult<()> {
        let mut rows: Vec<u32> = match live_rows {
            Some(live_rows) => live_rows.set_indices().map(|row| row as u32).collect(),
            None => (0..batch.num_rows() as u32).collect(),
        };
        let mut first_column = 0;
        for stage_idx in self.stages.clone() {
            let stage = &self.scan.stages[stage_idx];
            let end_column = first_column + stage.column_reads.len();
            let columns: Vec<usize> = (first_column..end_column).collect();
            stage.retain_passing_rows(
                batch.project(&columns).map_err(crate::op_err)?,
                &mut rows,
                evaluators.for_stage(stage_idx, stage),
            )?;
            first_column = end_column;
        }
        let decoded_rows = rows.into_iter().map(|row| first_row + row as usize);
        let mut passing_rows = self.passing_rows.lock().unwrap();
        match self.last_read.selection() {
            RowSelection::Indices(selected) => {
                passing_rows.extend(decoded_rows.map(|row| selected[row]));
            }
            RowSelection::All | RowSelection::Range(_) => {
                passing_rows.extend(decoded_rows.map(|row| row as u32));
            }
        }
        Ok(())
    }

    /// Ends the read once all its rows are tested or known not to pass, and
    /// sends the row group back to the fetchers when some passed.
    pub fn finish(&self) {
        for stage in &self.scan.stages[self.stages.clone()] {
            stage.row_groups_tested.fetch_add(1, Ordering::Relaxed);
        }
        let mut passing_rows = mem::take(&mut *self.passing_rows.lock().unwrap());
        if passing_rows.is_empty() {
            self.scan.count_out_row_group();
            return;
        }
        let last_read = if passing_rows.len() as i64 == self.last_read.num_rows() {
            // A read of every row can be split between workers.
            self.last_read.clone()
        } else {
            passing_rows.sort_unstable();
            self.last_read
                .select_rows(RowSelection::Indices(passing_rows.into()))
        };
        self.scan.selected_row_groups.push(SelectedRowGroup {
            last_read,
            next_stage: self.stages.end,
        });
        waker_set().notify_one_near(current_node());
    }
}

/// One worker's evaluators of the filters it has tested, by stage.
#[derive(Default)]
pub struct StageEvaluators(HashMap<usize, Vec<ExprEvalFn>>);

impl StageEvaluators {
    fn for_stage(&mut self, stage_idx: usize, stage: &FilterStage) -> &mut [ExprEvalFn] {
        self.0.entry(stage_idx).or_insert_with(|| {
            let filters = stage.filters.iter();
            filters.map(|create_evaluator| create_evaluator()).collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::decoding::tests::{i32_schema, make_test_table};
    use arrow_array::{ArrayRef, Int32Array, Scalar};
    use dispatch::memory::init_test_free_pool;
    use planner::expression::{Compare, CompareType};
    use planner::types::Type;

    const ROWS: i64 = 100;

    fn less_than(column_idx: usize, value: i32) -> Expression {
        let value: ArrayRef = Arc::new(Int32Array::from(vec![value]));
        Expression::Compare(Compare {
            left: Box::new(Expression::Ref(Ref {
                column_idx,
                return_type: Type::Int32,
                name: None,
            })),
            right: Box::new(Expression::Constant(Scalar::new(value))),
            compare_type: CompareType::Less,
            return_type: Type::Boolean,
        })
    }

    /// The columns the first read of a row group takes, once `row_groups` row
    /// groups went through every stage of a scan filtered by `filters`. Every
    /// column holds the numbers up to [`ROWS`].
    fn columns_read_first_after(row_groups: usize, filters: &[Expression]) -> Vec<usize> {
        let table = make_test_table(i32_schema(&["a", "b", "c"]), ROWS);
        let output = Projection::columns([0, 1, 2]);
        let stages = ScanStages::create(&table, filters, &output)
            .unwrap()
            .unwrap();
        let output_read =
            QueryRowGroupMetadata::new(&table, 0, RowSelection::All, Arc::new(output));
        let numbers: ArrayRef = Arc::new(Int32Array::from_iter_values(0..ROWS as i32));
        let mut evaluators = StageEvaluators::default();
        for _ in 0..row_groups {
            let mut read = Some(stages.plan_first_read(output_read.clone()));
            while let Some(filter_read) = read.as_ref().and_then(|read| read.filter_read()) {
                let columns = read.as_ref().unwrap().projection().column_indices.len();
                let batch = RecordBatch::try_from_iter(
                    (0..columns).map(|column| (column.to_string(), numbers.clone())),
                )
                .unwrap();
                filter_read
                    .test_rows(&batch, 0, None, &mut evaluators)
                    .unwrap();
                filter_read.finish();
                read = stages.take_next_read();
            }
        }
        let first_read = stages.plan_first_read(output_read);
        first_read.projection().column_indices.clone()
    }

    #[test]
    fn a_filter_few_rows_pass_is_always_read_first() {
        init_test_free_pool(4);
        let columns = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, &[less_than(0, 5)]);

        assert_eq!(columns, [0]);
    }

    #[test]
    fn a_filter_most_rows_pass_is_not_waited_for_once_sampled() {
        init_test_free_pool(4);
        let filters = [less_than(0, 95)];

        let while_sampling = columns_read_first_after(ROW_GROUPS_TO_SAMPLE - 1, &filters);
        let once_sampled = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, &filters);

        assert_eq!(while_sampling, [0]);
        assert_eq!(once_sampled, [0, 1, 2]);
    }

    #[test]
    fn a_filter_most_rows_pass_is_read_with_the_next_worth_waiting_for() {
        init_test_free_pool(4);
        let filters = [less_than(0, 95), less_than(1, 5)];

        let columns = columns_read_first_after(ROW_GROUPS_TO_SAMPLE, &filters);

        assert_eq!(columns, [0, 1]);
    }
}
