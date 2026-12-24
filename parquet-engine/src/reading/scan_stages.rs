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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
        *rows = passing.set_indices().map(|row| rows[row]).collect();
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

    /// The first read of a row group `output_read` would read whole.
    pub fn plan_first_read(
        self: &Arc<Self>,
        output_read: QueryRowGroupMetadata,
    ) -> QueryRowGroupMetadata {
        // An empty row group reaches no decoder that could end its stage.
        if output_read.num_rows() == 0 {
            return output_read;
        }
        self.row_groups_in_stages.fetch_add(1, Ordering::Relaxed);
        self.plan_read(output_read, 0)
    }

    /// The next read of a row group with passing rows, if one is waiting.
    pub fn take_next_read(self: &Arc<Self>) -> Option<QueryRowGroupMetadata> {
        loop {
            match self.selected_row_groups.steal() {
                Steal::Success(SelectedRowGroup {
                    last_read,
                    next_stage,
                }) => return Some(self.plan_read(last_read, next_stage)),
                Steal::Retry => continue,
                Steal::Empty => return None,
            }
        }
    }

    /// Whether a row group may still come back for another read.
    pub fn has_row_groups_in_stages(&self) -> bool {
        self.row_groups_in_stages.load(Ordering::Acquire) > 0
    }

    /// The read that tests the filters of `next_stage`, or `last_read` when no
    /// stage is left.
    fn plan_read(
        self: &Arc<Self>,
        last_read: QueryRowGroupMetadata,
        next_stage: usize,
    ) -> QueryRowGroupMetadata {
        if next_stage == self.stages.len() {
            self.count_out_row_group();
            return last_read;
        }
        let projection = Arc::new(project(&self.stages[next_stage].column_reads));
        QueryRowGroupMetadata::for_filter_read(
            FilterRead {
                scan: self.clone(),
                stage: next_stage,
                last_read,
                passing_rows: Mutex::default(),
            },
            projection,
        )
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

/// A read that finds the rows of a row group passing a stage's filters, and
/// emits no batch.
pub struct FilterRead {
    scan: Arc<ScanStages>,
    stage: usize,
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

    /// Tests the stage's filters on `batch` and keeps the rows that pass. The
    /// first row of `batch` is the `first_row`th this read decodes, and
    /// `live_rows` has a bit per row when the table format deleted some.
    pub fn test_rows(
        &self,
        batch: RecordBatch,
        first_row: usize,
        live_rows: Option<BooleanBuffer>,
        evaluators: &mut StageEvaluators,
    ) -> dispatch::UnaryResult<()> {
        let mut rows: Vec<u32> = match live_rows {
            Some(live_rows) => live_rows.set_indices().map(|row| row as u32).collect(),
            None => (0..batch.num_rows() as u32).collect(),
        };
        let evaluators = evaluators.for_stage(&self.scan, self.stage);
        self.scan.stages[self.stage].retain_passing_rows(batch, &mut rows, evaluators)?;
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
            next_stage: self.stage + 1,
        });
        waker_set().notify_one_near(current_node());
    }
}

/// One worker's evaluators of the filters it has tested, by stage.
#[derive(Default)]
pub struct StageEvaluators(HashMap<usize, Vec<ExprEvalFn>>);

impl StageEvaluators {
    fn for_stage(&mut self, scan: &ScanStages, stage: usize) -> &mut [ExprEvalFn] {
        self.0.entry(stage).or_insert_with(|| {
            let filters = scan.stages[stage].filters.iter();
            filters.map(|create_evaluator| create_evaluator()).collect()
        })
    }
}
