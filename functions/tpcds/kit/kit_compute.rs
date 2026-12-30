//! The step of a plan that calculates new values for each row: a `project` of any expressions.

use super::kit_expression::{ExecExpression, expression_views};
use super::kit_rows::{
    batches_have_the_types, evaluate_all, mapped_rows_are_projected, maps_batches, sends_exactly,
    sends_in_order, sends_projected,
};
use super::kit_value::{ReadColumn, WriteColumn, copy_types, hold_rows, open_columns};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::order::{Answers, project_in_order};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// Whether both are the same type, for the types whose columns a step can hand on as they are.
/// For other types it says no.
fn is_same_plain_type(first: &Type, second: &Type) -> (is_same: bool)
    ensures
        is_same ==> *first == *second,
{
    match (first, second) {
        (Type::Boolean, Type::Boolean) => true,
        (Type::Int8, Type::Int8) => true,
        (Type::Int16, Type::Int16) => true,
        (Type::Int32, Type::Int32) => true,
        (Type::Int64, Type::Int64) => true,
        (Type::Int128, Type::Int128) => true,
        (Type::Float32, Type::Float32) => true,
        (Type::Float64, Type::Float64) => true,
        (Type::Utf8, Type::Utf8) => true,
        (Type::Date, Type::Date) => true,
        (Type::Timestamp, Type::Timestamp) => true,
        (
            Type::Decimal { precision, scale },
            Type::Decimal { precision: other_precision, scale: other_scale },
        ) => *precision == *other_precision && *scale == *other_scale,
        _ => false,
    }
}

/// A new column of `result_type` with the value of `output` on each row of the batch, whose
/// columns are `columns`. Fails for a batch with more rows than a new column can have.
fn compute_column<'a>(
    columns: &'a Vec<ReadColumn<'a>>,
    output: &'a ExecExpression,
    row_count: u32,
    result_type: &Type,
    allocator: &mut SlabAllocator,
    Ghost(rows): Ghost<Seq<Row>>,
) -> (result: UnaryResult<ArrayRef>)
    requires
        hold_rows(columns@, rows),
        row_count == rows.len(),
    ensures
        result matches Ok(computed) ==> {
            &&& computed.values().len() == row_count
            &&& computed.column_type() == *result_type
            &&& forall|row: int|
                0 <= row < row_count ==> (#[trigger] computed.values()[row]) == evaluate(
                    output@,
                    rows[row],
                )
        },
{
    if row_count as usize > MAX_NEW_ROWS {
        return Err(create_error("a batch has more rows than a new column can have"));
    }
    let mut column = WriteColumn::create(allocator, row_count as usize, result_type)?;
    for row in 0..row_count
        invariant
            row_count == rows.len(),
            hold_rows(columns@, rows),
            column.capacity() == row_count,
            column.column_type() == *result_type,
            column.values().len() == row,
            forall|earlier: int|
                0 <= earlier < row ==> (#[trigger] column.values()[earlier]) == evaluate(
                    output@,
                    rows[earlier],
                ),
    {
        let value = output.evaluate(columns, row, Ghost(rows))?;
        column = column.push(allocator, value)?;
    }
    Ok(column.finish())
}

/// A batch with the values of `outputs` on each row of `batch`, in columns of `result_types`.
/// An output that is a column of the batch with the type it is to have is that column as it is,
/// whatever its type. The values of every other output are calculated row by row.
fn compute_batch(
    batch: &RecordBatch,
    outputs: &Vec<ExecExpression>,
    types: &Vec<Type>,
    result_types: &Vec<Type>,
) -> (result: UnaryResult<RecordBatch>)
    requires
        batch.column_types() == types@,
        outputs.len() == result_types.len() > 0,
    ensures
        result matches Ok(computed) ==> {
            &&& computed.rows() == batch.rows().map_values(
                evaluate_all(expression_views(outputs@)),
            )
            &&& computed.column_types() == result_types@
        },
{
    let ghost rows = batch.rows();
    let ghost views = expression_views(outputs@);
    let row_count = batch.count_rows();
    let columns = open_columns(batch, types)?;
    let mut allocator = SlabAllocator::new(false);
    let mut created: Vec<ArrayRef> = Vec::with_capacity(outputs.len());
    for output in 0..outputs.len()
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            batch.column_types() == types@,
            views == expression_views(outputs@),
            outputs.len() == result_types.len(),
            hold_rows(columns@, rows),
            created.len() == output,
            forall|k: int|
                0 <= k < output ==> {
                    &&& (#[trigger] created[k]).values().len() == row_count
                    &&& created[k].column_type() == result_types[k]
                },
            forall|k: int, row: int|
                0 <= k < output && 0 <= row < row_count ==> (#[trigger] created[k].values()[row])
                    == evaluate(views[k], rows[row]),
    {
        assert(views[output as int] == outputs[output as int]@);
        let kept = match &outputs[output] {
            ExecExpression::Column(column) => {
                if *column < types.len() && is_same_plain_type(
                    &types[*column],
                    &result_types[output],
                ) {
                    Some(*column)
                } else {
                    None
                }
            },
            _ => None,
        };
        let values = match kept {
            Some(column) => {
                let values = batch.column(column).clone();
                assert forall|row: int| 0 <= row < row_count implies (#[trigger] values.values()[row])
                    == evaluate(views[output as int], rows[row]) by {
                    assert(values.values()[row] == rows[row][column as int]);
                }
                values
            },
            None => compute_column(
                &columns,
                &outputs[output],
                row_count,
                &result_types[output],
                &mut allocator,
                Ghost(rows),
            )?,
        };
        let ghost earlier = created@;
        created.push(values);
        assert forall|k: int, row: int| 0 <= k < output + 1 && 0 <= row < row_count implies (
        #[trigger] created[k].values()[row]) == evaluate(views[k], rows[row]) by {
            if k < output {
                assert(created[k] == earlier[k]);
            }
        }
        assert forall|k: int| 0 <= k < output + 1 implies {
            &&& (#[trigger] created[k]).values().len() == row_count
            &&& created[k].column_type() == result_types[k]
        } by {
            if k < output {
                assert(created[k] == earlier[k]);
            }
        }
    }
    let ghost columns_created = created@;
    let computed = RecordBatch::create(created);
    proof {
        assert(computed.column_types() =~= result_types@);
        assert forall|row: int| 0 <= row < rows.len() implies #[trigger] computed.rows()[row]
            == evaluate_each(views, rows[row]) by {
            assert forall|k: int| 0 <= k < views.len() implies computed.rows()[row][k]
                == #[trigger] evaluate_each(views, rows[row])[k] by {
                assert(computed.rows()[row][k] == columns_created[k].values()[row]);
            }
            assert(computed.rows()[row] =~= evaluate_each(views, rows[row]));
        }
        assert(computed.rows() =~= rows.map_values(evaluate_all(views)));
    }
    Ok(computed)
}

/// `project(chain, outputs)` and `project_in_order(chain, outputs)`: for each row of `chain`,
/// the values of `outputs` on it, in the order of `chain` if it has one. The columns of `chain`
/// have `types`, and the new columns get `result_types`. An output that is only a column, with
/// the type that it has in `chain`, can be of any type.
pub fn compute_rows(
    chain: RecordBatchOperatorSpec,
    outputs: Vec<ExecExpression>,
    types: &Vec<Type>,
    result_types: &Vec<Type>,
) -> (computed: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        outputs.len() == result_types.len() > 0,
    ensures
        computed.worker_count() == chain.worker_count(),
        computed.is_in_order() == chain.is_in_order(),
        sends_types(computed, result_types@),
        sends_projected(computed, chain, expression_views(outputs@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                computed,
                project(rows, expression_views(outputs@)),
                result_types@,
            ),
        forall|answers: Answers| #[trigger]
            sends_in_order(chain, answers, types@) ==> sends_in_order(
                computed,
                project_in_order(answers, expression_views(outputs@)),
                result_types@,
            ),
{
    let ghost views = expression_views(outputs@);
    let ghost row_types = types@;
    let ghost new_types = result_types@;
    let ghost no_function = None;
    let outputs = Arc::new(outputs);
    let types = Arc::new(copy_types(types));
    let result_types = Arc::new(copy_types(result_types));
    let builder = move || -> (function: _)
        ensures
            has_type_of(function, no_function),
            maps_batches(function, row_types, evaluate_all(views), new_types),
        {
            let outputs = outputs.clone();
            let types = types.clone();
            let result_types = result_types.clone();
            let function = move |batch: RecordBatch| -> (result: UnaryResult<RecordBatch>)
                requires
                    batch.column_types() == row_types,
                ensures
                    result matches Ok(computed) ==> {
                        &&& computed.rows() == batch.rows().map_values(evaluate_all(views))
                        &&& computed.column_types() == new_types
                    },
                { compute_batch(&batch, &outputs, &types, &result_types) };
            assert(has_type_of(function, no_function));
            function
        };
    proof {
        batches_have_the_types(chain, row_types);
    }
    let computed = chain.project(builder);
    proof {
        mapped_rows_are_projected(computed, chain, builder, row_types, views, new_types);
    }
    computed
}

} // verus!
