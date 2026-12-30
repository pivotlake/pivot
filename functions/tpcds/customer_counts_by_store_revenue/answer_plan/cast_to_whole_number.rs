//! The step of a plan that casts a column of floats to whole numbers of 32 bits: a `project`
//! of the one expression `CAST(column AS INT)`. A float loses the digits after its point. The
//! query fails for a float whose whole part has no room in 32 bits.

use super::kit_rows::{
    batches_have_the_types, evaluate_all, mapped_rows_are_projected, maps_batches, sends_exactly,
};
use super::kit_value::{ExecValue, WriteColumn, copy_types, hold_rows, open_columns};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::float::convert_to_i32;
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// The whole numbers of 32 bits.
pub open spec fn whole_numbers_of_32_bits() -> NumberType {
    NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int }
}

/// `CAST(column AS INT)`
pub open spec fn whole_part_of_column(column: int) -> Seq<Expression> {
    seq![
        Expression::Cast {
            input: Box::new(Expression::Column(column)),
            target: whole_numbers_of_32_bits(),
        },
    ]
}

/// A batch with one column: the whole parts of the floats in `column` of `batch`.
fn cast_batch(batch: &RecordBatch, column: usize, types: &Vec<Type>) -> (result: UnaryResult<
    RecordBatch,
>)
    requires
        batch.column_types() == types@,
        column < types.len(),
    ensures
        result matches Ok(computed) ==> {
            &&& computed.rows() == batch.rows().map_values(
                evaluate_all(whole_part_of_column(column as int)),
            )
            &&& computed.column_types() == seq![Type::Int32]
        },
{
    let ghost rows = batch.rows();
    let ghost outputs = whole_part_of_column(column as int);
    let row_count = batch.count_rows();
    if row_count as usize > MAX_NEW_ROWS {
        return Err(create_error("a batch has more rows than a new column can have"));
    }
    let columns = open_columns(batch, types)?;
    let mut allocator = SlabAllocator::new(false);
    let result_type = Type::Int32;
    let mut whole_parts = WriteColumn::create(&mut allocator, row_count as usize, &result_type)?;
    for row in 0..row_count
        invariant
            row_count == rows.len(),
            column < columns.len(),
            hold_rows(columns@, rows),
            outputs == whole_part_of_column(column as int),
            whole_parts.capacity() == row_count,
            whole_parts.column_type() == Type::Int32,
            whole_parts.values().len() == row,
            forall|earlier: int|
                0 <= earlier < row ==> (#[trigger] whole_parts.values()[earlier]) == evaluate(
                    outputs[0],
                    rows[earlier],
                ),
    {
        assert(columns@[column as int].holds(rows, column as int));
        let value = columns[column].read(row)?;
        assert(value@ == rows[row as int][column as int]);
        let whole_part = match value {
            ExecValue::Null => ExecValue::Null,
            ExecValue::Float(float) => match convert_to_i32(float) {
                Some(number) => ExecValue::Integer(number as i128),
                None => {
                    return Err(create_error("a float has no whole part of 32 bits"));
                },
            },
            _ => {
                return Err(create_error("a value that is cast to a whole number is no float"));
            },
        };
        assert(whole_part@ == evaluate(outputs[0], rows[row as int])) by {
            reveal_with_fuel(evaluate, 2);
        }
        whole_parts = whole_parts.push(&mut allocator, whole_part)?;
    }
    let created = vec![whole_parts.finish()];
    let ghost columns_created = created@;
    let computed = RecordBatch::create(created);
    proof {
        assert(computed.column_types() =~= seq![Type::Int32]);
        assert forall|row: int| 0 <= row < rows.len() implies #[trigger] computed.rows()[row]
            == evaluate_each(outputs, rows[row]) by {
            assert(computed.rows()[row][0] == columns_created[0].values()[row]);
            assert(computed.rows()[row] =~= evaluate_each(outputs, rows[row]));
        }
        assert(computed.rows() =~= rows.map_values(evaluate_all(outputs)));
    }
    Ok(computed)
}

/// `project(chain, [CAST(column AS INT)])`: for each row of `chain`, the whole part of the
/// float that it has in `column`. The columns of `chain` have `types`.
pub fn cast_floats_to_whole_numbers(
    chain: RecordBatchOperatorSpec,
    column: usize,
    types: &Vec<Type>,
) -> (computed: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        column < types.len(),
    ensures
        computed.worker_count() == chain.worker_count(),
        sends_types(computed, seq![Type::Int32]),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                computed,
                project(rows, whole_part_of_column(column as int)),
                seq![Type::Int32],
            ),
{
    let ghost views = whole_part_of_column(column as int);
    let ghost row_types = types@;
    let ghost new_types = seq![Type::Int32];
    let ghost no_function = None;
    let types = Arc::new(copy_types(types));
    let builder = move || -> (function: _)
        ensures
            has_type_of(function, no_function),
            maps_batches(function, row_types, evaluate_all(views), new_types),
        {
            let types = types.clone();
            let function = move |batch: RecordBatch| -> (result: UnaryResult<RecordBatch>)
                requires
                    batch.column_types() == row_types,
                ensures
                    result matches Ok(computed) ==> {
                        &&& computed.rows() == batch.rows().map_values(evaluate_all(views))
                        &&& computed.column_types() == new_types
                    },
                { cast_batch(&batch, column, &types) };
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
