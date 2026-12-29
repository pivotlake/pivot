//! The step of a plan that keeps some columns of each row, in any order: a `project` of plain
//! columns.

use super::kit_rows::{
    batches_have_the_types, evaluate_all, mapped_rows_are_projected, maps_batches, sends_exactly,
    sends_in_order, sends_projected,
};
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, has_columns, pick_columns};
use sql_semantics::pipeline::batch_chain::{BatchOrder, can_send_batch};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::order::{Answers, project_in_order};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// `project(chain, columns)` and `project_in_order(chain, columns)`: the rows of `chain` with
/// only these columns, in the order of `chain` if it has one.
pub fn pick_columns_of(
    chain: RecordBatchOperatorSpec,
    columns: Vec<usize>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (picked: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        has_columns(types, columns@),
    ensures
        picked.worker_count() == chain.worker_count(),
        picked.is_in_order() == chain.is_in_order(),
        sends_types(picked, pick_columns(types, columns@)),
        sends_projected(picked, chain, read_columns(columns@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_exactly(
                picked,
                project(rows, read_columns(columns@)),
                pick_columns(types, columns@),
            ),
        forall|answers: Answers| #[trigger]
            sends_in_order(chain, answers, types) ==> sends_in_order(
                picked,
                project_in_order(answers, read_columns(columns@)),
                pick_columns(types, columns@),
            ),
{
    let ghost read = columns@;
    let ghost expressions = read_columns(read);
    let ghost result_types = pick_columns(types, read);
    let ghost no_function = None;
    let columns = Arc::new(columns);
    let builder = move || -> (function: _)
        ensures
            has_type_of(function, no_function),
            maps_batches(function, types, evaluate_all(expressions), result_types),
        {
            let columns = columns.clone();
            let function = move |batch: RecordBatch| -> (result: UnaryResult<RecordBatch>)
                requires
                    batch.column_types() == types,
                ensures
                    result matches Ok(picked) ==> {
                        &&& picked.rows() == batch.rows().map_values(evaluate_all(expressions))
                        &&& picked.column_types() == result_types
                    },
                {
                    match batch.project(columns.as_slice()) {
                        Ok(picked) => {
                            proof {
                                assert forall|row: Row| #[trigger]
                                    evaluate_each(expressions, row) == pick_columns(row, read) by {
                                    assert(evaluate_each(expressions, row) =~= pick_columns(
                                        row,
                                        read,
                                    ));
                                }
                                assert(picked.rows() =~= batch.rows().map_values(
                                    evaluate_all(expressions),
                                ));
                            }
                            Ok(picked)
                        },
                        Err(_) => Err(create_error("a batch does not have the columns to pick")),
                    }
                };
            assert(has_type_of(function, no_function));
            function
        };
    proof {
        batches_have_the_types(chain, types);
    }
    let picked = chain.project(builder);
    proof {
        mapped_rows_are_projected(picked, chain, builder, types, expressions, result_types);
    }
    picked
}

} // verus!
