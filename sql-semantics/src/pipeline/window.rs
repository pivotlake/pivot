//! What dispatch promises about window functions.

#[cfg(verus_only)]
use crate::pipeline::batch_chain::BatchOrder;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::{has_order, is_float, is_integer};
#[cfg(verus_only)]
use crate::pipeline::group_by::values::{sum_of_column, sums_have_room};
#[cfg(verus_only)]
use crate::pipeline::sort::{can_be_sorted, sort_key};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{PossibleRows, Row, Rows, Value};
#[cfg(verus_only)]
use crate::sql::window;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::{OrderBy, RecordBatchOperatorSpec};
use dispatch::{WindowFunction, WindowRowLimit, WindowSpec};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExWindowFunction(WindowFunction);

/// Only keeps the rows for which one of the functions is at most `limit`.
#[verifier::external_type_specification]
pub struct ExWindowRowLimit(WindowRowLimit);

#[verifier::external_type_specification]
pub struct ExWindowSpec(WindowSpec);

/// Whether dispatch has `function` for columns of these types.
pub open spec fn can_be_computed(function: WindowFunction, types: Seq<Type>) -> bool {
    match function {
        WindowFunction::RowNumber
        | WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::PercentRank => true,
        WindowFunction::Lag { column, .. } | WindowFunction::Lead { column, .. } => column
            < types.len(),
        WindowFunction::RunningSum { column, .. } => column < types.len() && {
            let column_type = types[column as int];
            is_integer(column_type) || is_float(column_type) || column_type is Decimal
        },
    }
}

/// The function that `function` computes over columns of these types.
pub open spec fn meaning_of(
    function: WindowFunction,
    types: Seq<Type>,
) -> window::WindowFunction {
    match function {
        WindowFunction::RowNumber => window::WindowFunction::RowNumber,
        WindowFunction::Rank => window::WindowFunction::Rank,
        WindowFunction::DenseRank => window::WindowFunction::DenseRank,
        WindowFunction::PercentRank => window::WindowFunction::PercentRank,
        WindowFunction::Lag { column, offset } => window::WindowFunction::Lag {
            argument: Expression::Column(column as int),
            offset: Value::Integer(offset as int),
        },
        WindowFunction::Lead { column, offset } => window::WindowFunction::Lead {
            argument: Expression::Column(column as int),
            offset: Value::Integer(offset as int),
        },
        WindowFunction::RunningSum { column, through_tie_group } => {
            window::WindowFunction::Running {
                function: sum_of_column(column as int, types),
                includes_ties: through_tie_group,
            }
        },
    }
}

/// The type of the column that `function` adds.
pub open spec fn result_type(function: WindowFunction, types: Seq<Type>) -> Type {
    match function {
        WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => Type::Int64,
        WindowFunction::PercentRank => Type::Float64,
        WindowFunction::Lag { column, .. } | WindowFunction::Lead { column, .. } => {
            types[column as int]
        },
        WindowFunction::RunningSum { column, .. } => match types[column as int] {
            Type::Float32 | Type::Float64 => Type::Float64,
            Type::Decimal { scale, .. } => Type::Decimal { precision: 38, scale },
            _ => Type::Int128,
        },
    }
}

/// Whether the results of `function` start at one in each partition and never go down.
pub open spec fn counts_up(function: WindowFunction) -> bool {
    function is RowNumber || function is Rank || function is DenseRank
}

/// Whether `function` has a result that depends on rows for which `limited` is larger. Dispatch
/// drops them before it computes the functions, if there is a limit on `limited`.
pub open spec fn needs_later_rows(function: WindowFunction, limited: WindowFunction) -> bool {
    match function {
        WindowFunction::PercentRank | WindowFunction::Lead { .. } => true,
        WindowFunction::RunningSum { through_tie_group, .. } => through_tie_group
            && limited is RowNumber,
        _ => false,
    }
}

/// Whether dispatch can compute the window of `spec` over what `chain` sends, whose columns have
/// `types`.
pub open spec fn can_compute_window(
    chain: RecordBatchOperatorSpec,
    types: Seq<Type>,
    spec: WindowSpec,
) -> bool {
    let functions = spec.functions@;
    &&& sends_types(chain, types)
    &&& !types.contains(Type::Variant)
    &&& forall|i: int|
        0 <= i < spec.partition_by.len() ==> #[trigger] spec.partition_by[i] < types.len()
            && has_order(types[spec.partition_by[i] as int])
    &&& spec.order_by.len() > 0 ==> can_be_sorted(types, spec.order_by@)
    &&& functions.len() > 0
    &&& forall|i: int|
        0 <= i < functions.len() ==> can_be_computed(#[trigger] functions[i], types)
    &&& forall|taken: Seq<Seq<RecordBatch>>, i: int|
        #![trigger chain.can_send(taken, false), functions[i]]
        taken.len() == chain.worker_count() && chain.can_send(taken, false) && 0 <= i
            < functions.len() ==> (functions[i] matches WindowFunction::RunningSum { column, .. }
            ==> sums_have_room(rows_of_workers(taken), column as int, types[column as int], true))
    &&& spec.row_limit matches Some(row_limit) ==> {
        &&& row_limit.limit > 0
        &&& row_limit.function_index < functions.len()
        &&& counts_up(functions[row_limit.function_index as int])
        &&& forall|i: int|
            0 <= i < functions.len() ==> !needs_later_rows(
                #[trigger] functions[i],
                functions[row_limit.function_index as int],
            )
    }
}

/// Which rows are right for an input of `rows`, before the row limit leaves some out.
pub open spec fn compute_window(rows: Rows, types: Seq<Type>, spec: WindowSpec) -> PossibleRows {
    window::window(
        rows,
        read_columns(spec.partition_by@),
        spec.order_by@.map_values(|column: OrderBy| sort_key(column)),
        spec.functions@.map_values(|function: WindowFunction| meaning_of(function, types)),
    )
}

/// Whether `results` are right for an input of `rows`, whose columns have `types`.
pub open spec fn are_window_results(
    results: Rows,
    rows: Rows,
    types: Seq<Type>,
    spec: WindowSpec,
) -> bool {
    exists|all: Rows|
        {
            &&& #[trigger] compute_window(rows, types, spec)(all)
            &&& results == match spec.row_limit {
                None => all,
                Some(row_limit) => all.filter(
                    |row: Row| is_within_limit(row, types.len() as int, row_limit),
                ),
            }
        }
}

pub open spec fn is_within_limit(row: Row, column_count: int, row_limit: WindowRowLimit) -> bool {
    row[column_count + row_limit.function_index] matches Value::Integer(value) && value
        <= row_limit.limit
}

/// Sends each row with a new column for every function, from any worker and in any order. It
/// takes all batches before it sends one.
pub assume_specification[ RecordBatchOperatorSpec::window ](
    chain: RecordBatchOperatorSpec,
    spec: WindowSpec,
) -> (results: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger] can_compute_window(chain, types, spec),
    ensures
        results.worker_count() == chain.worker_count(),
        !results.is_in_order(),
        forall|types: Seq<Type>| #[trigger]
            can_compute_window(chain, types, spec) ==> {
                &&& sends_types(
                    results,
                    types + spec.functions@.map_values(
                        |function: WindowFunction| result_type(function, types),
                    ),
                )
                &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                    results.can_send(sent, is_finished) ==> {
                        &&& sent.len() == chain.worker_count()
                        &&& {
                            ||| !is_finished && rows_of_workers(sent).len() == 0
                            ||| exists|taken: Seq<Seq<RecordBatch>>, all: Rows|
                                {
                                    &&& taken.len() == chain.worker_count()
                                    &&& #[trigger] chain.can_send(taken, true)
                                    &&& #[trigger] are_window_results(
                                        all,
                                        rows_of_workers(taken),
                                        types,
                                        spec,
                                    )
                                    &&& rows_of_workers(sent).subset_of(all)
                                    &&& is_finished ==> rows_of_workers(sent) == all
                                }
                        }
                    }
            },
;

} // verus!
