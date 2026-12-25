//! What window functions return: `function OVER (PARTITION BY .. ORDER BY ..)`.

use crate::sql::aggregate::{AggregateFunction, can_return, evaluate_group_key};
use crate::sql::expression::{Expression, evaluate};
use crate::sql::float::{float_quotient, nearest_float};
use crate::sql::order::{SortKey, comes_before, sort};
use crate::sql::value::{PossibleRows, Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// A function with a value for each row, computed from the rows of its partition.
pub enum WindowFunction {
    /// `row_number()`
    RowNumber,
    /// `rank()`: rows that tie have the number of the first of them.
    Rank,
    /// `dense_rank()`: like [`Rank`](Self::Rank), without a gap after rows that tie.
    DenseRank,
    /// `percent_rank()`
    PercentRank,
    /// `lag(argument, offset)`
    Lag { argument: Expression, offset: Value },
    /// `lead(argument, offset)`
    Lead { argument: Expression, offset: Value },
    /// An aggregate function over the rows up to this one.
    Running {
        function: AggregateFunction,
        /// Whether the rows after this one that tie with it are included. They are unless the
        /// query says `ROWS`.
        includes_ties: bool,
    },
}

/// `SELECT *, functions OVER (PARTITION BY partition_by ORDER BY order_by)`: which outputs are
/// right.
///
/// Rows that tie can be in any order. But it is the same one for all of the functions, so if one
/// row has a smaller `row_number()` than another, then `lag` has not seen the other one either.
pub open spec fn window(
    input: Rows,
    partition_by: Seq<Expression>,
    order_by: Seq<SortKey>,
    functions: Seq<WindowFunction>,
) -> PossibleRows {
    |output: Rows|
        exists|rows: Seq<Row>, results: Seq<Row>|
            {
                &&& #[trigger] sort(input, order_by)(rows)
                &&& #[trigger] are_right_window_results(
                    results,
                    rows,
                    partition_by,
                    order_by,
                    functions,
                )
                &&& output == Seq::new(rows.len(), |i: int| rows[i] + results[i]).to_multiset()
            }
}

/// Whether `results` has a right value of each function for every one of `rows`, which are in the
/// order of the window.
pub open spec fn are_right_window_results(
    results: Seq<Row>,
    rows: Seq<Row>,
    partition_by: Seq<Expression>,
    order_by: Seq<SortKey>,
    functions: Seq<WindowFunction>,
) -> bool {
    &&& results.len() == rows.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> {
            &&& (#[trigger] results[i]).len() == functions.len()
            &&& forall|j: int|
                0 <= j < functions.len() ==> can_return_for_row(
                    #[trigger] functions[j],
                    select_partition(rows, partition_by, rows[i]),
                    // As many rows of the partition as there are before this one.
                    select_partition(rows.take(i), partition_by, rows[i]).len() as int,
                    order_by,
                    results[i][j],
                )
        }
}

/// The rows with the same partition key as `row`, still in their order.
pub open spec fn select_partition(
    rows: Seq<Row>,
    partition_by: Seq<Expression>,
    row: Row,
) -> Seq<Row> {
    let key = evaluate_group_key(partition_by, row);
    rows.filter(|other: Row| evaluate_group_key(partition_by, other) == key)
}

/// Whether `value` is a right value of `function` for row `i` of `partition`.
pub open spec fn can_return_for_row(
    function: WindowFunction,
    partition: Seq<Row>,
    i: int,
    order_by: Seq<SortKey>,
    value: Value,
) -> bool {
    match function {
        WindowFunction::RowNumber => value == Value::Integer(i + 1),
        WindowFunction::Rank => value == Value::Integer(find_rank(partition, i, order_by)),
        WindowFunction::DenseRank => value == Value::Integer(
            find_dense_rank(partition, i, order_by),
        ),
        WindowFunction::PercentRank => value == Value::Float(
            if partition.len() == 1 {
                0.0f64
            } else {
                float_quotient(
                    nearest_float(find_rank(partition, i, order_by) - 1),
                    nearest_float(partition.len() - 1),
                )
            },
        ),
        WindowFunction::Lag { argument, offset } => value == evaluate_at(
            argument,
            partition,
            i - offset->Integer_0,
        ),
        WindowFunction::Lead { argument, offset } => value == evaluate_at(
            argument,
            partition,
            i + offset->Integer_0,
        ),
        WindowFunction::Running { function, includes_ties } => {
            let rows = if includes_ties {
                partition.filter(|other: Row| !comes_before(order_by, partition[i], other))
            } else {
                partition.take(i + 1)
            };
            can_return(function, rows.to_multiset(), value)
        },
    }
}

/// One more than the number of rows that have to come before row `i`.
pub open spec fn find_rank(partition: Seq<Row>, i: int, order_by: Seq<SortKey>) -> int {
    find_rows_before(partition, i, order_by).len() as int + 1
}

/// The same, but rows that tie with each other count as one.
pub open spec fn find_dense_rank(partition: Seq<Row>, i: int, order_by: Seq<SortKey>) -> int {
    let sort_values = |row: Row| order_by.map_values(|key: SortKey| evaluate(key.expression, row));
    find_rows_before(partition, i, order_by).map_values(sort_values).to_set().len() as int + 1
}

pub open spec fn find_rows_before(partition: Seq<Row>, i: int, order_by: Seq<SortKey>) -> Seq<
    Row,
> {
    partition.filter(|other: Row| comes_before(order_by, other, partition[i]))
}

/// The value of `argument` on row `i`, or NULL if the partition does not have that many rows.
pub open spec fn evaluate_at(argument: Expression, partition: Seq<Row>, i: int) -> Value {
    if 0 <= i < partition.len() {
        evaluate(argument, partition[i])
    } else {
        Value::Null
    }
}

} // verus!
