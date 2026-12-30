//! Facts about the rows of a window that has `rank()` as its only function.

use dispatch::WindowRowLimit;
use sql_semantics::pipeline::window::is_within_limit;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::order::{SortKey, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use sql_semantics::sql::window::{
    WindowFunction, are_right_window_results, can_return_for_row, select_partition, window,
};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn rank_only() -> Seq<WindowFunction> {
    seq![WindowFunction::Rank]
}

/// Each row of the window is a row of the input, which has `width` columns, with its rank after
/// them.
pub proof fn ranked_rows_end_with_a_rank(
    input: Rows,
    partition_by: Seq<Expression>,
    order_by: Seq<SortKey>,
    ranked: Rows,
    width: int,
)
    requires
        window(input, partition_by, order_by, rank_only())(ranked),
        forall|row: Row| #[trigger] input.count(row) > 0 ==> row.len() == width,
    ensures
        forall|row: Row| #[trigger]
            ranked.count(row) > 0 ==> row.len() == width + 1 && row[width] is Integer,
{
    let (rows, results) = choose|rows: Seq<Row>, results: Seq<Row>|
        {
            &&& #[trigger] sort(input, order_by)(rows)
            &&& #[trigger] are_right_window_results(
                results,
                rows,
                partition_by,
                order_by,
                rank_only(),
            )
            &&& ranked == Seq::new(rows.len(), |i: int| rows[i] + results[i]).to_multiset()
        };
    let with_ranks = Seq::new(rows.len(), |i: int| rows[i] + results[i]);
    assert forall|row: Row| #[trigger] ranked.count(row) > 0 implies row.len() == width + 1
        && row[width] is Integer by {
        assert(with_ranks.contains(row));
        let i = with_ranks.index_of(row);
        assert(row == rows[i] + results[i]);
        assert(rows.contains(rows[i]));
        assert(input.count(rows[i]) > 0);
        assert(results[i].len() == 1);
        assert(rank_only()[0] == WindowFunction::Rank);
        assert(can_return_for_row(
            rank_only()[0],
            select_partition(rows, partition_by, rows[i]),
            select_partition(rows.take(i), partition_by, rows[i]).len() as int,
            order_by,
            results[i][0],
        ));
    }
}

/// `column <= limit`.
pub open spec fn is_at_most(column: int, limit: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(column)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(limit)),
        },
    ]
}

/// The rows that a window keeps for a limit on the rank are those that pass `rank <= limit`.
pub proof fn rows_within_the_limit_pass(
    ranked: Rows,
    width: int,
    row_limit: WindowRowLimit,
    keeps: spec_fn(Row) -> bool,
)
    requires
        forall|row: Row| #[trigger]
            ranked.count(row) > 0 ==> row.len() == width + 1 && row[width] is Integer,
        0 <= width,
        row_limit.function_index == 0,
        forall|row: Row| #[trigger] keeps(row) == is_within_limit(row, width, row_limit),
    ensures
        ranked.filter(keeps) == filter(
            ranked,
            is_at_most(width, Value::Integer(row_limit.limit as int)),
        ),
{
    reveal_with_fuel(evaluate, 2);
    let limit = Value::Integer(row_limit.limit as int);
    let conditions = is_at_most(width, limit);
    assert forall|row: Row| #[trigger] ranked.count(row) > 0 implies keeps(row) == passes_all(
        conditions,
        row,
    ) by {
        assert(evaluate(conditions[0], row) == compare(row[width], CompareType::LessEqual, limit));
        if passes_all(conditions, row) {
            assert(evaluate(conditions[0], row) == Value::Boolean(true));
        }
    }
    assert(ranked.filter(keeps) =~= ranked.filter(|row: Row| passes_all(conditions, row)));
}

} // verus!
