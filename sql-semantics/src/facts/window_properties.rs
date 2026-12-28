//! Facts that must hold if the definitions of window functions are right.

use crate::facts::aggregated_values::sum_adds_a_row;
use crate::sql::aggregate::AggregateFunction;
use crate::sql::expression::{Expression, evaluate};
use crate::sql::order::{SortKey, comes_before};
use crate::sql::value::{Row, Value};
use crate::sql::window::{
    WindowFunction, can_return_for_row, find_dense_rank, find_rank, find_rows_before,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::set::group_set_lemmas,
};

/// A window over the first column.
spec fn order_by_first_column() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: false,
        },
    ]
}

/// `1, 1, 2`
spec fn create_rows_with_a_tie() -> Seq<Row> {
    seq![seq![Value::Integer(1)], seq![Value::Integer(1)], seq![Value::Integer(2)]]
}

proof fn integers_come_in_order(first: int, second: int)
    ensures
        comes_before(
            order_by_first_column(),
            seq![Value::Integer(first)],
            seq![Value::Integer(second)],
        ) == (first < second),
{
    let keys = order_by_first_column();
    let (row, other) = (seq![Value::Integer(first)], seq![Value::Integer(second)]);
    reveal_with_fuel(comes_before, 2);
    assert(evaluate(keys[0].expression, row) == Value::Integer(first));
    assert(evaluate(keys[0].expression, other) == Value::Integer(second));
}

/// The ranks of `1, 1, 2` are 1, 1 and 3, and the dense ranks are 1, 1 and 2.
proof fn only_ranks_have_a_gap_after_a_tie()
    ensures
        ({
            let (rows, keys) = (create_rows_with_a_tie(), order_by_first_column());
            &&& find_rank(rows, 0, keys) == 1 && find_dense_rank(rows, 0, keys) == 1
            &&& find_rank(rows, 1, keys) == 1 && find_dense_rank(rows, 1, keys) == 1
            &&& find_rank(rows, 2, keys) == 3 && find_dense_rank(rows, 2, keys) == 2
        }),
{
    let (rows, keys) = (create_rows_with_a_tie(), order_by_first_column());
    let sort_values = |row: Row| keys.map_values(|key: SortKey| evaluate(key.expression, row));
    integers_come_in_order(1, 1);
    integers_come_in_order(1, 2);
    integers_come_in_order(2, 1);
    integers_come_in_order(2, 2);
    assert forall|i: int| 0 <= i < 3 implies #[trigger] find_rows_before(rows, i, keys) =~= if i
        == 2 {
        rows.take(2)
    } else {
        seq![]
    } by {
        assert(rows =~= seq![].push(rows[0]).push(rows[1]).push(rows[2]));
        reveal_with_fuel(Seq::filter, 4);
        assert(rows.drop_last() =~= rows.take(2));
        assert(rows.take(2).drop_last() =~= rows.take(1));
        assert(rows.take(1).drop_last() =~= seq![]);
    }
    let values = rows.take(2).map_values(sort_values);
    let value = sort_values(rows[0]);
    assert(values[0] == value && values[1] == value);
    assert(values.to_set() =~= set![value]);
    assert(Seq::<Row>::empty().map_values(sort_values).to_set() =~= set![]);
}

/// `sum(column) OVER (ORDER BY column)` includes the other row that ties, and with `ROWS` it
/// does not.
proof fn a_running_sum_can_include_ties()
    ensures
        ({
            let (rows, keys) = (create_rows_with_a_tie(), order_by_first_column());
            let function = AggregateFunction::Sum(Expression::Column(0));
            let to_row = WindowFunction::Running { function, includes_ties: false };
            let with_ties = WindowFunction::Running { function, includes_ties: true };
            &&& can_return_for_row(to_row, rows, 0, keys, Value::Integer(1))
            &&& can_return_for_row(with_ties, rows, 0, keys, Value::Integer(2))
        }),
{
    let (rows, keys) = (create_rows_with_a_tie(), order_by_first_column());
    let column = Expression::Column(0);
    integers_come_in_order(1, 1);
    integers_come_in_order(1, 2);
    let (row, nothing) = (rows[0], Multiset::<Row>::empty());
    let is_included = |other: Row| !comes_before(keys, rows[0], other);
    assert(rows.filter(is_included) =~= rows.take(2)) by {
        reveal_with_fuel(Seq::filter, 4);
        assert(rows.drop_last() =~= rows.take(2));
        assert(rows.take(2).drop_last() =~= rows.take(1));
        assert(rows.take(1).drop_last() =~= seq![]);
        assert(rows.take(2) =~= seq![].push(rows[0]).push(rows[1]));
    }
    assert(rows.take(1) =~= Seq::empty().push(row));
    assert(rows.take(2) =~= Seq::empty().push(row).push(row));
    assert(rows.take(1).to_multiset() =~= nothing.insert(row));
    assert(rows.take(2).to_multiset() =~= nothing.insert(row).insert(row));
    sum_adds_a_row(column, nothing, row);
    sum_adds_a_row(column, nothing.insert(row), row);
    assert(evaluate(column, row) == Value::Integer(1));
    assert(rows.take(1).to_multiset().count(row) > 0);
    assert(rows.take(2).to_multiset().count(row) > 0);
}

} // verus!
