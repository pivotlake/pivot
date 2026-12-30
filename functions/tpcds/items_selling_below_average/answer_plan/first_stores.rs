//! Why the answer can be taken from the stores without a name.
//!
//! The answer is in the order of the names of the stores, and a name that is NULL comes before
//! all others. So if the stores without a name have as many rows as the query returns, no row of
//! another store is in the answer, and the sales of the other stores do not have to be read.

use super::column_values::{all_are_wide, all_have, projected_are_wide};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::kit_lost_rows::has_all_but;
use super::lost_by_column::is_lost_at;
use super::plan_parts::{c, order_of_answer, revenues_of_items, shown_columns};
use super::revenues_of_stores::{
    Read, has_values_of_tables, is_number_or_null, is_text_or_null, no_store_shows_nothing,
    shown_have_names, shown_lose_other_stores, shown_of_plan, shown_of_plan_have_values_to_sort,
    shown_of_stores, sold_in_stores,
};
use super::plan_parts::low_revenues_of;
use sql_semantics::facts::sorted_rows::{
    can_be_compared, can_be_ordered, have_comparable_keys, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, passes_all, union_all};
use sql_semantics::sql::order::{comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the name of a store is NULL.
pub open spec fn has_no_name() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(1)))]
}

/// The columns of a store.
pub open spec fn two_columns() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// The columns of a row to sort.
pub open spec fn eight_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(7)]
}

/// The rows to sort of the stores without a name.
pub open spec fn first_shown(read: Read, stores: Rows) -> Rows {
    shown_of_stores(read, filter(stores, has_no_name()))
}

/// The stores that the plan is run for again: all of them if the stores without a name have
/// fewer than `least` rows, and else none.
pub open spec fn stores_to_run_again(read: Read, stores: Rows, least: int) -> Rows {
    rows_through_gate(
        stores,
        two_columns(),
        gate_for(first_shown(read, stores), least, false),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(read: Read, stores: Rows, least: int) -> Rows {
    union_all(
        rows_through_gate(
            first_shown(read, stores),
            eight_columns(),
            gate_for(first_shown(read, stores), least, true),
        ),
        shown_of_stores(read, stores_to_run_again(read, stores, least)),
    )
}

/// True for NULL.
spec fn is_missing() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null
}

/// True for every value.
spec fn is_any() -> spec_fn(Value) -> bool {
    |value: Value| true
}

/// The rows of the plan can be put in the order of the answer.
proof fn shown_can_be_ordered(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
    ensures
        can_be_ordered(shown_of_plan(read, stores), order_of_answer()),
{
    let keys = order_of_answer();
    let shown = shown_of_plan(read, stores);
    shown_of_plan_have_values_to_sort(read, stores);
    assert forall|row: Row, other: Row|
        #![trigger shown.count(row), shown.count(other)]
        shown.count(row) > 0 && shown.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert(is_text_or_null()(row[0]) && is_text_or_null()(other[0]));
        assert(is_text_or_null()(row[1]) && is_text_or_null()(other[1]));
        assert(is_number_or_null()(row[6]) && is_number_or_null()(other[6]));
        assert(is_number_or_null()(row[7]) && is_number_or_null()(other[7]));
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3);
        }
    }
}

/// The first rows of the stores without a name are the first of the plan, if there are enough.
proof fn first_shown_are_enough(
    read: Read,
    stores: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_values_of_tables(read, stores),
        0 <= row_count,
        0 <= skipped,
        first_shown(read, stores).len() >= row_count + skipped,
        limit(
            sort(first_shown(read, stores), order_of_answer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(shown_of_plan(read, stores), order_of_answer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let keys = order_of_answer();
    let nameless = filter(stores, has_no_name());
    let found = first_shown(read, stores);
    let all = shown_of_plan(read, stores);
    assert forall|row: Row| #[trigger] stores.count(row) > 0 implies passes_all(
        has_no_name(),
        row,
    ) == is_missing()(row[1]) by {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(has_no_name()[0], row) == Value::Boolean(row[1] == Value::Null));
    }
    assert(has_all_but(nameless, stores, is_lost_at(1, is_missing())));
    assert(all_have(nameless, 1, is_missing()));
    shown_lose_other_stores(read, nameless, stores, is_missing());
    let sold = sold_in_stores(read, nameless);
    shown_have_names(
        read.items,
        nameless,
        low_revenues_of(sold, sold, read.factor),
        is_missing(),
    );
    shown_can_be_ordered(read, stores);
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(is_lost_at(0, is_missing())(row));
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                assert(is_missing()(other[0]));
                assert(evaluate(keys[0].expression, other) == other[0]);
                assert(evaluate(keys[0].expression, row) == row[0]);
                assert(comes_before(keys, other, row));
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

/// The first of the rows that the chain sorts are the first of the plan.
pub proof fn sorted_rows_give_the_answer(
    read: Read,
    stores: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_values_of_tables(read, stores),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(read, stores, row_count + skipped), order_of_answer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(shown_of_plan(read, stores), order_of_answer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let found = first_shown(read, stores);
    let all = shown_of_plan(read, stores);
    let again = stores_to_run_again(read, stores, least);
    let sorted = rows_to_sort(read, stores, least);
    one_gate_is_open(found, least, true);
    one_gate_is_open(found, least, false);
    if found.len() >= least {
        let nameless = filter(stores, has_no_name());
        let sold = sold_in_stores(read, nameless);
        let low = low_revenues_of(sold, sold, read.factor);
        projected_are_wide(
            revenues_of_items(
                read.items,
                super::revenues_of_stores::low_with_store(nameless, low),
            ),
            shown_columns(),
        );
        open_gate_lets_rows_through(found, eight_columns());
        closed_gate_lets_no_row_through(stores, two_columns());
        assert(again == Multiset::<Row>::empty());
        no_store_shows_nothing(read);
        assert(sorted =~= found);
        first_shown_are_enough(read, stores, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, eight_columns());
        open_gate_lets_rows_through(stores, two_columns());
        assert(again == stores);
        assert(has_all_but(stores, stores, is_lost_at(1, is_any())));
        shown_lose_other_stores(read, stores, stores, is_any());
        let shown = shown_of_stores(read, stores);
        assert forall|row: Row| #[trigger] shown.count(row) == all.count(row) by {
            assert(shown.count(row) <= all.count(row));
            assert(!is_lost_at(0, is_any())(row));
        }
        assert(shown =~= all);
        assert(sorted =~= all);
    }
}

} // verus!
