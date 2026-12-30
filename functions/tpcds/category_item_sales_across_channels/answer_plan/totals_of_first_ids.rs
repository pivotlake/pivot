//! The totals that are found for the items with the first ids, and why the first of the rows
//! that the chain sorts are the first of the plan's rows. The plan groups by the id of the
//! item in each table of sales and then over the three tables, so leaving items out loses only
//! the totals of their ids: the total of an id that is kept is made from all sales of its
//! items.

use super::column_values::{
    aggregated_have, all_are_wide, all_have, joined_have, projected_are_wide, projected_have,
    united_have,
};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, has_mark_of_gate, open_gate_lets_rows_through,
    rows_through_gate, with_mark,
};
use super::first_rows::found_rows_are_enough;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::later_ids::{
    gate_up_to, ids_are_up_to_bound, is_text_or_null, is_up_to, is_within, one_gate_up_to_is_open,
    rows_up_to, rows_up_to_have_all_but,
};
use super::lost_by_column::{
    aggregated_lose, is_lost_at, joined_lose, projected_lose, united_lose,
};
use super::plan_parts::{
    by_id, first_two, id_and_price, is_item_of_sale, only_first, sales_with_ids, sum_of_prices,
    sums_of_channel, totals_of,
};
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The same items for each of the three tables of sales.
pub open spec fn thrice(items: Rows) -> Seq<Rows> {
    seq![items, items, items]
}

/// The items that the plan runs for again if too few rows were found: all of them then, and
/// else none.
pub open spec fn items_to_read_again(items: Rows, sales: Seq<Rows>, bound: Seq<u8>, least: int) -> Rows {
    let found = totals_of(thrice(rows_up_to(items, 0, bound)), sales);
    rows_through_gate(items, first_two(), gate_up_to(found, bound, least, false))
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(items: Rows, sales: Seq<Rows>, bound: Seq<u8>, least: int) -> Rows {
    let found = totals_of(thrice(rows_up_to(items, 0, bound)), sales);
    let again = items_to_read_again(items, sales, bound, least);
    union_all(
        rows_through_gate(found, first_two(), gate_up_to(found, bound, least, true)),
        rows_through_gate(
            totals_of(thrice(again), sales),
            first_two(),
            gate_up_to(found, bound, least, false),
        ),
    )
}

/// The sums of the three tables together, before they are added up.
pub open spec fn sums_of_all(items: Rows, sales: Seq<Rows>) -> Rows {
    union_all(
        union_all(sums_of_channel(items, sales[0]), sums_of_channel(items, sales[1])),
        sums_of_channel(items, sales[2]),
    )
}

/// The totals have two columns.
pub proof fn totals_have_two_columns(items: Rows, sales: Seq<Rows>)
    ensures
        all_are_wide(totals_of(thrice(items), sales), 2),
{
    projected_are_wide(
        aggregate(sums_of_all(items, sales), only_first(), sum_of_prices()),
        first_two(),
    );
}

/// The items that pass a filter still have two columns, and so have those that went through a
/// gate.
pub proof fn fewer_items_are_wide(items: Rows, bound: Seq<u8>, gate: Rows)
    requires
        all_are_wide(items, 2),
    ensures
        all_are_wide(rows_up_to(items, 0, bound), 2),
        all_are_wide(rows_through_gate(items, first_two(), gate), 2),
{
    assert forall|row: Row| #[trigger] rows_up_to(items, 0, bound).count(row) > 0 implies row.len()
        == 2 by {
        assert(items.count(row) > 0);
    }
    projected_are_wide(
        filter(product(project(items, with_mark(first_two())), gate), has_mark_of_gate(2)),
        first_two(),
    );
}

/// What is true of the id of every item is true of the id of every sum of one table of sales.
proof fn sums_have(items: Rows, sales: Rows, is_good: spec_fn(Value) -> bool)
    requires
        all_have(items, 0, is_good),
    ensures
        all_have(sales_with_ids(items, sales), 0, is_good),
        all_have(sums_of_channel(items, sales), 0, is_good),
{
    joined_have(items, sales, is_item_of_sale(), 0, is_good);
    projected_have(
        filter(product(items, sales), is_item_of_sale()),
        id_and_price(),
        0,
        0,
        is_good,
    );
    let with_ids = sales_with_ids(items, sales);
    aggregated_have(with_ids, only_first(), sum_of_prices(), 0, 0, is_good);
    let sums = aggregate(with_ids, only_first(), sum_of_prices());
    projected_have(sums, first_two(), 0, 0, is_good);
    projected_have(project(sums, first_two()), first_two(), 0, 0, is_good);
    projected_have(project(project(sums, first_two()), first_two()), first_two(), 0, 0, is_good);
}

/// What is true of the id of every item is true of the id of every total.
pub proof fn totals_have(items: Rows, sales: Seq<Rows>, is_good: spec_fn(Value) -> bool)
    requires
        all_have(items, 0, is_good),
    ensures
        all_have(sums_of_all(items, sales), 0, is_good),
        all_have(totals_of(thrice(items), sales), 0, is_good),
{
    sums_have(items, sales[0], is_good);
    sums_have(items, sales[1], is_good);
    sums_have(items, sales[2], is_good);
    united_have(
        sums_of_channel(items, sales[0]),
        sums_of_channel(items, sales[1]),
        0,
        is_good,
    );
    united_have(
        union_all(sums_of_channel(items, sales[0]), sums_of_channel(items, sales[1])),
        sums_of_channel(items, sales[2]),
        0,
        is_good,
    );
    let all = sums_of_all(items, sales);
    aggregated_have(all, only_first(), sum_of_prices(), 0, 0, is_good);
    projected_have(aggregate(all, only_first(), sum_of_prices()), first_two(), 0, 0, is_good);
}

/// A sale with the id of an item that is left out has an id that is not kept.
proof fn sale_of_lost_item_has_lost_id(item: Row, sale: Row, is_kept: spec_fn(Value) -> bool)
    requires
        item.len() == 2,
        is_lost_at(0, is_kept)(item),
    ensures
        is_lost_at(0, is_kept)(evaluate_each(id_and_price(), item + sale)),
{
    let pair = item + sale;
    assert(pair[0] == item[0]);
    assert(evaluate_each(id_and_price(), pair)[0] == evaluate(id_and_price()[0], pair));
}

/// Leaving out items whose id is not kept leaves out only sums of such ids.
proof fn sums_lose_other_ids(kept: Rows, all: Rows, sales: Rows, is_kept: spec_fn(Value) -> bool)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        all_have(kept, 0, is_kept),
        all_are_wide(all, 2),
    ensures
        has_all_but(
            sums_of_channel(kept, sales),
            sums_of_channel(all, sales),
            is_lost_at(0, is_kept),
        ),
{
    let is_lost = is_lost_at(0, is_kept);
    assert(has_all_but(sales, sales, is_never_lost()));
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), sales.count(other)]
        all.count(row) > 0 && sales.count(other) > 0 && (is_lost(row) || is_never_lost()(other))
            && passes_all(is_item_of_sale(), row + other) implies is_lost(
        evaluate_each(id_and_price(), row + other),
    ) by {
        sale_of_lost_item_has_lost_id(row, other, is_kept);
    }
    joined_lose(
        (kept, all, is_lost),
        (sales, sales, is_never_lost()),
        is_item_of_sale(),
        id_and_price(),
        is_lost,
    );
    sums_have(kept, sales, is_kept);
    aggregated_lose(
        sales_with_ids(kept, sales),
        sales_with_ids(all, sales),
        only_first(),
        sum_of_prices(),
        0,
        0,
        is_kept,
    );
    let kept_sums = aggregate(sales_with_ids(kept, sales), only_first(), sum_of_prices());
    let all_sums = aggregate(sales_with_ids(all, sales), only_first(), sum_of_prices());
    projected_lose(kept_sums, all_sums, first_two(), 0, 0, is_kept);
    projected_lose(
        project(kept_sums, first_two()),
        project(all_sums, first_two()),
        first_two(),
        0,
        0,
        is_kept,
    );
    projected_lose(
        project(project(kept_sums, first_two()), first_two()),
        project(project(all_sums, first_two()), first_two()),
        first_two(),
        0,
        0,
        is_kept,
    );
}

/// Leaving out items whose id is not kept leaves out only totals of such ids.
proof fn totals_lose_other_ids(
    kept: Rows,
    all: Rows,
    sales: Seq<Rows>,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        all_have(kept, 0, is_kept),
        all_are_wide(all, 2),
    ensures
        has_all_but(
            totals_of(thrice(kept), sales),
            totals_of(thrice(all), sales),
            is_lost_at(0, is_kept),
        ),
{
    let is_lost = is_lost_at(0, is_kept);
    sums_lose_other_ids(kept, all, sales[0], is_kept);
    sums_lose_other_ids(kept, all, sales[1], is_kept);
    sums_lose_other_ids(kept, all, sales[2], is_kept);
    united_lose(
        sums_of_channel(kept, sales[0]),
        sums_of_channel(all, sales[0]),
        sums_of_channel(kept, sales[1]),
        sums_of_channel(all, sales[1]),
        is_lost,
    );
    united_lose(
        union_all(sums_of_channel(kept, sales[0]), sums_of_channel(kept, sales[1])),
        union_all(sums_of_channel(all, sales[0]), sums_of_channel(all, sales[1])),
        sums_of_channel(kept, sales[2]),
        sums_of_channel(all, sales[2]),
        is_lost,
    );
    totals_have(kept, sales, is_kept);
    let kept_sums = sums_of_all(kept, sales);
    let all_sums = sums_of_all(all, sales);
    aggregated_lose(kept_sums, all_sums, only_first(), sum_of_prices(), 0, 0, is_kept);
    projected_lose(
        aggregate(kept_sums, only_first(), sum_of_prices()),
        aggregate(all_sums, only_first(), sum_of_prices()),
        first_two(),
        0,
        0,
        is_kept,
    );
}

/// Rows whose first column is a text or NULL can be put in the order of that column.
proof fn rows_with_text_ids_can_be_ordered(rows: Rows)
    requires
        all_have(rows, 0, is_text_or_null()),
    ensures
        can_be_ordered(rows, by_id()),
{
    let keys = by_id();
    assert forall|row: Row, other: Row|
        #![trigger rows.count(row), rows.count(other)]
        rows.count(row) > 0 && rows.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(evaluate(keys[0].expression, row) == row[0]);
            assert(evaluate(keys[0].expression, other) == other[0]);
        }
    }
}

/// The first of the rows that the chain sorts are the first of the totals of all items.
pub proof fn sorted_rows_give_the_answer(
    items: Rows,
    sales: Seq<Rows>,
    bound: Seq<u8>,
    row_count: int,
    skipped: int,
    output: Seq<Row>,
)
    requires
        all_have(items, 0, is_text_or_null()),
        all_are_wide(items, 2),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(items, sales, bound, row_count + skipped), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(totals_of(thrice(items), sales), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let first = rows_up_to(items, 0, bound);
    let found = totals_of(thrice(first), sales);
    let all = totals_of(thrice(items), sales);
    let again = items_to_read_again(items, sales, bound, least);
    let found_again = totals_of(thrice(again), sales);
    let sorted = rows_to_sort(items, sales, bound, least);
    one_gate_up_to_is_open(found, bound, least, true);
    one_gate_up_to_is_open(found, bound, least, false);
    totals_have_two_columns(first, sales);
    totals_have_two_columns(items, sales);
    if filter(found, is_within(0, bound)).len() >= least {
        open_gate_lets_rows_through(found, first_two());
        closed_gate_lets_no_row_through(found_again, first_two());
        assert(sorted =~= found);
        rows_up_to_have_all_but(items, 0, bound);
        ids_are_up_to_bound(items, 0, bound);
        totals_lose_other_ids(first, items, sales, is_up_to(bound));
        totals_have(items, sales, is_text_or_null());
        rows_with_text_ids_can_be_ordered(all);
        found_rows_are_enough(all, found, bound, by_id(), (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, first_two());
        open_gate_lets_rows_through(items, first_two());
        assert(again == items);
        open_gate_lets_rows_through(all, first_two());
        assert(sorted =~= all);
    }
}

} // verus!
