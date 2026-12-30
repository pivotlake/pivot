//! The averages that are found for the items with the first ids, and why the first of the rows
//! that the chain sorts are the first of the plan's rows. The plan groups by the id of the
//! item, so leaving items out loses only the averages of their ids: the average of an id that
//! is kept is made from all sales of its items.

use super::average_parts::{
    all_five, averages_of, by_id, c, id_and_amounts, id_and_averages, is_item_of_sale, only_first,
    promoted_sales, sales_with_ids_of, sums_and_counts, sums_of,
};
use super::column_values::{
    aggregated_have, all_are_wide, all_have, joined_have, projected_are_wide, projected_have,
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
use super::lost_by_column::{aggregated_lose, is_lost_at, joined_lose, projected_lose};
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The two columns of an item.
pub open spec fn two_columns() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// The items that the plan runs for again if too few rows were found: all of them then, and
/// else none.
pub open spec fn items_to_read_again(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    least: int,
) -> Rows {
    let found = averages_of(rows_up_to(items, 1, bound), tables, constants);
    rows_through_gate(items, two_columns(), gate_up_to(found, bound, least, false))
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    least: int,
) -> Rows {
    let found = averages_of(rows_up_to(items, 1, bound), tables, constants);
    let again = items_to_read_again(items, tables, constants, bound, least);
    union_all(
        rows_through_gate(found, all_five(), gate_up_to(found, bound, least, true)),
        rows_through_gate(
            averages_of(again, tables, constants),
            all_five(),
            gate_up_to(found, bound, least, false),
        ),
    )
}

/// The averages have five columns.
proof fn averages_have_five_columns(items: Rows, tables: Seq<Rows>, constants: Row)
    ensures
        all_are_wide(averages_of(items, tables, constants), 5),
{
    projected_are_wide(project(sums_of(items, tables, constants), id_and_averages()), all_five());
}

/// The items that pass a filter still have two columns, and so have those that went through a
/// gate.
pub proof fn fewer_items_are_wide(items: Rows, bound: Seq<u8>, gate: Rows)
    requires
        all_are_wide(items, 2),
    ensures
        all_are_wide(rows_up_to(items, 1, bound), 2),
        all_are_wide(rows_through_gate(items, two_columns(), gate), 2),
{
    assert forall|row: Row| #[trigger] rows_up_to(items, 1, bound).count(row) > 0 implies row.len()
        == 2 by {
        assert(items.count(row) > 0);
    }
    projected_are_wide(
        filter(product(project(items, with_mark(two_columns())), gate), has_mark_of_gate(2)),
        two_columns(),
    );
}

/// What is true of the id of every item is true of the id of every sale with its id, and of
/// every average.
proof fn averages_have(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(items, 1, is_good),
    ensures
        all_have(sales_with_ids_of(items, tables, constants), 0, is_good),
        all_have(averages_of(items, tables, constants), 0, is_good),
{
    let promoted = promoted_sales(tables, constants);
    joined_have(items, promoted, is_item_of_sale(), 1, is_good);
    projected_have(
        filter(product(items, promoted), is_item_of_sale()),
        id_and_amounts(),
        1,
        0,
        is_good,
    );
    let with_ids = sales_with_ids_of(items, tables, constants);
    aggregated_have(with_ids, only_first(), sums_and_counts(), 0, 0, is_good);
    let sums = sums_of(items, tables, constants);
    projected_have(sums, id_and_averages(), 0, 0, is_good);
    projected_have(project(sums, id_and_averages()), all_five(), 0, 0, is_good);
}

/// A sale with the id of an item that is left out has an id that is not kept.
proof fn sale_of_lost_item_has_lost_id(item: Row, sale: Row, is_kept: spec_fn(Value) -> bool)
    requires
        item.len() == 2,
        is_lost_at(1, is_kept)(item),
    ensures
        is_lost_at(0, is_kept)(evaluate_each(id_and_amounts(), item + sale)),
{
    let pair = item + sale;
    assert(pair[1] == item[1]);
    assert(evaluate_each(id_and_amounts(), pair)[0] == evaluate(id_and_amounts()[0], pair));
}

/// Leaving out items whose id is not kept leaves out only averages of such ids.
proof fn averages_lose_other_ids(
    kept: Rows,
    all: Rows,
    tables: Seq<Rows>,
    constants: Row,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(1, is_kept)),
        all_have(kept, 1, is_kept),
        all_are_wide(all, 2),
    ensures
        has_all_but(
            averages_of(kept, tables, constants),
            averages_of(all, tables, constants),
            is_lost_at(0, is_kept),
        ),
{
    let promoted = promoted_sales(tables, constants);
    let is_lost = is_lost_at(1, is_kept);
    let is_lost_after = is_lost_at(0, is_kept);
    assert(has_all_but(promoted, promoted, is_never_lost()));
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), promoted.count(other)]
        all.count(row) > 0 && promoted.count(other) > 0 && (is_lost(row) || is_never_lost()(other))
            && passes_all(is_item_of_sale(), row + other) implies is_lost_after(
        evaluate_each(id_and_amounts(), row + other),
    ) by {
        sale_of_lost_item_has_lost_id(row, other, is_kept);
    }
    joined_lose(
        (kept, all, is_lost),
        (promoted, promoted, is_never_lost()),
        is_item_of_sale(),
        id_and_amounts(),
        is_lost_after,
    );
    averages_have(kept, tables, constants, is_kept);
    aggregated_lose(
        sales_with_ids_of(kept, tables, constants),
        sales_with_ids_of(all, tables, constants),
        only_first(),
        sums_and_counts(),
        0,
        0,
        is_kept,
    );
    let kept_sums = sums_of(kept, tables, constants);
    let all_sums = sums_of(all, tables, constants);
    projected_lose(kept_sums, all_sums, id_and_averages(), 0, 0, is_kept);
    projected_lose(
        project(kept_sums, id_and_averages()),
        project(all_sums, id_and_averages()),
        all_five(),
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

/// The first of the rows that the chain sorts are the first of the averages of all items.
pub proof fn sorted_rows_give_the_answer(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    row_count: int,
    skipped: int,
    output: Seq<Row>,
)
    requires
        all_have(items, 1, is_text_or_null()),
        all_are_wide(items, 2),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(items, tables, constants, bound, row_count + skipped), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(averages_of(items, tables, constants), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let first = rows_up_to(items, 1, bound);
    let found = averages_of(first, tables, constants);
    let all = averages_of(items, tables, constants);
    let again = items_to_read_again(items, tables, constants, bound, least);
    let found_again = averages_of(again, tables, constants);
    let sorted = rows_to_sort(items, tables, constants, bound, least);
    one_gate_up_to_is_open(found, bound, least, true);
    one_gate_up_to_is_open(found, bound, least, false);
    averages_have_five_columns(first, tables, constants);
    averages_have_five_columns(items, tables, constants);
    if filter(found, is_within(0, bound)).len() >= least {
        open_gate_lets_rows_through(found, all_five());
        closed_gate_lets_no_row_through(found_again, all_five());
        assert(sorted =~= found);
        rows_up_to_have_all_but(items, 1, bound);
        ids_are_up_to_bound(items, 1, bound);
        averages_lose_other_ids(first, items, tables, constants, is_up_to(bound));
        averages_have(items, tables, constants, is_text_or_null());
        rows_with_text_ids_can_be_ordered(all);
        found_rows_are_enough(all, found, bound, by_id(), (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, all_five());
        open_gate_lets_rows_through(items, two_columns());
        assert(again == items);
        open_gate_lets_rows_through(all, all_five());
        assert(sorted =~= all);
    }
}

} // verus!
