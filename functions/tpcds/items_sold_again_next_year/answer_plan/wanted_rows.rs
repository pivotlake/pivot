//! What the plan returns when a scan only reads the rows of the wanted items: the steps of the
//! plan on these rows return the rows that they return on all rows of the table, because a row
//! of another item is no part of a row that the join with the wanted items lets through.
//!
//! This is said here for the two tables of the catalog and for the store returns. The store
//! sales have a second filter, and `sales_of_two_years` says it for them.

use super::column_numbers::{
    group_keys_have_numbers, has_numbers_in, has_values_of_keys, is_value_of_a_key,
    joined_rows_have_numbers, joined_rows_have_values_of_keys, match_of_a_key_value_has_a_key,
    matching_numbers_are_the_same, selected_rows_have_numbers,
};
use super::group_lost_rows::{aggregate_has_all_but, selection_has_all_but};
use super::kit_join::{equal_columns, keys_are_compared, one_key_matches, values_match};
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_lost_rows::{
    find_pair_of_joined_row, has_all_but, is_never_lost, join_with_lost_has_all_but,
};
use super::lost_rows_of_both::{
    join_of_both_lost_has_all_but, rows_never_lost_are_all, rows_with_keys_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    amounts_and_sale, catalog_items, followed_items, is_catalog_item, is_of_same_order,
    is_return_of_item, is_sold_for_more, item_and_ticket, item_of_line, items_sold_for_more,
    key_only, name_and_key, returned_items, returned_lines, sums_of_items, sums_of_lines,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows that have in `column` the key of a wanted item, which is the first column of
/// `wanted`: what a scan sends that is given the wanted items as the rows with its keys.
pub open spec fn rows_of_wanted_items(rows: Rows, wanted: Rows, column: usize) -> Rows {
    rows_with_keys(rows, seq![wanted], seq![0usize], seq![column])
}

/// True for a row that has in `column` the key of no wanted item.
pub open spec fn is_of_no_wanted_item(wanted: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], wanted, 0)
}

/// The rows that such a scan leaves out are those of no wanted item.
pub proof fn rows_left_out_are_of_no_wanted_item(wanted: Rows, column: usize, row: Row)
    ensures
        has_key_of_no_row(seq![wanted], seq![0usize], seq![column])(row) == is_of_no_wanted_item(
            wanted,
            column as int,
        )(row),
{
    let key_rows = seq![wanted];
    assert(key_rows[0] == wanted);
}

/// A return and a sale of the same order have the same item, and the row that the plan makes
/// of them has it in column 3.
proof fn lines_have_the_item_of_both(row: Row, other: Row)
    requires
        row.len() == 5,
        other.len() == 3,
        is_null_or::<i32>(row, 0),
        is_null_or::<i32>(other, 0),
        passes_all(is_of_same_order(), row + other),
    ensures
        row[0] == other[0],
        evaluate_each(amounts_and_sale(), row + other)[3] == other[0],
{
    reveal_with_fuel(evaluate, 2);
    let pair = row + other;
    assert(evaluate(is_of_same_order()[0], pair) == Value::Boolean(true));
    assert(pair[0] == row[0] && pair[5] == other[0]);
    assert(values_match(row[0], other[0]));
    matching_numbers_are_the_same(row, 0, other, 0);
    assert(evaluate_each(amounts_and_sale(), pair)[3] == evaluate(amounts_and_sale()[3], pair));
}

/// The returned sales of the catalog, from the returns and the sales of the wanted items only:
/// all of the plan's, but for those of other items. None of them is of another item.
proof fn lines_of_wanted_items_have_all_but(wanted: Rows, catalog_returns: Rows, sales: Rows)
    requires
        has_numbers_in(catalog_returns, 0),
        has_numbers_in(sales, 0),
        forall|row: Row| #[trigger] catalog_returns.count(row) > 0 ==> row.len() == 5,
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 3,
    ensures
        has_all_but(
            returned_lines(
                rows_of_wanted_items(catalog_returns, wanted, 0),
                rows_of_wanted_items(sales, wanted, 0),
            ),
            returned_lines(catalog_returns, sales),
            is_of_no_wanted_item(wanted, 3),
        ),
        forall|line: Row| #[trigger]
            returned_lines(
                rows_of_wanted_items(catalog_returns, wanted, 0),
                rows_of_wanted_items(sales, wanted, 0),
            ).count(line) > 0 ==> !is_of_no_wanted_item(wanted, 3)(line),
{
    let key_rows = seq![wanted];
    let is_left_out = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
    let kept_returns = rows_of_wanted_items(catalog_returns, wanted, 0);
    let kept_sales = rows_of_wanted_items(sales, wanted, 0);
    let is_lost_line = is_of_no_wanted_item(wanted, 3);
    rows_with_keys_have_all_but(catalog_returns, key_rows, seq![0usize], seq![0usize]);
    rows_with_keys_have_all_but(sales, key_rows, seq![0usize], seq![0usize]);
    assert forall|row: Row, other: Row|
        #![trigger catalog_returns.count(row), sales.count(other)]
        catalog_returns.count(row) > 0 && sales.count(other) > 0 && (is_left_out(row)
            || is_left_out(other)) && passes_all(
            is_of_same_order(),
            row + other,
        ) implies is_lost_line(
        evaluate_each(amounts_and_sale(), row + other),
    ) by {
        lines_have_the_item_of_both(row, other);
        rows_left_out_are_of_no_wanted_item(wanted, 0, row);
        rows_left_out_are_of_no_wanted_item(wanted, 0, other);
    }
    join_of_both_lost_has_all_but(
        (kept_returns, catalog_returns, is_left_out),
        (kept_sales, sales, is_left_out),
        is_of_same_order(),
        amounts_and_sale(),
        is_lost_line,
    );
    let kept_lines = returned_lines(kept_returns, kept_sales);
    assert forall|line: Row| #[trigger] kept_lines.count(line) > 0 implies !is_lost_line(line) by {
        let pair = find_pair_of_joined_row(
            kept_returns,
            kept_sales,
            is_of_same_order(),
            amounts_and_sale(),
            line,
        );
        assert(catalog_returns.count(pair.0) > 0 && sales.count(pair.1) > 0);
        lines_have_the_item_of_both(pair.0, pair.1);
        assert(!is_left_out(pair.1));
        rows_left_out_are_of_no_wanted_item(wanted, 0, pair.1);
    }
}

/// The sums of the items, from the lines of the wanted items only: all of the plan's, but for
/// the sums of other items.
proof fn sums_of_wanted_items_have_all_but(wanted: Rows, kept_lines: Rows, lines: Rows)
    requires
        has_all_but(kept_lines, lines, is_of_no_wanted_item(wanted, 3)),
        forall|line: Row| #[trigger]
            kept_lines.count(line) > 0 ==> !is_of_no_wanted_item(wanted, 3)(line),
    ensures
        has_all_but(
            sums_of_items(kept_lines),
            sums_of_items(lines),
            is_of_no_wanted_item(wanted, 0),
        ),
{
    let is_lost_line = is_of_no_wanted_item(wanted, 3);
    let is_lost_sum = is_of_no_wanted_item(wanted, 0);
    assert forall|row: Row, values: Row| #[trigger]
        is_lost_sum(evaluate_group_key(item_of_line(), row) + values) == is_lost_line(row) by {
        let key = evaluate_group_key(item_of_line(), row);
        assert(key.len() == 1);
        assert(key[0] == evaluate(item_of_line()[0], row));
        assert((key + values)[0] == row[3]);
    }
    aggregate_has_all_but(
        kept_lines,
        lines,
        item_of_line(),
        sums_of_lines(),
        is_lost_line,
        is_lost_sum,
    );
}

/// The items whose sums pass the comparison, from the sums of the wanted items only: all of the
/// plan's, but for other items.
proof fn items_of_wanted_sums_have_all_but(
    wanted: Rows,
    kept_sums: Rows,
    sums: Rows,
    function: PivotFunction,
)
    requires
        has_all_but(kept_sums, sums, is_of_no_wanted_item(wanted, 0)),
    ensures
        has_all_but(
            items_sold_for_more(kept_sums, function),
            items_sold_for_more(sums, function),
            is_of_no_wanted_item(wanted, 0),
        ),
{
    let is_lost = is_of_no_wanted_item(wanted, 0);
    assert forall|row: Row|
        #![trigger sums.count(row)]
        sums.count(row) > 0 && is_lost(row) && passes_all(
            is_sold_for_more(function),
            row,
        ) implies is_lost(evaluate_each(key_only(), row)) by {
        assert(evaluate_each(key_only(), row)[0] == evaluate(key_only()[0], row));
    }
    selection_has_all_but(
        kept_sums,
        sums,
        is_sold_for_more(function),
        key_only(),
        is_lost,
        is_lost,
    );
}

/// A wanted item is joined with no item that is not wanted.
proof fn wanted_item_is_not_joined_with_others(wanted: Rows, other: Row, row: Row)
    requires
        wanted.count(other) > 0,
        other.len() == 2,
        row.len() == 1,
        is_of_no_wanted_item(wanted, 0)(row),
    ensures
        !passes_all(is_catalog_item(), other + row),
{
    keys_are_compared(other, row, seq![0usize], seq![0usize]);
    one_key_matches(other, 0, row, 0);
    assert(equal_columns(seq![0usize], 2, seq![0usize]) =~= is_catalog_item());
    if values_match(other[0], row[0]) {
        equal_values_have_a_key(wanted, 0, other, row[0]);
    }
}

/// The join of the wanted items with the items of the catalog returns the same rows if the
/// catalog has lost items that are not wanted.
proof fn followed_items_lose_nothing(wanted: Rows, kept_items: Rows, items: Rows)
    requires
        has_all_but(kept_items, items, is_of_no_wanted_item(wanted, 0)),
        forall|row: Row| #[trigger] wanted.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] items.count(row) > 0 ==> row.len() == 1,
    ensures
        followed_items(wanted, kept_items) == followed_items(wanted, items),
{
    let is_lost = is_of_no_wanted_item(wanted, 0);
    assert forall|other: Row, row: Row|
        #![trigger wanted.count(other), items.count(row)]
        items.count(row) > 0 && is_lost(row) && wanted.count(other) > 0 && passes_all(
            is_catalog_item(),
            other + row,
        ) implies is_never_lost()(evaluate_each(name_and_key(), other + row)) by {
        wanted_item_is_not_joined_with_others(wanted, other, row);
    }
    join_with_lost_has_all_but(
        wanted,
        kept_items,
        items,
        is_catalog_item(),
        name_and_key(),
        is_lost,
        is_never_lost(),
    );
    rows_never_lost_are_all(followed_items(wanted, kept_items), followed_items(wanted, items));
}

/// The wanted items that the catalog sold for more than it gave back are the same if the
/// catalog is read for the wanted items only.
pub proof fn catalog_of_wanted_items_is_enough(
    wanted: Rows,
    catalog_returns: Rows,
    sales: Rows,
    function: PivotFunction,
)
    requires
        has_numbers_in(catalog_returns, 0),
        has_numbers_in(sales, 0),
        forall|row: Row| #[trigger] wanted.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] catalog_returns.count(row) > 0 ==> row.len() == 5,
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 3,
    ensures
        followed_items(
            wanted,
            catalog_items(
                rows_of_wanted_items(catalog_returns, wanted, 0),
                rows_of_wanted_items(sales, wanted, 0),
                function,
            ),
        ) == followed_items(wanted, catalog_items(catalog_returns, sales, function)),
{
    let kept_lines = returned_lines(
        rows_of_wanted_items(catalog_returns, wanted, 0),
        rows_of_wanted_items(sales, wanted, 0),
    );
    let lines = returned_lines(catalog_returns, sales);
    lines_of_wanted_items_have_all_but(wanted, catalog_returns, sales);
    sums_of_wanted_items_have_all_but(wanted, kept_lines, lines);
    let kept_sums = sums_of_items(kept_lines);
    let sums = sums_of_items(lines);
    items_of_wanted_sums_have_all_but(wanted, kept_sums, sums, function);
    projected_rows_have_all_columns(filter(sums, is_sold_for_more(function)), key_only());
    followed_items_lose_nothing(
        wanted,
        items_sold_for_more(kept_sums, function),
        items_sold_for_more(sums, function),
    );
}

/// The items of the catalog have whole numbers as keys, as its sales have.
proof fn catalog_items_have_numbers(catalog_returns: Rows, sales: Rows, function: PivotFunction)
    requires
        has_numbers_in(sales, 0),
        forall|row: Row| #[trigger] catalog_returns.count(row) > 0 ==> row.len() == 5,
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 3,
    ensures
        has_numbers_in(catalog_items(catalog_returns, sales, function), 0),
{
    let lines = returned_lines(catalog_returns, sales);
    assert forall|row: Row, other: Row|
        #![trigger catalog_returns.count(row), sales.count(other)]
        catalog_returns.count(row) > 0 && sales.count(other) > 0 implies is_null_or::<i32>(
        row + other,
        5,
    ) by {
        assert((row + other)[5] == other[0]);
    }
    joined_rows_have_numbers(catalog_returns, sales, is_of_same_order(), amounts_and_sale(), 5, 3);
    group_keys_have_numbers(lines, item_of_line(), sums_of_lines(), 3, 0);
    selected_rows_have_numbers(sums_of_items(lines), is_sold_for_more(function), key_only(), 0, 0);
}

/// The followed items have the keys of wanted items: the very values, and not only equal ones.
proof fn followed_items_have_wanted_keys(wanted: Rows, of_catalog: Rows)
    requires
        has_numbers_in(wanted, 0),
        has_numbers_in(of_catalog, 0),
        forall|row: Row| #[trigger] wanted.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] of_catalog.count(row) > 0 ==> row.len() == 1,
    ensures
        has_values_of_keys(followed_items(wanted, of_catalog), 1, wanted, 0),
{
    assert forall|row: Row, other: Row|
        #![trigger wanted.count(row), of_catalog.count(other)]
        wanted.count(row) > 0 && of_catalog.count(other) > 0 && passes_all(
            is_catalog_item(),
            row + other,
        ) implies is_value_of_a_key((row + other)[2], wanted, 0) by {
        keys_are_compared(row, other, seq![0usize], seq![0usize]);
        one_key_matches(row, 0, other, 0);
        assert(equal_columns(seq![0usize], 2, seq![0usize]) =~= is_catalog_item());
        matching_numbers_are_the_same(row, 0, other, 0);
        assert((row + other)[2] == other[0]);
        assert(wanted.count(row) > 0 && row[0] == other[0]);
    }
    joined_rows_have_values_of_keys(
        wanted,
        of_catalog,
        is_catalog_item(),
        name_and_key(),
        2,
        1,
        wanted,
        0,
    );
}

/// The followed items, and each of them with the tickets of its returns, have the keys of
/// wanted items.
pub proof fn items_of_plan_have_wanted_keys(
    wanted: Rows,
    catalog_returns: Rows,
    sales: Rows,
    store_returns: Rows,
    function: PivotFunction,
)
    requires
        has_numbers_in(wanted, 0),
        has_numbers_in(sales, 0),
        forall|row: Row| #[trigger] wanted.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] catalog_returns.count(row) > 0 ==> row.len() == 5,
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 3,
    ensures
        ({
            let followed = followed_items(wanted, catalog_items(catalog_returns, sales, function));
            &&& has_values_of_keys(followed, 1, wanted, 0)
            &&& has_values_of_keys(returned_items(followed, store_returns), 1, wanted, 0)
            &&& forall|row: Row| #[trigger] followed.count(row) > 0 ==> row.len() == 2
            &&& forall|row: Row| #[trigger]
                returned_items(followed, store_returns).count(row) > 0 ==> row.len() == 3
        }),
{
    let of_catalog = catalog_items(catalog_returns, sales, function);
    let followed = followed_items(wanted, of_catalog);
    catalog_items_have_numbers(catalog_returns, sales, function);
    projected_rows_have_all_columns(
        filter(
            sums_of_items(returned_lines(catalog_returns, sales)),
            is_sold_for_more(function),
        ),
        key_only(),
    );
    followed_items_have_wanted_keys(wanted, of_catalog);
    projected_rows_have_all_columns(
        filter(product(wanted, of_catalog), is_catalog_item()),
        name_and_key(),
    );
    assert forall|row: Row, other: Row|
        #![trigger followed.count(row), store_returns.count(other)]
        followed.count(row) > 0 && store_returns.count(other) > 0 && passes_all(
            is_return_of_item(),
            row + other,
        ) implies is_value_of_a_key((row + other)[1], wanted, 0) by {
        assert((row + other)[1] == row[1]);
    }
    joined_rows_have_values_of_keys(
        followed,
        store_returns,
        is_return_of_item(),
        item_and_ticket(),
        1,
        1,
        wanted,
        0,
    );
    projected_rows_have_all_columns(
        filter(product(followed, store_returns), is_return_of_item()),
        item_and_ticket(),
    );
}

/// The returns of the followed items are the same if the store returns are read for the
/// wanted items only.
pub proof fn store_returns_of_wanted_items_are_enough(
    wanted: Rows,
    followed: Rows,
    store_returns: Rows,
)
    requires
        has_values_of_keys(followed, 1, wanted, 0),
        forall|row: Row| #[trigger] followed.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] store_returns.count(row) > 0 ==> row.len() == 2,
    ensures
        returned_items(followed, rows_of_wanted_items(store_returns, wanted, 0))
            == returned_items(followed, store_returns),
{
    let is_left_out = has_key_of_no_row(seq![wanted], seq![0usize], seq![0usize]);
    let kept = rows_of_wanted_items(store_returns, wanted, 0);
    rows_with_keys_have_all_but(store_returns, seq![wanted], seq![0usize], seq![0usize]);
    assert forall|other: Row, row: Row|
        #![trigger followed.count(other), store_returns.count(row)]
        store_returns.count(row) > 0 && is_left_out(row) && followed.count(other) > 0
            && passes_all(is_return_of_item(), other + row) implies is_never_lost()(
        evaluate_each(item_and_ticket(), other + row),
    ) by {
        keys_are_compared(other, row, seq![1usize], seq![0usize]);
        one_key_matches(other, 1, row, 0);
        assert(equal_columns(seq![1usize], 2, seq![0usize]) =~= is_return_of_item());
        match_of_a_key_value_has_a_key(row[0], other[1], wanted, 0);
        rows_left_out_are_of_no_wanted_item(wanted, 0, row);
    }
    join_with_lost_has_all_but(
        followed,
        kept,
        store_returns,
        is_return_of_item(),
        item_and_ticket(),
        is_left_out,
        is_never_lost(),
    );
    rows_never_lost_are_all(
        returned_items(followed, kept),
        returned_items(followed, store_returns),
    );
}

} // verus!
