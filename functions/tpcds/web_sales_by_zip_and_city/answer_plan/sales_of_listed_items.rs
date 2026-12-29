//! The second part of the plan's rows: the sales that are not to a listed zip, which only count
//! if the mark of their item is true. Only the items with a true mark are kept, which are those
//! with a listed id; of the sales those of such an item on a day of the quarter, of the
//! customers those of such a sale, and of the addresses those of such a customer.
//! `rows_of_listed_items_make_the_counted_elsewhere` says that the joins of the plan make of
//! them every counted sale that is not to a listed zip.

use super::joined_pairs::{
    joined_rows_have_widths, sales_on_days_have_all_but, sales_to_addresses_have_all_but,
    sales_with_customers_have_all_but, sales_with_items_have_all_but,
};
use super::kit_join::values_match;
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::have_width;
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::rows_with_keys_have_all_but;
use super::lost_rows_of_filters::{
    filter_drops_lost_rows, marked_rows_have_all_but, more_rows_count_as_lost,
    projected_rows_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    JoinedRows, address_and_mark, address_and_start_of_zip, first_column, is_id_of_item,
    is_listed_start, key_and_mark, listed_starts, marked_addresses, marked_items, sales_on_days,
    sales_with_customers,
};
use super::row_values::{
    have_values, is_counted_elsewhere, is_not_true, joined_rows_have_values, lacks_key,
    sale_of_other_item_is_not_counted_elsewhere,
};
use super::unread_columns::{marked_rows_can_be_projected, rows_can_be_projected_at_once};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{can_be, find_mark, has_match, mark_join, semi_join};
use sql_semantics::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The key of an item, and a mark that is true.
pub open spec fn key_and_true() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Constant(Value::Boolean(true))]
}

/// The condition of the join that keeps the items with one of the ids.
pub open spec fn has_listed_id() -> Seq<Expression> {
    seq![is_id_of_item()]
}

/// The items whose id is one of `ids`: the key of each, with a true mark.
pub open spec fn items_with_listed_ids(items: Rows, ids: Rows) -> Rows {
    project(project(semi_join(items, ids, has_listed_id()), first_column()), key_and_true())
}

/// An item has a true mark exactly if its id is one of the ids.
proof fn mark_is_true_for_a_match(item: Row, ids: Rows)
    ensures
        (find_mark(item, ids, is_id_of_item()) == Value::Boolean(true)) == has_match(
            item,
            ids,
            has_listed_id(),
        ),
{
    let is_same = is_id_of_item();
    let conditions = has_listed_id();
    if has_match(item, ids, conditions) {
        let other = choose|other: Row| #[trigger]
            ids.count(other) > 0 && passes_all(conditions, item + other);
        assert(evaluate(conditions[0], item + other) == Value::Boolean(true));
        assert(can_be(Value::Boolean(true), item, ids, is_same));
    }
    if can_be(Value::Boolean(true), item, ids, is_same) {
        let other = choose|other: Row| #[trigger]
            ids.count(other) > 0 && evaluate(is_same, item + other) == Value::Boolean(true);
        assert(passes_all(conditions, item + other));
    }
}

/// The items with a listed id are all items with their marks, but for those whose mark is not
/// true.
pub proof fn items_with_listed_ids_are_kept(items: Rows, ids: Rows)
    requires
        have_width(items, 2),
    ensures
        has_all_but(items_with_listed_ids(items, ids), marked_items(items, ids), is_not_true(1)),
        have_width(items_with_listed_ids(items, ids), 2),
{
    let is_same = is_id_of_item();
    let conditions = has_listed_id();
    let matched = semi_join(items, ids, conditions);
    let has_no_match = |item: Row| !has_match(item, ids, conditions);
    assert(has_all_but(matched, items, has_no_match));
    assert forall|item: Row|
        #![trigger items.count(item)]
        items.count(item) > 0 && has_no_match(item) implies is_not_true(2)(
        item.push(find_mark(item, ids, is_same)),
    ) by {
        mark_is_true_for_a_match(item, ids);
        assert(item.len() == 2);
    }
    marked_rows_have_all_but(matched, items, ids, is_same, has_no_match, is_not_true(2));
    let all_marked = mark_join(items, ids, is_same);
    assert forall|marked: Row|
        #![trigger all_marked.count(marked)]
        all_marked.count(marked) > 0 && is_not_true(2)(marked) implies is_not_true(1)(
        evaluate_each(key_and_mark(), marked),
    ) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(key_and_mark(), marked)[1] == marked[2]);
    }
    projected_rows_have_all_but(
        mark_join(matched, ids, is_same),
        all_marked,
        key_and_mark(),
        is_not_true(2),
        is_not_true(1),
    );

    // The items that are kept have a true mark, so their rows are made without the mark join.
    assert forall|item: Row| #[trigger] matched.count(item) > 0 implies evaluate_each(
        key_and_mark(),
        item.push(find_mark(item, ids, is_same)),
    ) == evaluate_each(key_and_true(), item) by {
        assert(items.count(item) > 0);
        assert(item.len() == 2);
        mark_is_true_for_a_match(item, ids);
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(key_and_mark(), item.push(find_mark(item, ids, is_same)))
            =~= evaluate_each(key_and_true(), item));
    }
    marked_rows_can_be_projected(matched, ids, is_same, key_and_mark(), key_and_true());
    assert forall|item: Row| #[trigger] matched.count(item) > 0 implies evaluate_each(
        key_and_true(),
        evaluate_each(first_column(), item),
    ) == evaluate_each(key_and_true(), item) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(key_and_true(), evaluate_each(first_column(), item)) =~= evaluate_each(
            key_and_true(),
            item,
        ));
    }
    rows_can_be_projected_at_once(matched, first_column(), key_and_true(), key_and_true());
    projected_rows_have_all_columns(project(matched, first_column()), key_and_true());
}

/// The sales of one of the `listed` items on a day of the quarter.
pub open spec fn sales_of_listed_items(all: JoinedRows, listed: Rows) -> Rows {
    rows_with_keys(all.sales, seq![listed, all.days], seq![0usize, 0], seq![1usize, 2])
}

/// These sales with their days.
pub open spec fn listed_on_days(all: JoinedRows, listed: Rows) -> Rows {
    sales_on_days(sales_of_listed_items(all, listed), all.days)
}

/// The customers of these sales: those whose key one of the sales has.
pub open spec fn customers_of_listed_items(all: JoinedRows, listed: Rows) -> Rows {
    rows_with_keys(
        all.customers,
        seq![listed_on_days(all, listed)],
        seq![0usize],
        seq![0usize],
    )
}

/// These sales with the addresses of their customers.
pub open spec fn listed_with_customers(all: JoinedRows, listed: Rows) -> Rows {
    sales_with_customers(listed_on_days(all, listed), customers_of_listed_items(all, listed))
}

/// Of `addresses`, which do not have their marks yet, those of the customers of these sales.
pub open spec fn addresses_of_listed_items(addresses: Rows, all: JoinedRows, listed: Rows) -> Rows {
    rows_with_keys(
        addresses,
        seq![listed_with_customers(all, listed)],
        seq![2usize],
        seq![0usize],
    )
}

/// The rows of the second part. `addresses` are the addresses without their marks, and
/// `listed` the items with a true mark.
pub open spec fn rows_of_listed_items(
    addresses: Rows,
    all: JoinedRows,
    listed: Rows,
    constants: Row,
    function: PivotFunction,
) -> JoinedRows {
    JoinedRows {
        addresses: marked_addresses(
            addresses_of_listed_items(addresses, all, listed),
            constants,
            function,
        ),
        sales: sales_of_listed_items(all, listed),
        days: all.days,
        customers: customers_of_listed_items(all, listed),
        items: listed,
    }
}

/// A row that has the key of no row of the only filter lacks a key of these rows.
proof fn row_without_key_lacks_it(rows: Rows, key_column: usize, column: usize, row: Row)
    requires
        has_key_of_no_row(seq![rows], seq![key_column], seq![column])(row),
    ensures
        lacks_key(rows, key_column as int, column as int)(row),
{
    let (key_rows, key_columns, filter_columns) = (seq![rows], seq![key_column], seq![column]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            row[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    assert(f == 0);
}

/// The sales of the listed items on their days are all sales on the days, but for those of
/// other items.
proof fn listed_on_days_are_kept(all: JoinedRows, listed: Rows)
    requires
        have_values(all),
    ensures
        has_all_but(
            listed_on_days(all, listed),
            sales_on_days(all.sales, all.days),
            lacks_key(listed, 0, 1),
        ),
{
    let key_rows = seq![listed, all.days];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![1usize, 2];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = lacks_key(listed, 0, 1);
    rows_with_keys_have_all_but(all.sales, key_rows, key_columns, filter_columns);
    assert forall|sale: Row, day: Row|
        #![trigger all.sales.count(sale), all.days.count(day)]
        all.sales.count(sale) > 0 && is_lost(sale) && all.days.count(day) > 0 && values_match(
            sale[2],
            day[0],
        ) implies is_lost_after(seq![sale[0], sale[1], sale[3], day[0]]) by {
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                sale[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        if f == 1 {
            equal_values_have_a_key(all.days, 0, day, sale[2]);
            assert(false);
        }
        assert(f == 0);
    }
    sales_on_days_have_all_but(
        sales_of_listed_items(all, listed),
        all.sales,
        all.days,
        is_lost,
        is_lost_after,
    );
}

/// These sales with the addresses of their customers are all such sales, but for those of
/// other items.
proof fn listed_with_customers_are_kept(all: JoinedRows, listed: Rows)
    requires
        have_values(all),
    ensures
        has_all_but(
            listed_with_customers(all, listed),
            all.sales_with_customers(),
            lacks_key(listed, 0, 0),
        ),
{
    let on_days = listed_on_days(all, listed);
    let all_on_days = sales_on_days(all.sales, all.days);
    let is_lost_customer = has_key_of_no_row(seq![on_days], seq![0usize], seq![0usize]);
    let is_lost_sale = lacks_key(listed, 0, 1);
    rows_with_keys_have_all_but(all.customers, seq![on_days], seq![0usize], seq![0usize]);
    listed_on_days_are_kept(all, listed);
    joined_rows_have_widths(all.addresses, all.sales, all.days, all.customers);
    assert forall|sale: Row, customer: Row|
        #![trigger all_on_days.count(sale), all.customers.count(customer)]
        all_on_days.count(sale) > 0 && all.customers.count(customer) > 0 && (is_lost_sale(sale)
            || is_lost_customer(customer)) && values_match(sale[0], customer[0]) implies lacks_key(
        listed,
        0,
        0,
    )(seq![sale[1], sale[2], customer[1]]) by {
        if !is_lost_sale(sale) {
            // The sale is kept, so its customer has the key of a kept sale.
            assert(on_days.count(sale) > 0);
            equal_values_have_a_key(on_days, 0, sale, customer[0]);
            row_without_key_lacks_it(on_days, 0, 0, customer);
            assert(false);
        }
    }
    sales_with_customers_have_all_but(
        (on_days, all_on_days, is_lost_sale),
        (customers_of_listed_items(all, listed), all.customers, is_lost_customer),
        lacks_key(listed, 0, 0),
    );
}

/// The marks of addresses of which some are lost, by their keys: the marked addresses are
/// those of all addresses, but for the ones that lack a key of `rows`.
proof fn marked_addresses_have_all_but(
    kept: Rows,
    all: Rows,
    constants: Row,
    function: PivotFunction,
    rows: Rows,
    key_column: int,
)
    requires
        has_all_but(kept, all, lacks_key(rows, key_column, 0)),
    ensures
        has_all_but(
            marked_addresses(kept, constants, function),
            marked_addresses(all, constants, function),
            lacks_key(rows, key_column, 0),
        ),
{
    let with_start = address_and_start_of_zip(function);
    let others = list_rows(listed_starts(constants));
    let is_lost = lacks_key(rows, key_column, 0);
    assert forall|row: Row|
        #![trigger all.count(row)]
        all.count(row) > 0 && is_lost(row) implies is_lost(evaluate_each(with_start, row)) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(with_start, row)[0] == row[0]);
    }
    projected_rows_have_all_but(kept, all, with_start, is_lost, is_lost);
    let (kept_starts, all_starts) = (project(kept, with_start), project(all, with_start));
    projected_rows_have_all_columns(all, with_start);
    assert forall|row: Row|
        #![trigger all_starts.count(row)]
        all_starts.count(row) > 0 && is_lost(row) implies is_lost(
        row.push(find_mark(row, others, is_listed_start())),
    ) by {
        assert(row.len() == 4);
        assert(row.push(find_mark(row, others, is_listed_start()))[0] == row[0]);
    }
    marked_rows_have_all_but(kept_starts, all_starts, others, is_listed_start(), is_lost, is_lost);
    let all_marked = mark_join(all_starts, others, is_listed_start());
    assert forall|row: Row|
        #![trigger all_marked.count(row)]
        all_marked.count(row) > 0 && is_lost(row) implies is_lost(
        evaluate_each(address_and_mark(), row),
    ) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(address_and_mark(), row)[0] == row[0]);
    }
    projected_rows_have_all_but(
        mark_join(kept_starts, others, is_listed_start()),
        all_marked,
        address_and_mark(),
        is_lost,
        is_lost,
    );
}

/// The addresses of the second part with their marks are all addresses with their marks, but
/// for those of no kept sale.
proof fn addresses_of_listed_items_are_kept(
    addresses: Rows,
    all: JoinedRows,
    listed: Rows,
    constants: Row,
    function: PivotFunction,
)
    ensures
        has_all_but(
            rows_of_listed_items(addresses, all, listed, constants, function).addresses,
            marked_addresses(addresses, constants, function),
            lacks_key(listed_with_customers(all, listed), 2, 0),
        ),
{
    let with_customers = listed_with_customers(all, listed);
    let is_lost_address = lacks_key(with_customers, 2, 0);
    let has_no_sale = has_key_of_no_row(seq![with_customers], seq![2usize], seq![0usize]);
    let kept_addresses = addresses_of_listed_items(addresses, all, listed);
    rows_with_keys_have_all_but(addresses, seq![with_customers], seq![2usize], seq![0usize]);
    assert forall|row: Row|
        #![trigger addresses.count(row)]
        addresses.count(row) > 0 && has_no_sale(row) implies is_lost_address(row) by {
        row_without_key_lacks_it(with_customers, 2, 0, row);
    }
    more_rows_count_as_lost(kept_addresses, addresses, has_no_sale, is_lost_address);
    marked_addresses_have_all_but(kept_addresses, addresses, constants, function, with_customers, 2);
}

/// An address and a sale to it, of which one is left out, are a sale of another item: a sale
/// that is kept has the key of its address, so the address is kept too.
proof fn pair_left_out_is_of_other_item(all: JoinedRows, listed: Rows, address: Row, sale: Row)
    requires
        has_all_but(
            listed_with_customers(all, listed),
            all.sales_with_customers(),
            lacks_key(listed, 0, 0),
        ),
        all.sales_with_customers().count(sale) > 0,
        lacks_key(listed_with_customers(all, listed), 2, 0)(address) || lacks_key(listed, 0, 0)(
            sale,
        ),
        values_match(address[0], sale[2]),
    ensures
        lacks_key(listed, 0, 3)(seq![address[1], address[2], address[3], sale[0], sale[1]]),
{
    let with_customers = listed_with_customers(all, listed);
    if !lacks_key(listed, 0, 0)(sale) {
        assert(with_customers.count(sale) > 0);
        equal_values_have_a_key(with_customers, 2, sale, address[0]);
        assert(false);
    }
}

/// The sales of the second part to its addresses are all sales to addresses, but for those of
/// other items.
proof fn listed_to_addresses_are_kept(
    addresses: Rows,
    all: JoinedRows,
    listed: Rows,
    constants: Row,
    function: PivotFunction,
)
    requires
        all.addresses == marked_addresses(addresses, constants, function),
        have_values(all),
    ensures
        has_all_but(
            rows_of_listed_items(addresses, all, listed, constants, function).sales_to_addresses(),
            all.sales_to_addresses(),
            lacks_key(listed, 0, 3),
        ),
{
    let kept = rows_of_listed_items(addresses, all, listed, constants, function);
    let with_customers = listed_with_customers(all, listed);
    let all_sales = all.sales_with_customers();
    let is_lost_sale = lacks_key(listed, 0, 0);
    let is_lost_address = lacks_key(with_customers, 2, 0);
    addresses_of_listed_items_are_kept(addresses, all, listed, constants, function);
    listed_with_customers_are_kept(all, listed);
    joined_rows_have_widths(all.addresses, all.sales, all.days, all.customers);
    assert(kept.sales_with_customers() == with_customers);
    assert forall|address: Row, sale: Row|
        #![trigger all.addresses.count(address), all_sales.count(sale)]
        all.addresses.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost_address(address)
            || is_lost_sale(sale)) && values_match(address[0], sale[2]) implies lacks_key(
        listed,
        0,
        3,
    )(seq![address[1], address[2], address[3], sale[0], sale[1]]) by {
        pair_left_out_is_of_other_item(all, listed, address, sale);
    }
    sales_to_addresses_have_all_but(
        (kept.addresses, all.addresses, is_lost_address),
        (with_customers, all_sales, is_lost_sale),
        lacks_key(listed, 0, 3),
    );
}

/// The joins of the plan make of the rows of the second part every sale that is counted and
/// not to a listed zip: a sale that they do not make has an item without a true mark.
/// `listed` are the items with a true mark.
pub proof fn rows_of_listed_items_make_the_counted_elsewhere(
    addresses: Rows,
    all: JoinedRows,
    listed: Rows,
    constants: Row,
    function: PivotFunction,
)
    requires
        all.addresses == marked_addresses(addresses, constants, function),
        have_values(all),
        has_all_but(listed, all.items, is_not_true(1)),
    ensures
        filter(
            rows_of_listed_items(addresses, all, listed, constants, function).sales_with_items(),
            is_counted_elsewhere(),
        ) == filter(all.sales_with_items(), is_counted_elsewhere()),
{
    let kept = rows_of_listed_items(addresses, all, listed, constants, function);
    let all_sales = all.sales_to_addresses();
    let is_lost_sale = lacks_key(listed, 0, 3);
    listed_to_addresses_are_kept(addresses, all, listed, constants, function);
    joined_rows_have_values(all);

    // A sale and an item, of which one is left out, are a sale of an item without a true mark.
    assert forall|sale: Row, item: Row|
        #![trigger all_sales.count(sale), all.items.count(item)]
        all_sales.count(sale) > 0 && all.items.count(item) > 0 && (is_lost_sale(sale)
            || is_not_true(1)(item)) && values_match(sale[3], item[0]) implies is_not_true(4)(
        seq![sale[0], sale[1], sale[2], sale[4], item[1]],
    ) by {
        if !is_not_true(1)(item) {
            // The item is kept, so the sale has the key of a kept item.
            assert(listed.count(item) > 0);
            equal_values_have_a_key(listed, 0, item, sale[3]);
            assert(false);
        }
    }
    sales_with_items_have_all_but(
        (kept.sales_to_addresses(), all_sales, is_lost_sale),
        (listed, all.items, is_not_true(1)),
        is_not_true(4),
    );

    // Such a sale is not counted unless it is to a listed zip.
    assert forall|joined: Row|
        #![trigger all.sales_with_items().count(joined)]
        all.sales_with_items().count(joined) > 0 && is_not_true(4)(joined) implies !passes_all(
            is_counted_elsewhere(),
            joined,
        ) by {
        sale_of_other_item_is_not_counted_elsewhere(joined);
    }
    filter_drops_lost_rows(
        kept.sales_with_items(),
        all.sales_with_items(),
        is_not_true(4),
        is_counted_elsewhere(),
    );
}

} // verus!
