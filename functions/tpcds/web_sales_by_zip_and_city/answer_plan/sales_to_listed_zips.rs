//! The first part of the plan's rows: the sales to listed zips. Only the addresses with a
//! listed zip are kept, of the customers those at such an address, and of the sales those to
//! such a customer on a day of the quarter. The marks of the items are not needed for them: a
//! sale to a listed zip counts whatever its item is, so the last join only reads the keys of
//! the items. `rows_of_listed_zips_make_their_prices` says that this gives the zips, cities and
//! prices that the plan has for the sales to listed zips.

use super::joined_pairs::{
    find_address_and_sale, find_sale_and_item, joined_rows_have_widths,
    sale_and_item_key_are_joined, sales_on_days_have_all_but, sales_to_addresses_have_all_but,
    sales_with_customers_have_all_but, sales_with_items_have_all_but,
};
use super::kit_join::values_match;
use super::kit_join_order::{projected_rows_have_all_columns, select_row};
use super::kit_join_sides::have_width;
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::rows_with_keys_have_all_but;
use super::lost_rows_of_filters::{
    fails, filter_drops_lost_rows, filter_has_all_but, find_source_of_marked,
    marked_rows_have_all_but, passing_rows_are_the_filter, projected_rows_have_all_but,
};
use super::mark_with_listed::have_same_values;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    JoinedRows, address_and_mark, addresses_with_marks, first_column, is_counted, is_id_of_item,
    is_item_of_sale, is_listed_start, key_and_mark, listed_starts, marked_items,
    sale_and_item_mark, sales_on_days, sales_with_item_keys, sales_with_items, starts_of_query,
    zip_city_and_price, zip_city_and_price_of_sale,
};
use super::row_values::{
    address_can_be_listed_as_its_marked, can_be_listed, column_is_passed, have_values,
    is_listed_address, is_marked_listed, is_text_or_null, is_to_listed_zip,
    joined_rows_have_values, lacks_key, marked_is_listed_as_its_address,
    sale_to_listed_zip_is_counted,
};
use super::unread_columns::{
    join_can_read_projected_rows, marked_rows_can_be_projected, rows_can_be_projected_at_once,
};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::join::{find_mark, mark_join, product};
use sql_semantics::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The addresses with a listed zip.
pub open spec fn addresses_at_listed_zips(all: JoinedRows) -> Rows {
    filter(all.addresses, is_listed_address())
}

/// The addresses with a listed zip are found among the addresses that can have one: the marks
/// of those and the filter of the plan give the addresses with a listed zip of all.
/// `with_starts` are the addresses with the starts of their zips, and `starts` the texts that
/// the starts are compared with.
pub proof fn listed_are_among_those_that_can_be(with_starts: Rows, starts: Seq<Value>, constants: Row)
    requires
        forall|row: Row| #[trigger]
            with_starts.count(row) > 0 ==> row.len() == 4 && is_text_or_null(row[3]),
        forall|i: int| 0 <= i < starts.len() ==> #[trigger] starts[i] is Text,
        have_same_values(starts, starts_of_query(constants)),
    ensures
        filter(
            addresses_with_marks(filter(with_starts, can_be_listed(starts)), constants),
            is_listed_address(),
        ) == filter(addresses_with_marks(with_starts, constants), is_listed_address()),
{
    let can_be = can_be_listed(starts);
    let others = list_rows(listed_starts(constants));
    let kept = filter(with_starts, can_be);
    let is_lost_marked = fails(is_marked_listed());
    let is_lost_address = fails(is_listed_address());
    filter_has_all_but(with_starts, can_be);
    assert forall|row: Row|
        #![trigger with_starts.count(row)]
        with_starts.count(row) > 0 && fails(can_be)(row) implies is_lost_marked(
        row.push(find_mark(row, others, is_listed_start())),
    ) by {
        address_can_be_listed_as_its_marked(row, starts, constants);
    }
    marked_rows_have_all_but(
        kept,
        with_starts,
        others,
        is_listed_start(),
        fails(can_be),
        is_lost_marked,
    );
    let all_marked = mark_join(with_starts, others, is_listed_start());
    assert forall|marked: Row|
        #![trigger all_marked.count(marked)]
        all_marked.count(marked) > 0 && is_lost_marked(marked) implies is_lost_address(
        evaluate_each(address_and_mark(), marked),
    ) by {
        let row = find_source_of_marked(with_starts, others, is_listed_start(), marked);
        assert(marked.len() == 5);
        marked_is_listed_as_its_address(marked);
    }
    projected_rows_have_all_but(
        mark_join(kept, others, is_listed_start()),
        all_marked,
        address_and_mark(),
        is_lost_marked,
        is_lost_address,
    );
    filter_drops_lost_rows(
        addresses_with_marks(kept, constants),
        addresses_with_marks(with_starts, constants),
        is_lost_address,
        is_listed_address(),
    );
}

/// The customers at a listed zip: those with the key of such an address as their address.
pub open spec fn customers_at_listed_zips(all: JoinedRows) -> Rows {
    rows_with_keys(
        all.customers,
        seq![addresses_at_listed_zips(all)],
        seq![0usize],
        seq![1usize],
    )
}

/// The sales to these customers on the days of the quarter.
pub open spec fn sales_to_listed_zips(all: JoinedRows) -> Rows {
    rows_with_keys(
        all.sales,
        seq![customers_at_listed_zips(all), all.days],
        seq![0usize, 0],
        seq![0usize, 2],
    )
}

/// The rows of the first part, with the items of the plan.
pub open spec fn rows_of_listed_zips(all: JoinedRows) -> JoinedRows {
    JoinedRows {
        addresses: addresses_at_listed_zips(all),
        sales: sales_to_listed_zips(all),
        days: all.days,
        customers: customers_at_listed_zips(all),
        items: all.items,
    }
}

/// The sales of the first part on their days are all sales on the days, but for those to
/// customers who are not at a listed zip.
proof fn sales_to_listed_zips_are_kept(all: JoinedRows)
    requires
        have_values(all),
    ensures
        has_all_but(
            sales_on_days(sales_to_listed_zips(all), all.days),
            sales_on_days(all.sales, all.days),
            lacks_key(customers_at_listed_zips(all), 0, 0),
        ),
{
    let customers = customers_at_listed_zips(all);
    let key_rows = seq![customers, all.days];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![0usize, 2];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = lacks_key(customers, 0, 0);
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
        sales_to_listed_zips(all),
        all.sales,
        all.days,
        is_lost,
        is_lost_after,
    );
}

/// A sale and a customer, of which one is left out, are at an address without a listed zip: a
/// sale that is left out has the key of no customer at a listed zip, so its customer is left
/// out too.
proof fn pair_left_out_is_at_other_address(all: JoinedRows, sale: Row, customer: Row)
    requires
        all.customers.count(customer) > 0,
        has_key_of_no_row(seq![addresses_at_listed_zips(all)], seq![0usize], seq![1usize])(
            customer,
        ) || lacks_key(customers_at_listed_zips(all), 0, 0)(sale),
        values_match(sale[0], customer[0]),
    ensures
        lacks_key(addresses_at_listed_zips(all), 0, 2)(seq![sale[1], sale[2], customer[1]]),
{
    let listed = addresses_at_listed_zips(all);
    let customers = customers_at_listed_zips(all);
    let key_rows = seq![listed];
    let key_columns = seq![0usize];
    let filter_columns = seq![1usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    rows_with_keys_have_all_but(all.customers, key_rows, key_columns, filter_columns);
    if !is_lost(customer) {
        assert(customers.count(customer) > 0);
        equal_values_have_a_key(customers, 0, customer, sale[0]);
        assert(false);
    }
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            customer[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    assert(f == 0);
}

/// The sales of the first part with the addresses of their customers are all such sales, but
/// for those at an address without a listed zip.
proof fn sales_at_listed_zips_are_kept(all: JoinedRows)
    requires
        have_values(all),
    ensures
        has_all_but(
            rows_of_listed_zips(all).sales_with_customers(),
            all.sales_with_customers(),
            lacks_key(addresses_at_listed_zips(all), 0, 2),
        ),
{
    let listed = addresses_at_listed_zips(all);
    let customers = customers_at_listed_zips(all);
    let is_lost_customer = has_key_of_no_row(seq![listed], seq![0usize], seq![1usize]);
    let is_lost_sale = lacks_key(customers, 0, 0);
    let all_sales = sales_on_days(all.sales, all.days);
    rows_with_keys_have_all_but(all.customers, seq![listed], seq![0usize], seq![1usize]);
    sales_to_listed_zips_are_kept(all);
    joined_rows_have_widths(all.addresses, all.sales, all.days, all.customers);
    assert forall|sale: Row, customer: Row|
        #![trigger all_sales.count(sale), all.customers.count(customer)]
        all_sales.count(sale) > 0 && all.customers.count(customer) > 0 && (is_lost_sale(sale)
            || is_lost_customer(customer)) && values_match(sale[0], customer[0]) implies lacks_key(
        listed,
        0,
        2,
    )(seq![sale[1], sale[2], customer[1]]) by {
        pair_left_out_is_at_other_address(all, sale, customer);
    }
    sales_with_customers_have_all_but(
        (sales_on_days(sales_to_listed_zips(all), all.days), all_sales, is_lost_sale),
        (customers, all.customers, is_lost_customer),
        lacks_key(listed, 0, 2),
    );
}

/// An address and a sale to it, of which one is left out, are not a sale to a listed zip: a
/// sale that is left out has the key of no address with a listed zip, so its address is left
/// out too.
proof fn pair_left_out_is_not_to_listed_zip(all: JoinedRows, address: Row, sale: Row)
    requires
        all.addresses.count(address) > 0,
        fails(is_listed_address())(address) || lacks_key(addresses_at_listed_zips(all), 0, 2)(
            sale,
        ),
        values_match(address[0], sale[2]),
    ensures
        fails(is_to_listed_zip())(seq![address[1], address[2], address[3], sale[0], sale[1]]),
{
    let listed = addresses_at_listed_zips(all);
    if passes_all(is_listed_address(), address) {
        assert(listed.count(address) > 0);
        equal_values_have_a_key(listed, 0, address, sale[2]);
        assert(false);
    }
    column_is_passed(address, 3);
    column_is_passed(seq![address[1], address[2], address[3], sale[0], sale[1]], 2);
}

/// The sales of the first part to its addresses are all sales to addresses, but for those
/// that are not to a listed zip.
proof fn sales_to_addresses_at_listed_zips_are_kept(all: JoinedRows)
    requires
        have_values(all),
    ensures
        has_all_but(
            rows_of_listed_zips(all).sales_to_addresses(),
            all.sales_to_addresses(),
            fails(is_to_listed_zip()),
        ),
{
    let kept = rows_of_listed_zips(all);
    let listed = addresses_at_listed_zips(all);
    let is_lost = fails(is_listed_address());
    let is_lost_sale = lacks_key(listed, 0, 2);
    let is_lost_after = fails(is_to_listed_zip());
    let all_sales = all.sales_with_customers();
    filter_has_all_but(all.addresses, is_listed_address());
    sales_at_listed_zips_are_kept(all);
    joined_rows_have_widths(all.addresses, all.sales, all.days, all.customers);
    assert forall|address: Row, sale: Row|
        #![trigger all.addresses.count(address), all_sales.count(sale)]
        all.addresses.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost(address)
            || is_lost_sale(sale)) && values_match(address[0], sale[2]) implies is_lost_after(
        seq![address[1], address[2], address[3], sale[0], sale[1]],
    ) by {
        pair_left_out_is_not_to_listed_zip(all, address, sale);
    }
    sales_to_addresses_have_all_but(
        (listed, all.addresses, is_lost),
        (kept.sales_with_customers(), all_sales, is_lost_sale),
        is_lost_after,
    );
}

/// Every sale that the joins make of the rows of the first part is one to a listed zip.
proof fn kept_sales_are_to_listed_zips(all: JoinedRows, joined: Row)
    requires
        have_values(all),
        rows_of_listed_zips(all).sales_to_addresses().count(joined) > 0,
    ensures
        joined.len() == 5,
        joined[2] == Value::Boolean(true),
{
    let kept = rows_of_listed_zips(all);
    let listed = addresses_at_listed_zips(all);
    joined_rows_have_widths(kept.addresses, kept.sales, kept.days, kept.customers);
    assert forall|address: Row| #[trigger] listed.count(address) > 0 implies address.len() == 4 by {
        assert(all.addresses.count(address) > 0);
    }
    let (address, sale) = find_address_and_sale(listed, kept.sales_with_customers(), joined);
    assert(all.addresses.count(address) > 0);
    assert(passes_all(is_listed_address(), address));
    column_is_passed(address, 3);
}

/// The sales of the first part with the marks of their items are the sales to listed zips of
/// the plan, all of which count.
#[verifier::rlimit(40)]
proof fn sales_to_listed_zips_have_their_items(all: JoinedRows)
    requires
        have_values(all),
    ensures
        rows_of_listed_zips(all).sales_with_items() == filter(
            filter(all.sales_with_items(), is_to_listed_zip()),
            is_counted(),
        ),
{
    let kept = rows_of_listed_zips(all);
    let to_listed = is_to_listed_zip();
    let is_lost = fails(to_listed);
    let no_item_is_lost = |item: Row| false;
    let (kept_sales, all_sales) = (kept.sales_to_addresses(), all.sales_to_addresses());
    let (kept_joined, all_joined) = (kept.sales_with_items(), all.sales_with_items());
    sales_to_addresses_at_listed_zips_are_kept(all);
    joined_rows_have_values(all);
    assert(has_all_but(all.items, all.items, no_item_is_lost));
    assert forall|sale: Row, item: Row|
        #![trigger all_sales.count(sale), all.items.count(item)]
        all_sales.count(sale) > 0 && all.items.count(item) > 0 && (is_lost(sale) || no_item_is_lost(
            item,
        )) && values_match(sale[3], item[0]) implies is_lost(
        seq![sale[0], sale[1], sale[2], sale[4], item[1]],
    ) by {
        column_is_passed(sale, 2);
        column_is_passed(seq![sale[0], sale[1], sale[2], sale[4], item[1]], 2);
    }
    sales_with_items_have_all_but(
        (kept_sales, all_sales, is_lost),
        (all.items, all.items, no_item_is_lost),
        is_lost,
    );
    assert(have_width(kept_sales, 5)) by {
        assert forall|sale: Row| #[trigger] kept_sales.count(sale) > 0 implies sale.len() == 5 by {
            kept_sales_are_to_listed_zips(all, sale);
        }
    }
    assert forall|joined: Row| #[trigger] kept_joined.count(joined) > 0 implies passes_all(
        to_listed,
        joined,
    ) && passes_all(is_counted(), joined) by {
        let (sale, item) = find_sale_and_item(kept_sales, all.items, joined);
        kept_sales_are_to_listed_zips(all, sale);
        column_is_passed(joined, 2);
        sale_to_listed_zip_is_counted(joined);
    }
    passing_rows_are_the_filter(kept_joined, all_joined, to_listed);
    let of_listed = filter(all_joined, to_listed);
    assert(filter(of_listed, is_counted()) =~= of_listed);
}

/// The keys of the items with their marks are the keys of the items.
proof fn marked_items_have_the_keys(items: Rows, ids: Rows)
    requires
        have_width(items, 2),
    ensures
        project(marked_items(items, ids), first_column()) == project(items, first_column()),
{
    let marked = mark_join(items, ids, is_id_of_item());
    assert forall|row: Row| #[trigger] marked.count(row) > 0 implies evaluate_each(
        first_column(),
        evaluate_each(key_and_mark(), row),
    ) == evaluate_each(first_column(), row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(first_column(), evaluate_each(key_and_mark(), row)) =~= evaluate_each(
            first_column(),
            row,
        ));
    }
    rows_can_be_projected_at_once(marked, key_and_mark(), first_column(), first_column());
    assert forall|row: Row| #[trigger] items.count(row) > 0 implies evaluate_each(
        first_column(),
        row.push(find_mark(row, ids, is_id_of_item())),
    ) == evaluate_each(first_column(), row) by {
        reveal_with_fuel(evaluate, 1);
        assert(row.len() == 2);
        assert(evaluate_each(first_column(), row.push(find_mark(row, ids, is_id_of_item())))
            =~= evaluate_each(first_column(), row));
    }
    marked_rows_can_be_projected(items, ids, is_id_of_item(), first_column(), first_column());
}

/// The zips, cities and prices of sales with the marks of their items are those of the join
/// that only reads the keys of the items. `sales` are sales to addresses, and `items` the
/// items without their marks.
proof fn prices_do_not_need_the_marks(sales: Rows, items: Rows, ids: Rows)
    requires
        have_width(sales, 5),
        have_width(items, 2),
    ensures
        project(sales_with_items(sales, marked_items(items, ids)), zip_city_and_price())
            == sales_with_item_keys(sales, project(items, first_column())),
{
    let marked = marked_items(items, ids);
    let pairs = filter(product(sales, marked), is_item_of_sale());
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies evaluate_each(
        zip_city_and_price(),
        evaluate_each(sale_and_item_mark(), pair),
    ) == evaluate_each(zip_city_and_price_of_sale(), pair) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(zip_city_and_price(), evaluate_each(sale_and_item_mark(), pair))
            =~= evaluate_each(zip_city_and_price_of_sale(), pair));
    }
    rows_can_be_projected_at_once(
        pairs,
        sale_and_item_mark(),
        zip_city_and_price(),
        zip_city_and_price_of_sale(),
    );
    projected_rows_have_all_columns(mark_join(items, ids, is_id_of_item()), key_and_mark());
    assert forall|sale: Row, item: Row|
        #![trigger sales.count(sale), marked.count(item)]
        sales.count(sale) > 0 && marked.count(item) > 0 implies select_row(
        is_item_of_sale(),
        zip_city_and_price_of_sale(),
        sale + item,
    ) == select_row(
        is_item_of_sale(),
        zip_city_and_price_of_sale(),
        sale + evaluate_each(first_column(), item),
    ) by {
        let key = evaluate_each(first_column(), item);
        assert(item.len() == 2);
        assert(key.len() == 1 && key[0] == item[0]) by {
            reveal_with_fuel(evaluate, 1);
        }
        sale_and_item_key_are_joined(sale, item);
        sale_and_item_key_are_joined(sale, key);
    }
    join_can_read_projected_rows(
        sales,
        marked,
        (is_item_of_sale(), zip_city_and_price_of_sale()),
        first_column(),
        (is_item_of_sale(), zip_city_and_price_of_sale()),
    );
    marked_items_have_the_keys(items, ids);
}

/// The joins of the plan make of the rows of the first part, with only the keys of the items,
/// the zips, cities and prices of the counted sales to listed zips. `items` are the items
/// without their marks, and `ids` the ids that they are marked with.
pub proof fn rows_of_listed_zips_make_their_prices(all: JoinedRows, items: Rows, ids: Rows)
    requires
        have_values(all),
        have_width(items, 2),
        all.items == marked_items(items, ids),
    ensures
        sales_with_item_keys(
            rows_of_listed_zips(all).sales_to_addresses(),
            project(items, first_column()),
        ) == project(
            filter(filter(all.sales_with_items(), is_to_listed_zip()), is_counted()),
            zip_city_and_price(),
        ),
{
    let kept_sales = rows_of_listed_zips(all).sales_to_addresses();
    sales_to_listed_zips_have_their_items(all);
    assert(have_width(kept_sales, 5)) by {
        assert forall|sale: Row| #[trigger] kept_sales.count(sale) > 0 implies sale.len() == 5 by {
            kept_sales_are_to_listed_zips(all, sale);
        }
    }
    prices_do_not_need_the_marks(kept_sales, items, ids);
}

} // verus!
