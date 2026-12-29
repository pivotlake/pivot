//! The first part of the plan's rows: the sales to listed addresses. Only the listed addresses
//! are kept, of the customers those at such an address, and of the sales those to such a
//! customer on a day of the quarter. `rows_of_listed_make_the_sales_to_listed` says that the
//! joins of the plan make of them the sales to listed addresses that they make of all rows.

use super::joined_pairs::{
    find_address_and_sale, joined_rows_have_widths, sales_on_days_have_all_but,
    sales_to_addresses_have_all_but, sales_to_customers_have_all_but,
};
use super::kit_join::values_match;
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
    JoinedRows, address_and_mark, addresses_with_marks, is_counted, is_listed_start,
    is_sale_to_address, listed_starts, prices_to_addresses, sales_on_days, sales_to_addresses,
    starts_of_query, zip_and_price, zip_and_price_of_pair, zip_state_mark_and_price,
};
use super::row_values::{
    address_can_be_listed_as_its_marked, are_values_of_query, can_be_listed, have_values,
    is_listed_address, is_marked_listed, is_sale_to_listed, is_text_or_null,
    joined_rows_have_values, marked_is_listed_as_its_address, sale_is_listed_as_its_address,
    sale_to_listed_is_counted,
};
use super::unread_columns::rows_can_be_projected_at_once;
use sql_semantics::sql::join::{find_mark, mark_join, product};
use sql_semantics::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The listed addresses.
pub open spec fn listed_addresses(all: JoinedRows, constants: Row) -> Rows {
    filter(all.addresses, is_listed_address(constants))
}

/// The listed addresses are found among the addresses that can be listed: the marks of those
/// and the filter of the plan give the listed addresses of all. `with_starts` are the addresses
/// with the starts of their zips, and `starts` the texts that the starts are compared with.
pub proof fn listed_are_among_those_that_can_be(with_starts: Rows, starts: Seq<Value>, constants: Row)
    requires
        forall|row: Row| #[trigger]
            with_starts.count(row) > 0 ==> row.len() == 4 && is_text_or_null(row[3]),
        forall|i: int| 0 <= i < starts.len() ==> #[trigger] starts[i] is Text,
        have_same_values(starts, starts_of_query(constants)),
    ensures
        filter(
            addresses_with_marks(filter(with_starts, can_be_listed(starts, constants)), constants),
            is_listed_address(constants),
        ) == filter(addresses_with_marks(with_starts, constants), is_listed_address(constants)),
{
    let can_be = can_be_listed(starts, constants);
    let others = list_rows(listed_starts(constants));
    let kept = filter(with_starts, can_be);
    let is_lost_marked = fails(is_marked_listed(constants));
    let is_lost_address = fails(is_listed_address(constants));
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
        marked_is_listed_as_its_address(marked, constants);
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
        is_listed_address(constants),
    );
}

/// The customers at a listed address: those with the key of one as their address.
pub open spec fn customers_at_listed(all: JoinedRows, constants: Row) -> Rows {
    rows_with_keys(
        all.customers,
        seq![listed_addresses(all, constants)],
        seq![0usize],
        seq![1usize],
    )
}

/// The sales to these customers on the days of the quarter.
pub open spec fn sales_to_listed(all: JoinedRows, constants: Row) -> Rows {
    rows_with_keys(
        all.sales,
        seq![customers_at_listed(all, constants), all.days],
        seq![0usize, 0],
        seq![0usize, 2],
    )
}

/// The rows of the first part.
pub open spec fn rows_of_listed(all: JoinedRows, constants: Row) -> JoinedRows {
    JoinedRows {
        addresses: listed_addresses(all, constants),
        customers: customers_at_listed(all, constants),
        sales: sales_to_listed(all, constants),
        days: all.days,
    }
}

/// True for the rows whose value in `column` is the key of none of `rows`, which have their
/// key in column 0.
pub open spec fn lacks_key(rows: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], rows, 0)
}

/// The sales of the first part on their days are all sales on the days, but for those to
/// customers who are not at a listed address.
proof fn sales_to_listed_are_kept(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        has_all_but(
            sales_on_days(sales_to_listed(all, constants), all.days),
            sales_on_days(all.sales, all.days),
            lacks_key(customers_at_listed(all, constants), 0),
        ),
{
    let customers = customers_at_listed(all, constants);
    let key_rows = seq![customers, all.days];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![0usize, 2];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = lacks_key(customers, 0);
    rows_with_keys_have_all_but(all.sales, key_rows, key_columns, filter_columns);
    assert forall|sale: Row, day: Row|
        #![trigger all.sales.count(sale), all.days.count(day)]
        all.sales.count(sale) > 0 && is_lost(sale) && all.days.count(day) > 0 && values_match(
            sale[2],
            day[0],
        ) implies is_lost_after(seq![sale[0], sale[1], day[0]]) by {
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
        sales_to_listed(all, constants),
        all.sales,
        all.days,
        is_lost,
        is_lost_after,
    );
}

/// A customer and a sale, of which one is left out, are at an address that is not listed: a
/// sale that is left out has the key of no customer at a listed address, so its customer is
/// left out too.
proof fn pair_left_out_is_at_other_address(
    all: JoinedRows,
    constants: Row,
    customer: Row,
    sale: Row,
)
    requires
        all.customers.count(customer) > 0,
        has_key_of_no_row(seq![listed_addresses(all, constants)], seq![0usize], seq![1usize])(
            customer,
        ) || lacks_key(customers_at_listed(all, constants), 0)(sale),
        values_match(customer[0], sale[0]),
    ensures
        lacks_key(listed_addresses(all, constants), 0)(seq![customer[1], sale[1]]),
{
    let listed = listed_addresses(all, constants);
    let customers = customers_at_listed(all, constants);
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

/// The sales of the first part to its customers are all sales to customers, but for those to
/// an address that is not listed.
proof fn sales_to_customers_at_listed_are_kept(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        has_all_but(
            rows_of_listed(all, constants).sales_to_customers(),
            all.sales_to_customers(),
            lacks_key(listed_addresses(all, constants), 0),
        ),
{
    let listed = listed_addresses(all, constants);
    let customers = customers_at_listed(all, constants);
    let is_lost = has_key_of_no_row(seq![listed], seq![0usize], seq![1usize]);
    let is_lost_sale = lacks_key(customers, 0);
    let all_sales = sales_on_days(all.sales, all.days);
    rows_with_keys_have_all_but(all.customers, seq![listed], seq![0usize], seq![1usize]);
    sales_to_listed_are_kept(all, constants);
    joined_rows_have_widths(all.sales, all.days, all.customers);
    assert forall|customer: Row, sale: Row|
        #![trigger all.customers.count(customer), all_sales.count(sale)]
        all.customers.count(customer) > 0 && all_sales.count(sale) > 0 && (is_lost(customer)
            || is_lost_sale(sale)) && values_match(customer[0], sale[0]) implies lacks_key(
        listed,
        0,
    )(seq![customer[1], sale[1]]) by {
        pair_left_out_is_at_other_address(all, constants, customer, sale);
    }
    sales_to_customers_have_all_but(
        (customers, all.customers, is_lost),
        (sales_on_days(sales_to_listed(all, constants), all.days), all_sales, is_lost_sale),
        lacks_key(listed, 0),
    );
}

/// An address and a sale to it, of which one is left out, are not a sale to a listed address:
/// a sale that is left out has the key of no listed address, so its address is left out too.
proof fn pair_left_out_is_not_to_listed(all: JoinedRows, constants: Row, address: Row, sale: Row)
    requires
        all.addresses.count(address) > 0,
        fails(is_listed_address(constants))(address) || lacks_key(
            listed_addresses(all, constants),
            0,
        )(sale),
        values_match(address[0], sale[0]),
    ensures
        fails(is_sale_to_listed(constants))(seq![address[1], address[2], address[3], sale[1]]),
{
    let listed = listed_addresses(all, constants);
    if passes_all(is_listed_address(constants), address) {
        assert(listed.count(address) > 0);
        equal_values_have_a_key(listed, 0, address, sale[0]);
        assert(false);
    }
    sale_is_listed_as_its_address(
        address,
        seq![address[1], address[2], address[3], sale[1]],
        constants,
    );
}

/// The sales of the first part to its addresses are all sales to addresses, but for those
/// that are not to a listed address.
proof fn sales_to_listed_addresses_are_kept(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        has_all_but(
            rows_of_listed(all, constants).sales_to_addresses(),
            all.sales_to_addresses(),
            fails(is_sale_to_listed(constants)),
        ),
{
    let kept = rows_of_listed(all, constants);
    let listed = listed_addresses(all, constants);
    let is_lost = fails(is_listed_address(constants));
    let is_lost_sale = lacks_key(listed, 0);
    let is_lost_after = fails(is_sale_to_listed(constants));
    let all_sales = all.sales_to_customers();
    filter_has_all_but(all.addresses, is_listed_address(constants));
    sales_to_customers_at_listed_are_kept(all, constants);
    joined_rows_have_widths(all.sales, all.days, all.customers);
    assert forall|address: Row, sale: Row|
        #![trigger all.addresses.count(address), all_sales.count(sale)]
        all.addresses.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost(address)
            || is_lost_sale(sale)) && values_match(address[0], sale[0]) implies is_lost_after(
        seq![address[1], address[2], address[3], sale[1]],
    ) by {
        pair_left_out_is_not_to_listed(all, constants, address, sale);
    }
    sales_to_addresses_have_all_but(
        (listed, all.addresses, is_lost),
        (kept.sales_to_customers(), all_sales, is_lost_sale),
        is_lost_after,
    );
}

/// Every sale that the joins make of the rows of the first part is one to a listed address.
proof fn kept_sales_are_to_listed(all: JoinedRows, constants: Row, joined: Row)
    requires
        have_values(all),
        rows_of_listed(all, constants).sales_to_addresses().count(joined) > 0,
    ensures
        passes_all(is_sale_to_listed(constants), joined),
{
    let kept = rows_of_listed(all, constants);
    let listed = listed_addresses(all, constants);
    joined_rows_have_widths(kept.sales, kept.days, kept.customers);
    assert forall|address: Row| #[trigger] listed.count(address) > 0 implies address.len() == 4 by {
        assert(all.addresses.count(address) > 0);
    }
    let (address, sale) = find_address_and_sale(listed, kept.sales_to_customers(), joined);
    assert(all.addresses.count(address) > 0);
    assert(passes_all(is_listed_address(constants), address));
    sale_is_listed_as_its_address(address, joined, constants);
}

/// The joins of the plan make of the rows of the first part the sales to listed addresses.
pub proof fn rows_of_listed_make_the_sales_to_listed(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        rows_of_listed(all, constants).sales_to_addresses() == filter(
            all.sales_to_addresses(),
            is_sale_to_listed(constants),
        ),
{
    let kept = rows_of_listed(all, constants);
    let to_listed = is_sale_to_listed(constants);
    sales_to_listed_addresses_are_kept(all, constants);
    assert forall|joined: Row| #[trigger]
        kept.sales_to_addresses().count(joined) > 0 implies passes_all(to_listed, joined) by {
        kept_sales_are_to_listed(all, constants, joined);
    }
    passing_rows_are_the_filter(kept.sales_to_addresses(), all.sales_to_addresses(), to_listed);
}

/// Every sale that the joins make of the rows of the first part is counted: the filter of the
/// plan keeps them all.
pub proof fn sales_to_listed_are_all_counted(all: JoinedRows, constants: Row)
    requires
        have_values(all),
        are_values_of_query(constants),
    ensures
        filter(rows_of_listed(all, constants).sales_to_addresses(), is_counted(constants))
            == rows_of_listed(all, constants).sales_to_addresses(),
{
    let joined_rows = rows_of_listed(all, constants).sales_to_addresses();
    let counted = filter(joined_rows, is_counted(constants));
    rows_of_listed_make_the_sales_to_listed(all, constants);
    joined_rows_have_values(all);
    filter_has_all_but(joined_rows, is_counted(constants));
    assert forall|joined: Row| counted.count(joined) == joined_rows.count(joined) by {
        if joined_rows.count(joined) > counted.count(joined) {
            assert(all.sales_to_addresses().count(joined) > 0);
            kept_sales_are_to_listed(all, constants, joined);
            sale_to_listed_is_counted(joined, constants);
            assert(fails(is_counted(constants))(joined));
        }
    }
    assert(counted =~= joined_rows);
}

/// The zips and the prices of the sales to the addresses are the zips and the prices that a
/// join makes which keeps only these two columns.
pub proof fn prices_are_of_sales_to_addresses(addresses: Rows, sales: Rows)
    ensures
        project(sales_to_addresses(addresses, sales), zip_and_price()) == prices_to_addresses(
            addresses,
            sales,
        ),
{
    let pairs = filter(product(addresses, sales), is_sale_to_address());
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies evaluate_each(
        zip_and_price(),
        evaluate_each(zip_state_mark_and_price(), pair),
    ) == evaluate_each(zip_and_price_of_pair(), pair) by {
        assert(evaluate_each(zip_and_price(), evaluate_each(zip_state_mark_and_price(), pair))
            =~= evaluate_each(zip_and_price_of_pair(), pair));
    }
    rows_can_be_projected_at_once(
        pairs,
        zip_state_mark_and_price(),
        zip_and_price(),
        zip_and_price_of_pair(),
    );
}

} // verus!
