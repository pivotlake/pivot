//! The second part of the plan's rows: the sales that are not to a listed address, which only
//! count if their price is high. Only the sales of the quarter with a high price are kept, of
//! the customers those of such a sale, and of the addresses those of such a customer.
//! `rows_of_high_priced_make_the_counted_elsewhere` says that the joins of the plan make of
//! them every counted sale that is not to a listed address.

use super::joined_pairs::{
    joined_rows_have_widths, sales_on_days_have_all_but, sales_to_addresses_have_all_but,
    sales_to_customers_have_all_but,
};
use super::kit_join::values_match;
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_lost_rows::has_all_but;
use super::listed_addresses::lacks_key;
use super::lost_rows_of_both::rows_with_keys_have_all_but;
use super::lost_rows_of_filters::{
    fails, filter_drops_lost_rows, filter_has_all_but, marked_rows_have_all_but,
    more_rows_count_as_lost, projected_rows_have_all_but, rows_are_lost_for_either,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    JoinedRows, address_and_mark, address_and_start_of_zip, is_high_price, is_listed_start,
    listed_starts, marked_addresses, sales_on_days, sales_to_customers,
};
use super::row_values::{
    are_values_of_query, has_low_price, have_values, is_counted_elsewhere, is_high_priced_sale,
    joined_rows_have_values, low_price_elsewhere_is_not_counted, price_is_compared,
};
use sql_semantics::sql::expression::{CompareType, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{find_mark, mark_join};
use sql_semantics::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The sales on a day of the quarter that have a high price.
pub open spec fn sales_with_high_price(all: JoinedRows, constants: Row) -> Rows {
    filter(
        rows_with_keys(all.sales, seq![all.days], seq![0usize], seq![2usize]),
        is_high_priced_sale(constants),
    )
}

/// These sales with their days.
pub open spec fn high_priced_on_days(all: JoinedRows, constants: Row) -> Rows {
    sales_on_days(sales_with_high_price(all, constants), all.days)
}

/// The customers of these sales: those whose key one of the sales has.
pub open spec fn customers_of_high_priced(all: JoinedRows, constants: Row) -> Rows {
    rows_with_keys(
        all.customers,
        seq![high_priced_on_days(all, constants)],
        seq![0usize],
        seq![0usize],
    )
}

/// These sales with the addresses of their customers.
pub open spec fn high_priced_to_customers(all: JoinedRows, constants: Row) -> Rows {
    sales_to_customers(
        customers_of_high_priced(all, constants),
        high_priced_on_days(all, constants),
    )
}

/// Of `addresses`, which do not have their marks yet, those of the customers of these sales.
pub open spec fn addresses_of_high_priced(addresses: Rows, all: JoinedRows, constants: Row) -> Rows {
    rows_with_keys(
        addresses,
        seq![high_priced_to_customers(all, constants)],
        seq![0usize],
        seq![0usize],
    )
}

/// The rows of the second part. `addresses` are the addresses without their marks.
pub open spec fn rows_of_high_priced(
    addresses: Rows,
    all: JoinedRows,
    constants: Row,
    function: PivotFunction,
) -> JoinedRows {
    JoinedRows {
        addresses: marked_addresses(
            addresses_of_high_priced(addresses, all, constants),
            constants,
            function,
        ),
        customers: customers_of_high_priced(all, constants),
        sales: sales_with_high_price(all, constants),
        days: all.days,
    }
}

/// A row that has the key of no row of the only filter lacks a key of these rows.
proof fn row_without_key_lacks_it(rows: Rows, column: usize, row: Row)
    requires
        has_key_of_no_row(seq![rows], seq![0usize], seq![column])(row),
    ensures
        lacks_key(rows, column as int)(row),
{
    let (key_rows, key_columns, filter_columns) = (seq![rows], seq![0usize], seq![column]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            row[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    assert(f == 0);
}

/// The sales with a high price on their days are all sales on the days, but for those whose
/// price is not high.
proof fn high_priced_on_days_are_kept(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        has_all_but(
            high_priced_on_days(all, constants),
            sales_on_days(all.sales, all.days),
            has_low_price(1, constants),
        ),
{
    let (key_rows, key_columns, filter_columns) = (seq![all.days], seq![0usize], seq![2usize]);
    let on_days = rows_with_keys(all.sales, key_rows, key_columns, filter_columns);
    let has_no_day = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let high = is_high_priced_sale(constants);
    let is_lost = |sale: Row| has_no_day(sale) || fails(high)(sale);
    rows_with_keys_have_all_but(all.sales, key_rows, key_columns, filter_columns);
    filter_has_all_but(on_days, high);
    rows_are_lost_for_either(
        sales_with_high_price(all, constants),
        on_days,
        all.sales,
        has_no_day,
        fails(high),
        is_lost,
    );
    assert forall|sale: Row, day: Row|
        #![trigger all.sales.count(sale), all.days.count(day)]
        all.sales.count(sale) > 0 && is_lost(sale) && all.days.count(day) > 0 && values_match(
            sale[2],
            day[0],
        ) implies has_low_price(1, constants)(seq![sale[0], sale[1], day[0]]) by {
        if has_no_day(sale) {
            row_without_key_lacks_it(all.days, 2, sale);
            equal_values_have_a_key(all.days, 0, day, sale[2]);
            assert(false);
        }
        price_is_compared(sale, 1, constants);
        assert(high[0] == is_high_price(1, constants));
        if compare(sale[1], CompareType::Greater, constants[11]) == Value::Boolean(true) {
            assert(passes_all(high, sale));
        }
    }
    sales_on_days_have_all_but(
        sales_with_high_price(all, constants),
        all.sales,
        all.days,
        is_lost,
        has_low_price(1, constants),
    );
}

/// These sales with the addresses of their customers are all sales to customers, but for
/// those whose price is not high.
proof fn high_priced_to_customers_are_kept(all: JoinedRows, constants: Row)
    requires
        have_values(all),
    ensures
        has_all_but(
            high_priced_to_customers(all, constants),
            all.sales_to_customers(),
            has_low_price(1, constants),
        ),
{
    let on_days = high_priced_on_days(all, constants);
    let all_on_days = sales_on_days(all.sales, all.days);
    let is_lost = has_key_of_no_row(seq![on_days], seq![0usize], seq![0usize]);
    let has_low = has_low_price(1, constants);
    rows_with_keys_have_all_but(all.customers, seq![on_days], seq![0usize], seq![0usize]);
    high_priced_on_days_are_kept(all, constants);
    joined_rows_have_widths(all.sales, all.days, all.customers);
    assert forall|customer: Row, sale: Row|
        #![trigger all.customers.count(customer), all_on_days.count(sale)]
        all.customers.count(customer) > 0 && all_on_days.count(sale) > 0 && (is_lost(customer)
            || has_low(sale)) && values_match(customer[0], sale[0]) implies has_low(
        seq![customer[1], sale[1]],
    ) by {
        if !has_low(sale) {
            // The sale is kept, so its customer has the key of a kept sale.
            assert(on_days.count(sale) > 0);
            equal_values_have_a_key(on_days, 0, sale, customer[0]);
            row_without_key_lacks_it(on_days, 0, customer);
            assert(false);
        }
    }
    sales_to_customers_have_all_but(
        (customers_of_high_priced(all, constants), all.customers, is_lost),
        (on_days, all_on_days, has_low),
        has_low,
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
)
    requires
        has_all_but(kept, all, lacks_key(rows, 0)),
    ensures
        has_all_but(
            marked_addresses(kept, constants, function),
            marked_addresses(all, constants, function),
            lacks_key(rows, 0),
        ),
{
    let with_start = address_and_start_of_zip(function);
    let others = list_rows(listed_starts(constants));
    let is_lost = lacks_key(rows, 0);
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

/// The joins of the plan make of the rows of the second part every sale that is counted and
/// not to a listed address: a sale that they do not make has no high price.
pub proof fn rows_of_high_priced_make_the_counted_elsewhere(
    addresses: Rows,
    all: JoinedRows,
    constants: Row,
    function: PivotFunction,
)
    requires
        all.addresses == marked_addresses(addresses, constants, function),
        have_values(all),
        are_values_of_query(constants),
    ensures
        filter(
            rows_of_high_priced(addresses, all, constants, function).sales_to_addresses(),
            is_counted_elsewhere(constants),
        ) == filter(all.sales_to_addresses(), is_counted_elsewhere(constants)),
{
    let kept = rows_of_high_priced(addresses, all, constants, function);
    let to_customers = high_priced_to_customers(all, constants);
    let all_sales = all.sales_to_customers();
    let has_low = has_low_price(1, constants);
    let has_low_after = has_low_price(3, constants);
    let has_no_sale = has_key_of_no_row(seq![to_customers], seq![0usize], seq![0usize]);
    let kept_addresses = addresses_of_high_priced(addresses, all, constants);
    rows_with_keys_have_all_but(addresses, seq![to_customers], seq![0usize], seq![0usize]);
    assert forall|row: Row|
        #![trigger addresses.count(row)]
        addresses.count(row) > 0 && has_no_sale(row) implies lacks_key(to_customers, 0)(row) by {
        row_without_key_lacks_it(to_customers, 0, row);
    }
    more_rows_count_as_lost(kept_addresses, addresses, has_no_sale, lacks_key(to_customers, 0));
    marked_addresses_have_all_but(kept_addresses, addresses, constants, function, to_customers);
    high_priced_to_customers_are_kept(all, constants);
    joined_rows_have_widths(all.sales, all.days, all.customers);
    assert(kept.sales_to_customers() == to_customers);

    // An address and a sale, of which one is left out, are a sale without a high price.
    assert forall|address: Row, sale: Row|
        #![trigger all.addresses.count(address), all_sales.count(sale)]
        all.addresses.count(address) > 0 && all_sales.count(sale) > 0 && (lacks_key(
            to_customers,
            0,
        )(address) || has_low(sale)) && values_match(address[0], sale[0]) implies has_low_after(
        seq![address[1], address[2], address[3], sale[1]],
    ) by {
        if !has_low(sale) {
            // The sale is kept, so its address has the key of a kept sale.
            assert(to_customers.count(sale) > 0);
            equal_values_have_a_key(to_customers, 0, sale, address[0]);
            assert(false);
        }
    }
    sales_to_addresses_have_all_but(
        (kept.addresses, all.addresses, lacks_key(to_customers, 0)),
        (to_customers, all_sales, has_low),
        has_low_after,
    );

    // Such a sale is not counted unless it is to a listed address.
    joined_rows_have_values(all);
    assert forall|joined: Row|
        #![trigger all.sales_to_addresses().count(joined)]
        all.sales_to_addresses().count(joined) > 0 && has_low_after(joined) implies !passes_all(
            is_counted_elsewhere(constants),
            joined,
        ) by {
        low_price_elsewhere_is_not_counted(joined, constants);
    }
    filter_drops_lost_rows(
        kept.sales_to_addresses(),
        all.sales_to_addresses(),
        has_low_after,
        is_counted_elsewhere(constants),
    );
}

} // verus!
