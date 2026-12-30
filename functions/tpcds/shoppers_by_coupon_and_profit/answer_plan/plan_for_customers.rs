//! The plan for some of the customers: the rows that it returns if its last join is given only
//! these customers. The chain that finds them does not add up every ticket: its scan of the
//! sales is also given the customers and only sends the sales to one of them. A ticket is of one
//! customer, so the tickets of these customers are added up from all of their sales, and the
//! tickets that are missing are of customers that the last join does not have.

use super::column_values::{
    aggregated_are_wide, all_are_wide, all_have, find_sides_of_pair, projected_are_wide,
};
use super::group_lost_rows::find_source_of_projected_row;
use super::kit_distinct_keys::has_each_key_once;
use super::kit_lost_rows::{has_all_but, join_has_all_but, join_with_lost_has_all_but};
use super::lost_by_column::{aggregated_lose, is_lost_at};
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    all_sales, has_wanted_employees, is_customer_of_ticket, key_and_city, key_employees_and_city,
    names_city_and_sums, sale_after_household, sales_in_stores, sums_of_amounts,
    ticket_and_names, ticket_customer_address_and_city, tickets, wanted_households, wanted_sales,
    wanted_stores, wanted_days, is_household_of_sale,
};
use super::sales_joined_once::{
    city_and_scanned_sale, is_read_sale, is_store_of_scanned_sale, keys_of_scan, sales_with_keys,
    sales_with_keys_in_stores_are_wanted,
};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a value that is equal to the key of one of `customers`.
pub open spec fn is_key_among(customers: Rows) -> spec_fn(Value) -> bool {
    |value: Value| is_equal_to_a_key(value, customers, 0)
}

/// The rows with the keys that the scan of the sales looks for when it is also given
/// customers: these customers, and then the days, the households and the stores. The customers
/// come first because the fewest sales have the key of one of them.
pub open spec fn keys_of_scan_for(tables: Seq<Rows>, constants: Row, customers: Rows) -> Seq<Rows> {
    seq![customers] + keys_of_scan(tables, constants)
}

/// The sales that the scan sends when it is also given customers: those with the key of one of
/// the customers, one of the days, one of the households and one of the stores.
pub open spec fn sales_to(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    rows_with_keys(
        all_sales(tables),
        keys_of_scan_for(tables, constants, customers),
        seq![0usize, 0usize, 0usize, 0usize],
        seq![4usize, 0usize, 2usize, 1usize],
    )
}

/// The sales that the plan asks for, of those only the ones to one of the customers.
pub open spec fn wanted_sales_to(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    wanted_sales(tables, constants).filter(|sale: Row| is_key_among(customers)(sale[2]))
}

/// The tickets with the names of their customers, if the join is given `customers`.
pub open spec fn tickets_of(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    project(
        filter(product(tickets(tables, constants), customers), is_customer_of_ticket()),
        ticket_and_names(),
    )
}

/// The rows of the plan before they are sorted, if its last join is given `customers`.
pub open spec fn shoppers_among(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
) -> Rows {
    project(tickets_of(tables, constants, customers), names_city_and_sums(functions))
}

/// The scan that is also given customers sends the sales that the scan without them sends,
/// of those only the ones to one of the customers.
proof fn scan_with_customers_sends_their_sales(tables: Seq<Rows>, constants: Row, customers: Rows)
    ensures
        sales_to(tables, constants, customers) == sales_with_keys(tables, constants).filter(
            |sale: Row| is_key_among(customers)(sale[4]),
        ),
{
    let sales = all_sales(tables);
    let keys = keys_of_scan(tables, constants);
    let more_keys = keys_of_scan_for(tables, constants, customers);
    let (key_columns, filter_columns) = (
        seq![0usize, 0usize, 0usize],
        seq![0usize, 2usize, 1usize],
    );
    let (more_key_columns, more_filter_columns) = (
        seq![0usize, 0usize, 0usize, 0usize],
        seq![4usize, 0usize, 2usize, 1usize],
    );
    let lacks_a_key = has_key_of_no_row(keys, key_columns, filter_columns);
    let lacks_one_of_more = has_key_of_no_row(more_keys, more_key_columns, more_filter_columns);
    let is_to_one = |sale: Row| is_key_among(customers)(sale[4]);
    assert forall|sale: Row| #[trigger]
        lacks_one_of_more(sale) == (lacks_a_key(sale) || !is_to_one(sale)) by {
        if lacks_a_key(sale) {
            let f = choose|f: int|
                0 <= f < keys.len() && !is_equal_to_a_key(
                    sale[filter_columns[f] as int],
                    #[trigger] keys[f],
                    key_columns[f] as int,
                );
            assert(more_keys[f + 1] == keys[f]);
            assert(more_filter_columns[f + 1] == filter_columns[f]);
            assert(more_key_columns[f + 1] == key_columns[f]);
        }
        if !is_to_one(sale) {
            assert(more_keys[0] == customers);
            assert(!is_equal_to_a_key(
                sale[more_filter_columns[0] as int],
                more_keys[0],
                more_key_columns[0] as int,
            ));
        }
        if lacks_one_of_more(sale) {
            let f = choose|f: int|
                0 <= f < more_keys.len() && !is_equal_to_a_key(
                    sale[more_filter_columns[f] as int],
                    #[trigger] more_keys[f],
                    more_key_columns[f] as int,
                );
            if f > 0 {
                assert(more_keys[f] == keys[f - 1]);
                assert(more_filter_columns[f] == filter_columns[f - 1]);
                assert(more_key_columns[f] == key_columns[f - 1]);
                assert(!is_equal_to_a_key(
                    sale[filter_columns[f - 1] as int],
                    keys[f - 1],
                    key_columns[f - 1] as int,
                ));
                assert(lacks_a_key(sale));
            } else {
                assert(more_keys[0] == customers);
                assert(!is_to_one(sale));
            }
        }
    }
    assert(sales_to(tables, constants, customers) =~= sales_with_keys(tables, constants).filter(
        is_to_one,
    ));
}

/// The join of the stores with the sales that the scan sends when it is also given customers
/// returns the sales that the plan asks for, of those only the ones to one of the customers,
/// if each day and each household that is asked for is there once.
pub proof fn sales_to_customers_in_stores_are_wanted(
    tables: Seq<Rows>,
    constants: Row,
    customers: Rows,
)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        project(
            filter(
                product(wanted_stores(tables, constants), sales_to(tables, constants, customers)),
                is_store_of_scanned_sale(),
            ),
            city_and_scanned_sale(),
        ) == wanted_sales_to(tables, constants, customers),
{
    let stores = wanted_stores(tables, constants);
    let scanned = sales_with_keys(tables, constants);
    let kept = sales_to(tables, constants, customers);
    let wanted = wanted_sales(tables, constants);
    let is_kept = is_key_among(customers);
    let (is_lost, is_lost_after) = (is_lost_at(4, is_kept), is_lost_at(2, is_kept));
    let (conditions, outputs) = (is_store_of_scanned_sale(), city_and_scanned_sale());
    scan_with_customers_sends_their_sales(tables, constants, customers);
    assert(has_all_but(kept, scanned, is_lost));
    projected_are_wide(
        filter(project(tables[0], key_employees_and_city()), has_wanted_employees(constants)),
        key_and_city(),
    );
    assert(all_are_wide(stores, 2));
    assert forall|store: Row, sale: Row|
        #![trigger stores.count(store), scanned.count(sale)]
        scanned.count(sale) > 0 && is_lost(sale) && stores.count(store) > 0 && passes_all(
            conditions,
            store + sale,
        ) implies is_lost_after(evaluate_each(outputs, store + sale)) by {
        let pair = store + sale;
        assert(store.len() == 2);
        assert(pair[6] == sale[4]);
        assert(evaluate_each(outputs, pair)[2] == evaluate(outputs[2], pair));
    }
    join_with_lost_has_all_but(stores, kept, scanned, conditions, outputs, is_lost, is_lost_after);
    sales_with_keys_in_stores_are_wanted(tables, constants);
    let pairs = filter(product(stores, kept), conditions);
    let joined = project(pairs, outputs);
    assert(has_all_but(joined, wanted, is_lost_after));
    assert forall|row: Row| #[trigger] joined.count(row) > 0 implies is_kept(row[2]) by {
        let pair = find_source_of_projected_row(pairs, outputs, row);
        assert(product(stores, kept).count(pair) > 0);
        let sides = find_sides_of_pair(stores, kept, pair);
        assert(stores.count(sides.0) > 0);
        assert(sides.0.len() == 2);
        assert(scanned.count(sides.1) > 0);
        assert(is_kept(sides.1[4]));
        assert(pair[6] == sides.1[4]);
        assert(row[2] == evaluate(outputs[2], pair));
    }
    let wanted_to = wanted_sales_to(tables, constants, customers);
    assert forall|row: Row| joined.count(row) == wanted_to.count(row) by {
        if is_kept(row[2]) {
            assert(joined.count(row) <= wanted.count(row));
            if wanted.count(row) > joined.count(row) {
                assert(is_lost_after(row));
            }
        } else {
            if joined.count(row) > 0 {
                assert(is_kept(row[2]));
            }
        }
    }
    assert(joined =~= wanted_to);
}

/// The tickets that are added up from the sales to the customers alone get the same names as
/// all the tickets of the plan: a ticket that is missing is of none of the customers.
pub proof fn tickets_of_customers_get_the_same_names(
    tables: Seq<Rows>,
    constants: Row,
    customers: Rows,
)
    requires
        all_are_wide(customers, 3),
    ensures
        project(
            filter(
                product(
                    aggregate(
                        wanted_sales_to(tables, constants, customers),
                        ticket_customer_address_and_city(),
                        sums_of_amounts(),
                    ),
                    customers,
                ),
                is_customer_of_ticket(),
            ),
            ticket_and_names(),
        ) == tickets_of(tables, constants, customers),
{
    let wanted = wanted_sales(tables, constants);
    let kept = wanted_sales_to(tables, constants, customers);
    let is_kept = is_key_among(customers);
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    projected_are_wide(
        filter(
            product(sales_in_stores(tables, constants), wanted_households(tables, constants)),
            is_household_of_sale(),
        ),
        sale_after_household(),
    );
    assert(all_are_wide(wanted, 7));
    assert(has_all_but(kept, wanted, is_lost_at(2, is_kept)));
    assert(all_have(kept, 2, is_kept)) by {
        assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 2 < row.len()
            && is_kept(row[2]) by {
            assert(wanted.count(row) > 0);
        }
    }
    aggregated_lose(kept, wanted, groups, sums, 2, 1, is_kept);
    let (some, all) = (aggregate(kept, groups, sums), tickets(tables, constants));
    let is_lost = is_lost_at(1, is_kept);
    let is_never_lost = |row: Row| false;
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    aggregated_are_wide(wanted, groups, sums);
    assert forall|ticket: Row, customer: Row|
        #![trigger all.count(ticket), customers.count(customer)]
        all.count(ticket) > 0 && is_lost(ticket) && customers.count(customer) > 0 && passes_all(
            conditions,
            ticket + customer,
        ) implies is_never_lost(evaluate_each(outputs, ticket + customer)) by {
        let pair = ticket + customer;
        assert(ticket.len() == 6 && customer.len() == 3);
        assert(pair[1] == ticket[1] && pair[6] == customer[0]);
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(conditions[0], pair) == Value::Boolean(true));
        assert(are_equal(customer[0], ticket[1]));
        equal_values_have_a_key(customers, 0, customer, ticket[1]);
    }
    join_has_all_but(some, all, customers, conditions, outputs, is_lost, is_never_lost);
    let (joined, all_joined) = (
        project(filter(product(some, customers), conditions), outputs),
        project(filter(product(all, customers), conditions), outputs),
    );
    assert forall|row: Row| joined.count(row) == all_joined.count(row) by {
        assert(joined.count(row) <= all_joined.count(row));
        if all_joined.count(row) > joined.count(row) {
            assert(is_never_lost(row));
        }
    }
    assert(joined =~= all_joined);
}

/// The rows with the keys that the scan looks for, with the stores first and then the
/// customers. That is the order if there are few stores.
pub open spec fn keys_with_stores_first(
    tables: Seq<Rows>,
    constants: Row,
    customers: Rows,
) -> Seq<Rows> {
    seq![
        wanted_stores(tables, constants),
        customers,
        wanted_days(tables, constants),
        wanted_households(tables, constants),
    ]
}

/// The scan sends the same sales whichever keys it looks for first.
pub proof fn stores_can_come_first(tables: Seq<Rows>, constants: Row, customers: Rows)
    ensures
        rows_with_keys(
            all_sales(tables),
            keys_with_stores_first(tables, constants, customers),
            seq![0usize, 0usize, 0usize, 0usize],
            seq![1usize, 4usize, 0usize, 2usize],
        ) == sales_to(tables, constants, customers),
{
    let sales = all_sales(tables);
    let keys = keys_of_scan_for(tables, constants, customers);
    let moved_keys = keys_with_stores_first(tables, constants, customers);
    let key_columns = seq![0usize, 0usize, 0usize, 0usize];
    let filter_columns = seq![4usize, 0usize, 2usize, 1usize];
    let moved_filter_columns = seq![1usize, 4usize, 0usize, 2usize];
    let lacks_a_key = has_key_of_no_row(keys, key_columns, filter_columns);
    let lacks_a_moved_key = has_key_of_no_row(moved_keys, key_columns, moved_filter_columns);
    assert(keys[0] == moved_keys[1]);
    assert(keys[1] == moved_keys[2]);
    assert(keys[2] == moved_keys[3]);
    assert(keys[3] == moved_keys[0]);
    assert forall|sale: Row| #[trigger] lacks_a_moved_key(sale) == lacks_a_key(sale) by {
        let lacks = |f: int|
            !is_equal_to_a_key(
                sale[filter_columns[f] as int],
                keys[f],
                key_columns[f] as int,
            );
        assert(lacks_a_key(sale) == (lacks(0) || lacks(1) || lacks(2) || lacks(3))) by {
            if lacks_a_key(sale) {
                let f = choose|f: int|
                    0 <= f < keys.len() && !is_equal_to_a_key(
                        sale[filter_columns[f] as int],
                        #[trigger] keys[f],
                        key_columns[f] as int,
                    );
                assert(lacks(f));
                assert(f == 0 || f == 1 || f == 2 || f == 3);
            }
        }
        assert(lacks_a_moved_key(sale) == (lacks(0) || lacks(1) || lacks(2) || lacks(3))) by {
            let is_moved_missing = |f: int|
                !is_equal_to_a_key(
                    sale[moved_filter_columns[f] as int],
                    moved_keys[f],
                    key_columns[f] as int,
                );
            assert(is_moved_missing(0) == lacks(3));
            assert(is_moved_missing(1) == lacks(0));
            assert(is_moved_missing(2) == lacks(1));
            assert(is_moved_missing(3) == lacks(2));
            if lacks_a_moved_key(sale) {
                let f = choose|f: int|
                    0 <= f < moved_keys.len() && !is_equal_to_a_key(
                        sale[moved_filter_columns[f] as int],
                        #[trigger] moved_keys[f],
                        key_columns[f] as int,
                    );
                assert(is_moved_missing(f));
                assert(f == 0 || f == 1 || f == 2 || f == 3);
            }
        }
    }
    assert(rows_with_keys(sales, moved_keys, key_columns, moved_filter_columns) =~= sales_to(
        tables,
        constants,
        customers,
    ));
}

} // verus!
