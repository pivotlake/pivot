//! The plan for some of the sales and some of the customers.
//!
//! The first run is for the customers without names alone. Its scan of the sales is also given
//! these customers and only sends the sales to one of them. A ticket is of one customer, so the
//! tickets of these customers are added up from all of their sales, and the tickets that are
//! missing are of customers that the join with the customers does not have.
//!
//! The addresses, and the customers of the second run, are read by the keys that the other side
//! of their join has. A row that is left out has a key that no row of the other side has.

use super::column_values::{
    all_are_wide, all_have, aggregated_are_wide, joined_have_of_second, projected_are_wide,
    projected_have,
};
use super::fallback_gate::c;
use super::group_lost_rows::aggregate_returns_row_of_each_group;
use super::kit_lost_rows::{has_all_but, is_never_lost, join_has_all_but, join_with_lost_has_all_but};
use super::lost_by_column::{aggregated_lose, is_lost_at};
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    all_addresses, all_customers, all_sales, city_and_sale, customer_and_ticket,
    is_address_of_sale, is_current_address_elsewhere, is_customer_of_ticket,
    names_cities_ticket_and_sums, shoppers, sums_of_amounts, ticket_and_current_city,
    ticket_customer_address_and_city, wanted_days, wanted_households, wanted_sales, wanted_stores,
};
use super::scanned_sales::{
    columns_of_wanted_sale, is_read_sale, keys_of_scan, sales_with_keys, sales_with_keys_are_wanted,
};
use super::kit_distinct_keys::has_each_key_once;
use sql_semantics::facts::joined_rows::product_with_nothing;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a value that is equal to the key of one of `customers`.
pub open spec fn is_key_among(customers: Rows) -> spec_fn(Value) -> bool {
    |value: Value| is_equal_to_a_key(value, customers, 0)
}

/// The rows with the keys that the scan of the sales looks for when it is also given customers.
pub open spec fn keys_of_scan_for(tables: Seq<Rows>, constants: Row, customers: Rows) -> Seq<Rows> {
    seq![
        wanted_stores(tables, constants),
        customers,
        wanted_days(tables, constants),
        wanted_households(tables, constants),
    ]
}

/// The sales that the scan sends when it is also given customers.
pub open spec fn sales_to(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    rows_with_keys(
        all_sales(tables),
        keys_of_scan_for(tables, constants, customers),
        seq![0usize, 0usize, 0usize, 0usize],
        seq![1usize, 5usize, 0usize, 2usize],
    )
}

/// The sales that the plan asks for, of those only the ones to one of the customers.
pub open spec fn wanted_sales_to(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    wanted_sales(tables, constants).filter(|sale: Row| is_key_among(customers)(sale[2]))
}

/// The sales with the city that they were bought in.
pub open spec fn with_city(tables: Seq<Rows>, sales: Rows) -> Rows {
    project(filter(product(all_addresses(tables, 1), sales), is_address_of_sale()), city_and_sale())
}

/// The tickets of the plan if it is given only these sales.
pub open spec fn tickets_from(tables: Seq<Rows>, sales: Rows) -> Rows {
    aggregate(with_city(tables, sales), ticket_customer_address_and_city(), sums_of_amounts())
}

/// The tickets with their customers, if the plan is given only these.
pub open spec fn with_customers(tickets: Rows, customers: Rows) -> Rows {
    project(filter(product(customers, tickets), is_customer_of_ticket()), customer_and_ticket())
}

/// The tickets that were bought away from home, if the plan is given only these tickets and
/// customers.
pub open spec fn away_from_home(tables: Seq<Rows>, tickets: Rows, customers: Rows) -> Rows {
    project(
        filter(
            product(with_customers(tickets, customers), all_addresses(tables, 6)),
            is_current_address_elsewhere(),
        ),
        ticket_and_current_city(),
    )
}

/// The rows of the plan before they are sorted, if it is given only these tickets and customers.
pub open spec fn shoppers_from(tables: Seq<Rows>, tickets: Rows, customers: Rows) -> Rows {
    project(away_from_home(tables, tickets, customers), names_cities_ticket_and_sums())
}

/// The rows of the plan before they are sorted, if its join with the customers is given only
/// `customers`.
pub open spec fn shoppers_among(tables: Seq<Rows>, constants: Row, customers: Rows) -> Rows {
    shoppers_from(tables, tickets_from(tables, wanted_sales(tables, constants)), customers)
}

/// The sales of the second run: those of the plan if it is needed, and else none.
pub open spec fn wanted_sales_if(tables: Seq<Rows>, constants: Row, is_needed: bool) -> Rows {
    if is_needed {
        wanted_sales(tables, constants)
    } else {
        Multiset::empty()
    }
}

/// The days of the second run: those of the plan if it is needed, and else none.
pub open spec fn wanted_days_if(tables: Seq<Rows>, constants: Row, is_needed: bool) -> Rows {
    if is_needed {
        wanted_days(tables, constants)
    } else {
        Multiset::empty()
    }
}

/// The sales that the scan of the second run sends.
pub open spec fn sales_with_keys_if(tables: Seq<Rows>, constants: Row, is_needed: bool) -> Rows {
    rows_with_keys(
        all_sales(tables),
        keys_of_second_scan(tables, constants, is_needed),
        seq![0usize, 0usize, 0usize],
        seq![1usize, 0usize, 2usize],
    )
}

/// The rows with the keys that the scan of the second run looks for.
pub open spec fn keys_of_second_scan(
    tables: Seq<Rows>,
    constants: Row,
    is_needed: bool,
) -> Seq<Rows> {
    seq![
        wanted_stores(tables, constants),
        wanted_days_if(tables, constants, is_needed),
        wanted_households(tables, constants),
    ]
}

/// The plan for all customers is the plan.
pub proof fn all_customers_have_all_shoppers(tables: Seq<Rows>, constants: Row)
    ensures
        shoppers_among(tables, constants, all_customers(tables)) == shoppers(tables, constants),
{
}

/// Rows that are kept by one of their columns are the same before and after a projection that
/// keeps the column.
proof fn rows_are_kept_before_projection(
    rows: Rows,
    outputs: Seq<Expression>,
    column: int,
    result_column: int,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        0 <= result_column < outputs.len(),
        outputs[result_column] == Expression::Column(column),
    ensures
        project(rows.filter(|row: Row| is_kept(row[column])), outputs) == project(
            rows,
            outputs,
        ).filter(|row: Row| is_kept(row[result_column])),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    let is_before = |row: Row| is_kept(row[column]);
    let is_after = |row: Row| is_kept(row[result_column]);
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(rows.filter(is_before) =~= nothing);
        assert(project(nothing, outputs) == nothing);
        assert(nothing.filter(is_after) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rest.insert(row) =~= rows);
        rows_are_kept_before_projection(rest, outputs, column, result_column, is_kept);
        let result = evaluate_each(outputs, row);
        assert(result[result_column] == evaluate(outputs[result_column], row));
        assert(evaluate(outputs[result_column], row) == row[column]);
        project_adds_a_row(rest, outputs, row);
        if is_kept(row[column]) {
            assert(rows.filter(is_before) =~= rest.filter(is_before).insert(row));
            project_adds_a_row(rest.filter(is_before), outputs, row);
            assert(project(rest, outputs).insert(result).filter(is_after) =~= project(
                rest,
                outputs,
            ).filter(is_after).insert(result));
        } else {
            assert(rows.filter(is_before) =~= rest.filter(is_before));
            assert(project(rest, outputs).insert(result).filter(is_after) =~= project(
                rest,
                outputs,
            ).filter(is_after));
        }
    }
}

/// The scan that is also given customers sends the sales that the scan without them sends,
/// of those only the ones to one of the customers.
proof fn scan_with_customers_sends_their_sales(tables: Seq<Rows>, constants: Row, customers: Rows)
    ensures
        sales_to(tables, constants, customers) == sales_with_keys(tables, constants).filter(
            |sale: Row| is_key_among(customers)(sale[5]),
        ),
{
    let keys = keys_of_scan(tables, constants);
    let more_keys = keys_of_scan_for(tables, constants, customers);
    let (key_columns, filter_columns) = (
        seq![0usize, 0usize, 0usize],
        seq![1usize, 0usize, 2usize],
    );
    let (more_key_columns, more_filter_columns) = (
        seq![0usize, 0usize, 0usize, 0usize],
        seq![1usize, 5usize, 0usize, 2usize],
    );
    let lacks_a_key = has_key_of_no_row(keys, key_columns, filter_columns);
    let lacks_one_of_more = has_key_of_no_row(more_keys, more_key_columns, more_filter_columns);
    let is_to_one = |sale: Row| is_key_among(customers)(sale[5]);
    assert(more_keys[0] == keys[0] && more_keys[1] == customers);
    assert(more_keys[2] == keys[1] && more_keys[3] == keys[2]);
    assert forall|sale: Row| #[trigger]
        lacks_one_of_more(sale) == (lacks_a_key(sale) || !is_to_one(sale)) by {
        let finds_key = |f: int|
            is_equal_to_a_key(
                sale[more_filter_columns[f] as int],
                more_keys[f],
                more_key_columns[f] as int,
            );
        assert(lacks_one_of_more(sale) == !(finds_key(0) && finds_key(1) && finds_key(2) && finds_key(3))) by {
            if lacks_one_of_more(sale) {
                let f = choose|f: int|
                    0 <= f < more_keys.len() && !is_equal_to_a_key(
                        sale[more_filter_columns[f] as int],
                        #[trigger] more_keys[f],
                        more_key_columns[f] as int,
                    );
                assert(!finds_key(f));
                assert(f == 0 || f == 1 || f == 2 || f == 3);
            }
        }
        assert(lacks_a_key(sale) == !(finds_key(0) && finds_key(2) && finds_key(3))) by {
            if lacks_a_key(sale) {
                let f = choose|f: int|
                    0 <= f < keys.len() && !is_equal_to_a_key(
                        sale[filter_columns[f] as int],
                        #[trigger] keys[f],
                        key_columns[f] as int,
                    );
                assert(f == 0 || f == 1 || f == 2);
            }
            if !finds_key(0) {
                assert(!is_equal_to_a_key(sale[filter_columns[0] as int], keys[0], 0));
            }
            if !finds_key(2) {
                assert(!is_equal_to_a_key(sale[filter_columns[1] as int], keys[1], 0));
            }
            if !finds_key(3) {
                assert(!is_equal_to_a_key(sale[filter_columns[2] as int], keys[2], 0));
            }
        }
        assert(is_to_one(sale) == finds_key(1));
    }
    assert(sales_to(tables, constants, customers) =~= sales_with_keys(tables, constants).filter(
        is_to_one,
    ));
}

/// The columns that the plan asks for of the sales that the scan sends when it is also given
/// customers are the sales of the plan to these customers.
pub proof fn sales_to_customers_are_wanted(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        has_each_key_once(wanted_stores(tables, constants), 0),
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        project(sales_to(tables, constants, customers), read_columns(columns_of_wanted_sale()))
            == wanted_sales_to(tables, constants, customers),
{
    let outputs = read_columns(columns_of_wanted_sale());
    let is_kept = is_key_among(customers);
    scan_with_customers_sends_their_sales(tables, constants, customers);
    sales_with_keys_are_wanted(tables, constants);
    assert(outputs[2] == Expression::Column(columns_of_wanted_sale()[2] as int));
    rows_are_kept_before_projection(sales_with_keys(tables, constants), outputs, 5, 2, is_kept);
}

/// The columns that the plan asks for of the sales that the scan of the second run sends.
pub proof fn sales_of_second_scan_are_wanted(tables: Seq<Rows>, constants: Row, is_needed: bool)
    requires
        has_each_key_once(wanted_days_if(tables, constants, is_needed), 0),
        has_each_key_once(wanted_stores(tables, constants), 0),
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        project(
            sales_with_keys_if(tables, constants, is_needed),
            read_columns(columns_of_wanted_sale()),
        ) == wanted_sales_if(tables, constants, is_needed),
{
    let keys = keys_of_second_scan(tables, constants, is_needed);
    if is_needed {
        assert(keys =~= keys_of_scan(tables, constants));
        sales_with_keys_are_wanted(tables, constants);
    } else {
        let sent = sales_with_keys_if(tables, constants, is_needed);
        let none = Multiset::<Row>::empty();
        let (key_columns, filter_columns) = (
            seq![0usize, 0usize, 0usize],
            seq![1usize, 0usize, 2usize],
        );
        assert forall|sale: Row| #[trigger] sent.count(sale) == 0 by {
            assert(keys[1] == none);
            assert(!is_equal_to_a_key(sale[filter_columns[1] as int], keys[1], 0));
            assert(has_key_of_no_row(keys, key_columns, filter_columns)(sale));
        }
        assert(sent =~= none);
        assert(project(none, read_columns(columns_of_wanted_sale())) == none);
    }
}

/// Without sales there are no tickets, and no shoppers.
pub proof fn no_sales_have_no_shoppers(tables: Seq<Rows>, customers: Rows)
    ensures
        shoppers_from(tables, tickets_from(tables, Multiset::empty()), customers) == Multiset::<
            Row,
        >::empty(),
{
    let none = Multiset::<Row>::empty();
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    product_with_nothing(all_addresses(tables, 1));
    assert(filter(none, is_address_of_sale()) =~= none);
    assert(project(none, city_and_sale()) == none);
    let tickets = tickets_from(tables, none);
    assert(tickets == aggregate(none, groups, sums));
    assert forall|row: Row| #[trigger] tickets.count(row) == 0 by {
        aggregate_returns_row_of_each_group(none, groups, sums, row);
    }
    assert(tickets =~= none);
    product_with_nothing(customers);
    assert(filter(none, is_customer_of_ticket()) =~= none);
    assert(project(none, customer_and_ticket()) == none);
    assert(product(none, all_addresses(tables, 6)) == none);
    assert(filter(none, is_current_address_elsewhere()) =~= none);
    assert(project(none, ticket_and_current_city()) == none);
    assert(project(none, names_cities_ticket_and_sums()) == none);
}

/// Two rows whose keys are equal pass the condition on them only if the value is a key.
pub proof fn keys_of_pair_are_equal(left: Expression, right: Expression, pair: Row)
    requires
        evaluate(
            Expression::Compare {
                left: Box::new(left),
                compare_type: sql_semantics::sql::expression::CompareType::Equal,
                right: Box::new(right),
            },
            pair,
        ) == Value::Boolean(true),
    ensures
        are_equal(evaluate(left, pair), evaluate(right, pair)),
        are_equal(evaluate(right, pair), evaluate(left, pair)),
{
    reveal_with_fuel(evaluate, 2);
}

/// The sales that the plan asks for have six columns.
pub proof fn wanted_sales_are_wide(tables: Seq<Rows>, constants: Row)
    ensures
        all_are_wide(wanted_sales(tables, constants), 6),
{
    projected_are_wide(
        filter(
            product(
                super::plan_parts::sales_in_stores(tables, constants),
                wanted_households(tables, constants),
            ),
            super::plan_parts::is_household_of_sale(),
        ),
        super::plan_parts::sale_after_household(),
    );
}

/// The tickets have six columns.
pub proof fn tickets_are_wide(tables: Seq<Rows>, sales: Rows)
    ensures
        all_are_wide(tickets_from(tables, sales), 6),
{
    aggregated_are_wide(
        with_city(tables, sales),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
}

/// Rows of the same number, of which one lacks only rows that are never lost, are the same.
proof fn nothing_is_lost(kept: Rows, all: Rows)
    requires
        has_all_but(kept, all, is_never_lost()),
    ensures
        kept == all,
{
    assert forall|row: Row| kept.count(row) == all.count(row) by {
        assert(kept.count(row) <= all.count(row));
        if all.count(row) > kept.count(row) {
            assert(is_never_lost()(row));
        }
    }
    assert(kept =~= all);
}

/// The tickets that are added up from the sales to the customers alone get the same rows as
/// all the tickets of the plan: a ticket that is missing is of none of the customers.
pub proof fn tickets_of_customers_are_enough(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        all_are_wide(customers, 4),
    ensures
        shoppers_from(
            tables,
            tickets_from(tables, wanted_sales_to(tables, constants, customers)),
            customers,
        ) == shoppers_among(tables, constants, customers),
{
    let wanted = wanted_sales(tables, constants);
    let kept = wanted_sales_to(tables, constants, customers);
    let addresses = all_addresses(tables, 1);
    let is_kept = is_key_among(customers);
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    projected_are_wide(tables[1], super::plan_parts::key_and_city_of_address());
    wanted_sales_are_wide(tables, constants);
    assert(all_are_wide(addresses, 2));
    assert(all_are_wide(wanted, 6));
    assert(has_all_but(kept, wanted, is_lost_at(2, is_kept)));
    assert(all_have(kept, 2, is_kept)) by {
        assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 2 < row.len()
            && is_kept(row[2]) by {
            assert(wanted.count(row) > 0);
        }
    }
    let conditions = is_address_of_sale();
    let outputs = city_and_sale();
    assert forall|address: Row, sale: Row|
        #![trigger addresses.count(address), wanted.count(sale)]
        wanted.count(sale) > 0 && is_lost_at(2, is_kept)(sale) && addresses.count(address) > 0
            && passes_all(conditions, address + sale) implies is_lost_at(3, is_kept)(
        evaluate_each(outputs, address + sale),
    ) by {
        let pair = address + sale;
        assert(address.len() == 2);
        assert(pair[4] == sale[2]);
        assert(evaluate_each(outputs, pair)[3] == evaluate(outputs[3], pair));
    }
    join_with_lost_has_all_but(
        addresses,
        kept,
        wanted,
        conditions,
        outputs,
        is_lost_at(2, is_kept),
        is_lost_at(3, is_kept),
    );
    joined_have_of_second(addresses, kept, conditions, 2, 2, is_kept);
    projected_have(filter(product(addresses, kept), conditions), outputs, 4, 3, is_kept);
    let (some_with_city, all_with_city) = (with_city(tables, kept), with_city(tables, wanted));
    aggregated_lose(some_with_city, all_with_city, groups, sums, 3, 1, is_kept);
    aggregated_are_wide(all_with_city, groups, sums);
    let (some, all) = (tickets_from(tables, kept), tickets_from(tables, wanted));
    let conditions = is_customer_of_ticket();
    assert forall|customer: Row, ticket: Row|
        #![trigger customers.count(customer), all.count(ticket)]
        all.count(ticket) > 0 && is_lost_at(1, is_kept)(ticket) && customers.count(customer) > 0
            && passes_all(conditions, customer + ticket) implies is_never_lost()(
        evaluate_each(customer_and_ticket(), customer + ticket),
    ) by {
        let pair = customer + ticket;
        assert(customer.len() == 4);
        assert(pair[0] == customer[0] && pair[5] == ticket[1]);
        assert(evaluate(conditions[0], pair) == Value::Boolean(true));
        keys_of_pair_are_equal(c(0), c(5), pair);
        equal_values_have_a_key(customers, 0, customer, ticket[1]);
    }
    join_with_lost_has_all_but(
        customers,
        some,
        all,
        conditions,
        customer_and_ticket(),
        is_lost_at(1, is_kept),
        is_never_lost(),
    );
    nothing_is_lost(with_customers(some, customers), with_customers(all, customers));
}

} // verus!
