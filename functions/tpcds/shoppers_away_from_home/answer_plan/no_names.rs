//! The customers without names, and why their rows are enough. The query sorts by the last name
//! and then by the first name, with NULL before every name, so a row of a customer with one of
//! the two comes after every row of a customer with neither. If the customers without names have
//! at least as many rows as the query returns, no other row is among the first.

use super::column_values::{
    all_are_wide, all_have, joined_have, projected_are_wide, projected_have,
};
use super::fallback_gate::c;
use super::group_lost_rows::selection_has_all_but;
use super::kit_lost_rows::{has_all_but, join_has_all_but};
use super::plan_for_customers::{shoppers_from, with_customers};
use super::plan_parts::{
    all_addresses, customer_and_ticket, is_current_address_elsewhere, is_customer_of_ticket,
    names_cities_ticket_and_sums, ticket_and_current_city,
};
use sql_semantics::facts::sorted_rows::{can_be_ordered, rows_before, the_first_rows_are_enough};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::order::{SortKey, comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for NULL.
pub open spec fn is_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null
}

/// Whether one of the two names, which are in these columns, is not NULL.
pub open spec fn has_a_name(last_name: int, first_name: int) -> spec_fn(Row) -> bool {
    |row: Row| row[last_name] != Value::Null || row[first_name] != Value::Null
}

/// Whether a customer, whose names are the third and the fourth column, has none.
pub open spec fn has_no_names() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(2))), Expression::IsNull(Box::new(c(3)))]
}

/// The customers without names.
pub open spec fn customers_without_names(customers: Rows) -> Rows {
    filter(customers, has_no_names())
}

/// The tickets that were bought away from the current address of their customer.
spec fn tickets_elsewhere(tickets: Rows, addresses: Rows) -> Rows {
    project(
        filter(product(tickets, addresses), is_current_address_elsewhere()),
        ticket_and_current_city(),
    )
}

proof fn names_are_tested(customer: Row)
    ensures
        passes_all(has_no_names(), customer) == !has_a_name(2, 3)(customer),
{
    let conditions = has_no_names();
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(conditions[0], customer) == Value::Boolean(customer[2] == Value::Null));
    assert(evaluate(conditions[1], customer) == Value::Boolean(customer[3] == Value::Null));
    if passes_all(conditions, customer) {
        assert(evaluate(conditions[0], customer) == Value::Boolean(true));
        assert(evaluate(conditions[1], customer) == Value::Boolean(true));
    }
}

/// The customers without names are all customers but for some with a name.
proof fn only_customers_with_a_name_are_left_out(customers: Rows)
    requires
        all_are_wide(customers, 4),
    ensures
        has_all_but(customers_without_names(customers), customers, has_a_name(2, 3)),
        all_have(customers_without_names(customers), 2, is_null()),
        all_have(customers_without_names(customers), 3, is_null()),
{
    let kept = customers_without_names(customers);
    assert forall|row: Row| #![trigger customers.count(row)] #![trigger has_a_name(2, 3)(row)]
        customers.count(row) > kept.count(row) implies has_a_name(2, 3)(row) by {
        names_are_tested(row);
    }
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies row.len() == 4 && row[2]
        == Value::Null && row[3] == Value::Null by {
        assert(customers.count(row) > 0);
        names_are_tested(row);
    }
}

/// What the join of the tickets with the customers leaves out has a name.
proof fn join_with_customers_loses_names(tickets: Rows, kept: Rows, customers: Rows)
    requires
        all_are_wide(customers, 4),
        has_all_but(kept, customers, has_a_name(2, 3)),
        all_have(kept, 2, is_null()),
        all_have(kept, 3, is_null()),
    ensures
        has_all_but(
            with_customers(tickets, kept),
            with_customers(tickets, customers),
            has_a_name(1, 2),
        ),
        all_have(with_customers(tickets, kept), 1, is_null()),
        all_have(with_customers(tickets, kept), 2, is_null()),
{
    let (conditions, outputs) = (is_customer_of_ticket(), customer_and_ticket());
    assert forall|customer: Row, ticket: Row|
        #![trigger customers.count(customer), tickets.count(ticket)]
        customers.count(customer) > 0 && has_a_name(2, 3)(customer) && tickets.count(ticket) > 0
            && passes_all(conditions, customer + ticket) implies has_a_name(1, 2)(
        evaluate_each(outputs, customer + ticket),
    ) by {
        let pair = customer + ticket;
        assert(customer.len() == 4);
        assert(pair[2] == customer[2] && pair[3] == customer[3]);
        assert(evaluate_each(outputs, pair)[1] == evaluate(outputs[1], pair));
        assert(evaluate_each(outputs, pair)[2] == evaluate(outputs[2], pair));
    }
    join_has_all_but(
        kept,
        customers,
        tickets,
        conditions,
        outputs,
        has_a_name(2, 3),
        has_a_name(1, 2),
    );
    let pairs = filter(product(kept, tickets), conditions);
    joined_have(kept, tickets, conditions, 2, is_null());
    joined_have(kept, tickets, conditions, 3, is_null());
    projected_have(pairs, outputs, 2, 1, is_null());
    projected_have(pairs, outputs, 3, 2, is_null());
}

/// What the join with the current addresses leaves out has a name.
proof fn join_with_addresses_loses_names(some: Rows, all: Rows, addresses: Rows)
    requires
        all_are_wide(all, 7),
        has_all_but(some, all, has_a_name(1, 2)),
        all_have(some, 1, is_null()),
        all_have(some, 2, is_null()),
    ensures
        has_all_but(
            tickets_elsewhere(some, addresses),
            tickets_elsewhere(all, addresses),
            has_a_name(0, 1),
        ),
        all_have(tickets_elsewhere(some, addresses), 0, is_null()),
        all_have(tickets_elsewhere(some, addresses), 1, is_null()),
{
    let (conditions, outputs) = (is_current_address_elsewhere(), ticket_and_current_city());
    assert forall|ticket: Row, address: Row|
        #![trigger all.count(ticket), addresses.count(address)]
        all.count(ticket) > 0 && has_a_name(1, 2)(ticket) && addresses.count(address) > 0
            && passes_all(conditions, ticket + address) implies has_a_name(0, 1)(
        evaluate_each(outputs, ticket + address),
    ) by {
        let pair = ticket + address;
        assert(ticket.len() == 7);
        assert(pair[1] == ticket[1] && pair[2] == ticket[2]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
        assert(evaluate_each(outputs, pair)[1] == evaluate(outputs[1], pair));
    }
    join_has_all_but(
        some,
        all,
        addresses,
        conditions,
        outputs,
        has_a_name(1, 2),
        has_a_name(0, 1),
    );
    let pairs = filter(product(some, addresses), conditions);
    joined_have(some, addresses, conditions, 1, is_null());
    joined_have(some, addresses, conditions, 2, is_null());
    projected_have(pairs, outputs, 1, 0, is_null());
    projected_have(pairs, outputs, 2, 1, is_null());
}

/// What the projection to the columns of the answer leaves out has a name.
proof fn answer_loses_names(some_away: Rows, all_away: Rows)
    requires
        has_all_but(some_away, all_away, has_a_name(0, 1)),
        all_have(some_away, 0, is_null()),
        all_have(some_away, 1, is_null()),
    ensures
        has_all_but(
            project(some_away, names_cities_ticket_and_sums()),
            project(all_away, names_cities_ticket_and_sums()),
            has_a_name(0, 1),
        ),
        all_have(project(some_away, names_cities_ticket_and_sums()), 0, is_null()),
        all_have(project(some_away, names_cities_ticket_and_sums()), 1, is_null()),
{
    let outputs = names_cities_ticket_and_sums();
    let no_conditions = Seq::<Expression>::empty();
    assert(filter(some_away, no_conditions) =~= some_away);
    assert(filter(all_away, no_conditions) =~= all_away);
    assert forall|row: Row| #[trigger] all_away.count(row) > 0 && has_a_name(0, 1)(row)
        && passes_all(no_conditions, row) implies has_a_name(0, 1)(evaluate_each(outputs, row)) by {
        assert(evaluate_each(outputs, row)[0] == evaluate(outputs[0], row));
        assert(evaluate_each(outputs, row)[1] == evaluate(outputs[1], row));
    }
    selection_has_all_but(
        some_away,
        all_away,
        no_conditions,
        outputs,
        has_a_name(0, 1),
        has_a_name(0, 1),
    );
    projected_have(some_away, outputs, 0, 0, is_null());
    projected_have(some_away, outputs, 1, 1, is_null());
}

/// The rows of the plan for the customers without names are those for all customers, but for
/// rows with a name, and none of them has a name.
pub proof fn customers_with_a_name_are_lost(tables: Seq<Rows>, tickets: Rows, customers: Rows)
    requires
        all_are_wide(customers, 4),
    ensures
        has_all_but(
            shoppers_from(tables, tickets, customers_without_names(customers)),
            shoppers_from(tables, tickets, customers),
            has_a_name(0, 1),
        ),
        all_have(shoppers_from(tables, tickets, customers_without_names(customers)), 0, is_null()),
        all_have(shoppers_from(tables, tickets, customers_without_names(customers)), 1, is_null()),
{
    let kept = customers_without_names(customers);
    let addresses = all_addresses(tables, 6);
    only_customers_with_a_name_are_left_out(customers);
    join_with_customers_loses_names(tickets, kept, customers);
    let (some, all) = (with_customers(tickets, kept), with_customers(tickets, customers));
    projected_are_wide(
        filter(product(customers, tickets), is_customer_of_ticket()),
        customer_and_ticket(),
    );
    join_with_addresses_loses_names(some, all, addresses);
    answer_loses_names(tickets_elsewhere(some, addresses), tickets_elsewhere(all, addresses));
}

/// A row without names comes before a row with one.
proof fn no_names_come_first(keys: Seq<SortKey>, row: Row, other: Row)
    requires
        keys.len() > 1,
        keys[0] == (SortKey { expression: c(0), is_descending: false, has_nulls_first: true }),
        keys[1] == (SortKey { expression: c(1), is_descending: false, has_nulls_first: true }),
        row[0] == Value::Null,
        row[1] == Value::Null,
        has_a_name(0, 1)(other),
    ensures
        comes_before(keys, row, other),
{
    let rest = keys.drop_first();
    assert(rest[0] == keys[1]);
    assert(evaluate(keys[0].expression, row) == row[0]);
    assert(evaluate(keys[0].expression, other) == other[0]);
    assert(evaluate(rest[0].expression, row) == row[1]);
    assert(evaluate(rest[0].expression, other) == other[1]);
    if other[0] == Value::Null {
        assert(comes_before(rest, row, other));
    }
}

/// A limit on the rows by `keys`, of which the first two are the names with NULL first, returns
/// a right answer for `all`, if it is given `found`, which lacks only rows with a name, has no
/// row with one and has enough rows.
pub proof fn rows_without_names_are_enough(
    all: Rows,
    found: Rows,
    keys: Seq<SortKey>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_all_but(found, all, has_a_name(0, 1)),
        all_have(found, 0, is_null()),
        all_have(found, 1, is_null()),
        keys.len() > 1,
        keys[0] == (SortKey { expression: c(0), is_descending: false, has_nulls_first: true }),
        keys[1] == (SortKey { expression: c(1), is_descending: false, has_nulls_first: true }),
        can_be_ordered(all, keys),
        0 <= row_count,
        0 <= skipped,
        found.len() >= row_count + skipped,
        limit(sort(found, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
    ensures
        limit(sort(all, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
{
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(has_a_name(0, 1)(row));
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                assert(is_null()(other[0]) && is_null()(other[1]));
                no_names_come_first(keys, other, row);
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

} // verus!
