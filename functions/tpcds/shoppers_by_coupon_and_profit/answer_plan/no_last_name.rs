//! The customers without a last name, and why their rows are enough. The query sorts by the
//! last name first, with NULL before every name, so a row of a customer with a last name comes
//! after every row of a customer without one. If the customers without a last name have at
//! least as many rows as the query returns, no other row is among the first.

use super::column_values::{
    aggregated_are_wide, all_are_wide, all_have, joined_have_of_second, projected_have,
};
use super::fallback_gate::c;
use super::kit_lost_rows::{has_all_but, join_with_lost_has_all_but};
use super::lost_by_column::{is_lost_at, projected_lose};
use super::plan_parts::{
    is_customer_of_ticket, names_city_and_sums, sums_of_amounts, ticket_and_names,
    ticket_customer_address_and_city, tickets, wanted_sales,
};
use super::plan_for_customers::{shoppers_among, tickets_of};
use sql_semantics::facts::sorted_rows::{can_be_ordered, rows_before, the_first_rows_are_enough};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all};
use sql_semantics::sql::order::{SortKey, comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for NULL.
pub open spec fn is_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null
}

/// Whether a customer, whose last name is the second column, has no last name.
pub open spec fn has_no_last_name() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(1)))]
}

/// The customers without a last name.
pub open spec fn customers_without_last_name(customers: Rows) -> Rows {
    filter(customers, has_no_last_name())
}

/// The rows of the plan for the customers without a last name are those for all customers, but
/// for rows with a last name, and none of them has a last name.
pub proof fn customers_with_last_name_are_lost(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        all_are_wide(customers, 3),
    ensures
        has_all_but(
            shoppers_among(tables, constants, functions, customers_without_last_name(customers)),
            shoppers_among(tables, constants, functions, customers),
            is_lost_at(0, is_null()),
        ),
        all_have(
            shoppers_among(tables, constants, functions, customers_without_last_name(customers)),
            0,
            is_null(),
        ),
{
    let kept = customers_without_last_name(customers);
    let is_kept = is_null();
    let (is_lost, is_lost_after) = (is_lost_at(1, is_kept), is_lost_at(4, is_kept));
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    let all_tickets = tickets(tables, constants);
    assert forall|row: Row| #![trigger customers.count(row)] #![trigger is_lost(row)]
        customers.count(row) > kept.count(row) implies is_lost(row) by {
        if row[1] == Value::Null {
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(has_no_last_name()[0], row) == Value::Boolean(true));
            assert(passes_all(has_no_last_name(), row));
        }
    }
    assert(has_all_but(kept, customers, is_lost));
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 1 < row.len() && is_kept(
        row[1],
    ) by {
        assert(customers.count(row) > 0);
        assert(passes_all(has_no_last_name(), row));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(has_no_last_name()[0], row) == Value::Boolean(true));
    }
    assert(all_have(kept, 1, is_kept));
    aggregated_are_wide(
        wanted_sales(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
    assert(all_are_wide(all_tickets, 6));
    assert forall|ticket: Row, customer: Row|
        #![trigger all_tickets.count(ticket), customers.count(customer)]
        customers.count(customer) > 0 && is_lost(customer) && all_tickets.count(ticket) > 0
            && passes_all(conditions, ticket + customer) implies is_lost_after(
        evaluate_each(outputs, ticket + customer),
    ) by {
        let pair = ticket + customer;
        assert(ticket.len() == 6);
        assert(pair[7] == customer[1]);
        assert(evaluate_each(outputs, pair)[4] == evaluate(outputs[4], pair));
    }
    join_with_lost_has_all_but(
        all_tickets,
        kept,
        customers,
        conditions,
        outputs,
        is_lost,
        is_lost_after,
    );
    projected_lose(
        tickets_of(tables, constants, kept),
        tickets_of(tables, constants, customers),
        names_city_and_sums(functions),
        4,
        0,
        is_kept,
    );
    joined_have_of_second(all_tickets, kept, conditions, 6, 1, is_kept);
    projected_have(filter(product(all_tickets, kept), conditions), outputs, 7, 4, is_kept);
    projected_have(
        tickets_of(tables, constants, kept),
        names_city_and_sums(functions),
        4,
        0,
        is_kept,
    );
}

/// A limit on the rows by `keys`, of which the first is the last name with NULL first, returns
/// a right answer for `all`, if it is given `found`, which lacks only rows with a last name,
/// has no row with one and has enough rows.
pub proof fn rows_without_last_name_are_enough(
    all: Rows,
    found: Rows,
    keys: Seq<SortKey>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_all_but(found, all, is_lost_at(0, is_null())),
        all_have(found, 0, is_null()),
        keys.len() > 0,
        keys[0] == (SortKey { expression: c(0), is_descending: false, has_nulls_first: true }),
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
        assert(all.count(row) > 0);
        assert(is_lost_at(0, is_null())(row));
        assert(row[0] != Value::Null);
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                assert(other[0] == Value::Null);
                assert(evaluate(keys[0].expression, other) == other[0]);
                assert(evaluate(keys[0].expression, row) == row[0]);
                assert(comes_before(keys, other, row));
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

} // verus!
