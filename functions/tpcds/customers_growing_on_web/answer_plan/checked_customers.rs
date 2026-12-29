//! What the workers checked of all customers, put together: each customer has its own key and
//! the code of that key. It also holds for the same customers read with more columns.

use super::known_customers::{KnownCustomers, are_checked_customers, is_checked_customer};
use super::row_facts::{filter_projected_rows, projected_rows_are_as_many, rows_with_key};
use super::year_totals::{has_code_of_key, has_customer, have_own_keys, key_count};
use super::worker_keys::is_key_of;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether every worker has checked the customers.
pub open spec fn are_checked_by_all(customers: Rows, worker_count: int) -> bool {
    forall|worker: int|
        0 <= worker < worker_count ==> #[trigger] are_checked_customers(
            customers,
            worker,
            worker_count,
        )
}

/// Customers that every worker has checked each have their own key and its code.
pub proof fn checked_customers_have_own_keys(customers: Rows, worker_count: int)
    requires
        worker_count > 0,
        are_checked_by_all(customers, worker_count),
    ensures
        have_own_keys(customers),
{
    assert forall|row: Row| #[trigger] customers.count(row) > 0 implies has_code_of_key(row) by {
        assert(are_checked_customers(customers, 0, worker_count));
        assert(is_checked_customer(row, 0, worker_count));
        if let Value::Integer(key) = row[0] {
            let worker = key % worker_count;
            assert(are_checked_customers(customers, worker, worker_count));
            assert(is_checked_customer(row, worker, worker_count));
        }
    }
    assert forall|key: int| 0 <= key < key_count() implies (#[trigger] rows_with_key(customers, 0)(
        key,
    )).len() <= 1 by {
        let worker = key % worker_count;
        assert(are_checked_customers(customers, worker, worker_count));
    }
}

/// The key and the code of a customer.
pub open spec fn key_and_code() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// Customers of which only the key and the code are read are checked if they are with all their
/// columns, and a worker knows the same of them.
pub proof fn customers_without_names_are_checked(
    known: KnownCustomers,
    customers: Rows,
    worker: int,
    worker_count: int,
)
    requires
        are_checked_customers(customers, worker, worker_count),
        known.is_right(customers, worker, worker_count),
    ensures
        are_checked_customers(project(customers, key_and_code()), worker, worker_count),
        known.is_right(project(customers, key_and_code()), worker, worker_count),
{
    let short = project(customers, key_and_code());
    assert forall|row: Row| #[trigger] short.count(row) > 0 implies is_checked_customer(
        row,
        worker,
        worker_count,
    ) by {
        projected_row_has_a_source(customers, key_and_code(), row);
        let source = choose|source: Row| #[trigger]
            customers.count(source) > 0 && evaluate_each(key_and_code(), source) == row;
        assert(is_checked_customer(source, worker, worker_count));
        assert(row.len() == 2 && row[0] == source[0] && row[1] == source[1]);
    }
    assert forall|key: int| is_key_of(key, worker, worker_count) implies (#[trigger] rows_with_key(
        short,
        0,
    )(key)).len() == rows_with_key(customers, 0)(key).len() by {
        let has_key = |row: Row| row[0] == Value::Integer(key);
        assert forall|row: Row| #[trigger] customers.count(row) > 0 implies has_key(
            evaluate_each(key_and_code(), row),
        ) == has_key(row) by {
            assert(is_checked_customer(row, worker, worker_count));
            assert(evaluate_each(key_and_code(), row)[0] == row[0]);
        }
        filter_projected_rows(customers, key_and_code(), has_key, has_key);
        projected_rows_are_as_many(customers.filter(has_key), key_and_code());
        assert(rows_with_key(short, 0)(key) =~= short.filter(has_key));
        assert(rows_with_key(customers, 0)(key) =~= customers.filter(has_key));
    }
    assert forall|key: int| is_key_of(key, worker, worker_count) implies super::known_customers::has_count(
        rows_with_key(short, 0)(key),
        #[trigger] known.knows(key, worker_count),
    ) by {
        assert(rows_with_key(short, 0)(key).len() == rows_with_key(customers, 0)(key).len());
    }
}

/// What a row becomes is among what all rows become.
proof fn projected_row_is_there(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    let rest = rows.remove(row);
    assert(rows =~= rest.insert(row));
    project_adds_a_row(rest, expressions, row);
}

/// Customers have their own keys and codes if they do when only the key and the code are read,
/// and then the same keys have a customer.
pub proof fn customers_with_more_columns(customers: Rows, short: Rows)
    requires
        short == project(customers, key_and_code()),
        have_own_keys(short),
        forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() >= 2,
    ensures
        have_own_keys(customers),
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] has_customer(customers, key) == has_customer(
                short,
                key,
            ),
{
    let columns = key_and_code();
    assert forall|row: Row| #[trigger] customers.count(row) > 0 implies has_code_of_key(row) by {
        let read = evaluate_each(columns, row);
        projected_row_is_there(customers, columns, row);
        assert(has_code_of_key(read));
        assert(read[0] == row[0] && read[1] == row[1]);
    }
    assert forall|key: int| 0 <= key < key_count() implies (#[trigger] rows_with_key(customers, 0)(
        key,
    )).len() == rows_with_key(short, 0)(key).len() by {
        let has_key = |row: Row| row[0] == Value::Integer(key);
        assert forall|row: Row| #[trigger] customers.count(row) > 0 implies has_key(
            evaluate_each(columns, row),
        ) == has_key(row) by {
            assert(evaluate_each(columns, row)[0] == row[0]);
        }
        filter_projected_rows(customers, columns, has_key, has_key);
        assert(rows_with_key(customers, 0)(key) =~= customers.filter(has_key));
        assert(rows_with_key(short, 0)(key) =~= short.filter(has_key));
        projected_rows_are_as_many(customers.filter(has_key), columns);
    }
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] has_customer(customers, key)
        == has_customer(short, key) by {
        assert(rows_with_key(customers, 0)(key).len() == rows_with_key(short, 0)(key).len());
    }
}

} // verus!
