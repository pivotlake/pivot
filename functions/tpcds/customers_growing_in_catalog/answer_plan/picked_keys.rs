//! The customers whose keys are picked, as the customers of the picked keys.

use super::keyed_rows::{optional_rows, rows_of_keys_are_optional_rows};
use super::row_facts::{has_key_below, one_or_none, rows_of_all_keys, rows_with_key};
use super::year_totals::{
    customer_is_alone, customer_of, has_code_of_key, has_customer, have_own_keys, key_count,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether a row has a key that `is_picked`.
pub open spec fn has_picked_key(is_picked: spec_fn(int) -> bool) -> spec_fn(Row) -> bool {
    |row: Row| row[0] matches Value::Integer(key) && is_picked(key)
}

/// The customers whose keys are picked are the customers of the picked keys.
pub proof fn picked_customers_by_key(
    customers: Rows,
    is_picked: spec_fn(int) -> bool,
    picked_has: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
)
    requires
        have_own_keys(customers),
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] picked_has(key) == (has_customer(customers, key)
                && is_picked(key)),
        forall|key: int|
            0 <= key < key_count() && #[trigger] picked_has(key) ==> row_of(key) == customer_of(
                customers,
                key,
            ),
    ensures
        customers.filter(has_picked_key(is_picked)) == optional_rows(
            key_count(),
            picked_has,
            row_of,
        ),
{
    let picked = customers.filter(has_picked_key(is_picked));
    let count = key_count();
    rows_of_all_keys(picked, 0, count);
    assert(picked.filter(|row: Row| has_key_below(row, 0, count)) =~= picked) by {
        assert forall|row: Row| #[trigger] picked.count(row) > 0 implies has_key_below(
            row,
            0,
            count,
        ) by {
            assert(customers.count(row) > 0);
            assert(has_code_of_key(row));
        }
    }
    assert forall|key: int| 0 <= key < count implies #[trigger] rows_with_key(picked, 0)(key)
        == one_or_none(picked_has(key), row_of(key)) by {
        customer_is_alone(customers, key);
        if is_picked(key) {
            assert(rows_with_key(picked, 0)(key) =~= rows_with_key(customers, 0)(key));
        } else {
            assert(rows_with_key(picked, 0)(key) =~= Multiset::empty());
        }
    }
    rows_of_keys_are_optional_rows(
        count,
        rows_with_key(picked, 0),
        picked_has,
        row_of,
    );
}

} // verus!
