//! The first growing customers by id can be taken from those up to a bound, if these are enough.

use super::column_values::all_have;
use super::first_rows::found_rows_are_enough;
use super::kit_lost_rows::has_all_but;
use super::later_ids::{is_text, is_up_to, rows_up_to};
use super::lost_by_column::is_lost_at;
use super::plan_parts::by_id;
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// A limit on the rows by id returns a right answer for `all`, if it is given `found`, which
/// lacks only rows with an id after the bound and has enough rows with an id up to it.
pub proof fn found_customers_are_enough(
    all: Rows,
    found: Rows,
    bound: Seq<u8>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_all_but(found, all, is_lost_at(0, is_up_to(bound))),
        all_have(all, 0, is_text()),
        0 <= row_count,
        0 <= skipped,
        rows_up_to(found, 0, bound).len() >= row_count + skipped,
        limit(sort(found, by_id()), Value::Integer(row_count), Value::Integer(skipped))(output),
    ensures
        limit(sort(all, by_id()), Value::Integer(row_count), Value::Integer(skipped))(output),
{
    let keys = by_id();
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), all.count(other)]
        all.count(row) > 0 && all.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(evaluate(keys[0].expression, row) == row[0]);
            assert(evaluate(keys[0].expression, other) == other[0]);
        }
    }
    assert(can_be_ordered(all, keys));
    found_rows_are_enough(all, found, bound, keys, (row_count, skipped), output);
}

} // verus!
