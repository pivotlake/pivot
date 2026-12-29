//! Why the first rows by id can be taken from the rows of the first customers alone: every row
//! that is left out has a later id than each row with an id up to the bound, so if there are at
//! least as many of those as the query returns, no row that is left out is among the first.

use super::column_values::all_have;
use super::kit_lost_rows::has_all_but;
use super::later_ids::{is_text, is_up_to, is_within};
use super::lost_by_column::is_lost_at;
use super::plan_parts::by_id;
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, bytes_have_an_order, can_be_compared, can_be_ordered,
    different_bytes_are_in_one_order, have_comparable_keys, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::expression::{evaluate};
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::order::{comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value, are_bytes_before};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// A text that is not after the bound is before every text that is after the bound.
proof fn texts_up_to_bound_are_before_later(earlier: Seq<u8>, bound: Seq<u8>, later: Seq<u8>)
    requires
        are_bytes_before(earlier, bound) || earlier == bound,
        are_bytes_before(bound, later),
    ensures
        are_bytes_before(earlier, later),
        earlier != later,
{
    bytes_are_not_before_themselves(bound);
    if earlier != bound {
        different_bytes_are_in_one_order(earlier, bound);
        different_bytes_are_in_one_order(bound, later);
        bytes_have_an_order(earlier, bound, later);
        different_bytes_are_in_one_order(earlier, later);
    }
}

/// A limit on the rows by id returns a right answer for `all`, if it is given `found`, which
/// lacks only rows with an id after the bound and has enough rows with an id up to it.
pub proof fn found_rows_are_enough(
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
        filter(found, is_within(0, bound)).len() >= row_count + skipped,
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
    let with_first_ids = filter(found, is_within(0, bound));
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(all.count(row) > 0);
        assert(is_lost_at(0, is_up_to(bound))(row));
        let later = row[0]->Text_0;
        assert(are_bytes_before(bound, later));
        assert forall|other: Row| #[trigger]
            with_first_ids.count(other) <= before.count(other) by {
            if with_first_ids.count(other) > 0 {
                assert(found.count(other) > 0);
                assert(found.count(other) <= all.count(other));
                assert(passes_all(is_within(0, bound), other));
                assert(evaluate(is_within(0, bound)[0], other) == Value::Boolean(true));
                let earlier = other[0]->Text_0;
                assert(are_bytes_before(earlier, bound) || earlier == bound) by {
                    reveal_with_fuel(evaluate, 2);
                }
                texts_up_to_bound_are_before_later(earlier, bound, later);
                assert(evaluate(keys[0].expression, other) == other[0]);
                assert(evaluate(keys[0].expression, row) == row[0]);
                assert(comes_before(keys, other, row));
            }
        }
        assert(with_first_ids.add(before.sub(with_first_ids)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

} // verus!
