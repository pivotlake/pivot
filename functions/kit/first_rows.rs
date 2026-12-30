//! Why the first rows by their id can be taken from the rows up to a bound alone: every row that
//! is left out has a later id than each row with an id up to the bound, or no id, which the order
//! puts last. So if there are at least as many rows with an id up to the bound as the query
//! returns, no row that is left out is among the first.

use super::column_values::all_have;
use super::kit_lost_rows::has_all_but;
use super::later_ids::{is_text, is_text_or_null, is_up_to, is_within, rows_up_to};
use super::lost_by_column::is_lost_at;
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, bytes_have_an_order, can_be_ordered,
    different_bytes_are_in_one_order, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::order::{SortKey, comes_before, limit, sort};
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

/// A limit on the rows by `keys`, of which the first is the id, returns a right answer for `all` if it is given
/// `found`, which lacks only rows whose id is not up to the bound and has enough rows with an
/// id up to it.
pub proof fn found_rows_are_enough(
    all: Rows,
    found: Rows,
    bound: Seq<u8>,
    keys: Seq<SortKey>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_all_but(found, all, is_lost_at(0, is_up_to(bound))),
        all_have(all, 0, is_text_or_null()),
        keys.len() > 0,
        keys[0].expression == Expression::Column(0),
        !keys[0].is_descending,
        keys[0].has_nulls_first ==> all_have(all, 0, is_text()),
        can_be_ordered(all, keys),
        0 <= row_count,
        0 <= skipped,
        rows_up_to(found, 0, bound).len() >= row_count + skipped,
        limit(sort(found, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
    ensures
        limit(sort(all, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
{
    let with_first_ids = rows_up_to(found, 0, bound);
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(all.count(row) > 0);
        assert(is_lost_at(0, is_up_to(bound))(row));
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
                if row[0] is Text {
                    texts_up_to_bound_are_before_later(earlier, bound, row[0]->Text_0);
                }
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
