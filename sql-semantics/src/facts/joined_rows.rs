//! Facts about joins that several proofs share.

use crate::facts::projected_rows::project_both;
use crate::facts::row_bags::{find_item_with_row, rows_of_items};
use crate::sql::expression::Expression;
use crate::sql::join::{pair_with_each, product};
use crate::sql::operator::{evaluate_each, filter, passes_all, project};
use crate::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `FROM left JOIN right ON conditions`: the pairs for which all conditions are true.
pub open spec fn join(left: Rows, right: Rows, conditions: Seq<Expression>) -> Rows {
    filter(product(left, right), conditions)
}

proof fn pair_with_one_more(row: Row, others: Rows, other: Row)
    ensures
        pair_with_each(row, others.insert(other)) == pair_with_each(row, others).insert(
            row + other,
        ),
    decreases others.len(),
{
    let all = others.insert(other);
    let chosen = all.choose();
    assert(all.len() > 0);
    assert(all.count(chosen) > 0);
    if chosen == other {
        assert(all.remove(other) =~= others);
    } else {
        let rest = others.remove(chosen);
        assert(others.count(chosen) > 0);
        pair_with_one_more(row, rest, other);
        pair_with_one_more(row, rest, chosen);
        assert(all.remove(chosen) =~= rest.insert(other));
        assert(others =~= rest.insert(chosen));
        assert(pair_with_each(row, all) =~= pair_with_each(row, others).insert(row + other));
    }
}

/// One more left row adds its pairs with all right rows.
pub proof fn product_with_one_more_left(left: Rows, right: Rows, row: Row)
    ensures
        product(left.insert(row), right) == product(left, right).add(pair_with_each(row, right)),
    decreases left.len(),
{
    let all = left.insert(row);
    let chosen = all.choose();
    assert(all.len() > 0);
    assert(all.count(chosen) > 0);
    if chosen == row {
        assert(all.remove(row) =~= left);
    } else {
        let rest = left.remove(chosen);
        assert(left.count(chosen) > 0);
        product_with_one_more_left(rest, right, row);
        product_with_one_more_left(rest, right, chosen);
        assert(all.remove(chosen) =~= rest.insert(row));
        assert(left =~= rest.insert(chosen));
        assert(product(all, right) =~= product(left, right).add(pair_with_each(row, right)));
    }
}

/// One more right row adds its pairs with all left rows.
proof fn product_with_one_more_right(left: Rows, right: Rows, row: Row)
    ensures
        product(left, right.insert(row)) == product(left, right).add(
            product(left, Multiset::singleton(row)),
        ),
    decreases left.len(),
{
    if left.len() == 0 {
        assert(product(left, right.insert(row)) =~= product(left, right).add(
            product(left, Multiset::singleton(row)),
        ));
    } else {
        let chosen = left.choose();
        let rest = left.remove(chosen);
        product_with_one_more_right(rest, right, row);
        pair_with_one_more(chosen, right, row);
        pair_with_one_more(chosen, Multiset::empty(), row);
        assert(Multiset::<Row>::empty().insert(row) =~= Multiset::singleton(row));
        assert(pair_with_each(chosen, Multiset::empty()) =~= Multiset::empty());
        assert(product(left, right.insert(row)) =~= product(left, right).add(
            product(left, Multiset::singleton(row)),
        ));
    }
}

pub proof fn product_with_both_left(first: Rows, second: Rows, right: Rows)
    ensures
        product(first.add(second), right) == product(first, right).add(product(second, right)),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(product(first, right) =~= product(first, right).add(product(second, right)));
    } else {
        let row = second.choose();
        let rest = second.remove(row);
        product_with_both_left(first, rest, right);
        product_with_one_more_left(first.add(rest), right, row);
        product_with_one_more_left(rest, right, row);
        assert(second =~= rest.insert(row));
        assert(first.add(second) =~= first.add(rest).insert(row));
        assert(product(first.add(second), right) =~= product(first, right).add(
            product(second, right),
        ));
    }
}

pub proof fn product_with_both_right(left: Rows, first: Rows, second: Rows)
    ensures
        product(left, first.add(second)) == product(left, first).add(product(left, second)),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(second =~= Multiset::empty());
        product_with_nothing(left);
        assert(product(left, first) =~= product(left, first).add(product(left, second)));
    } else {
        let row = second.choose();
        let rest = second.remove(row);
        product_with_both_right(left, first, rest);
        product_with_one_more_right(left, first.add(rest), row);
        product_with_one_more_right(left, rest, row);
        assert(second =~= rest.insert(row));
        assert(first.add(second) =~= first.add(rest).insert(row));
        assert(product(left, first.add(second)) =~= product(left, first).add(
            product(left, second),
        ));
    }
}

pub proof fn product_with_nothing(left: Rows)
    ensures
        product(left, Multiset::empty()) == Multiset::<Row>::empty(),
    decreases left.len(),
{
    if left.len() > 0 {
        product_with_nothing(left.remove(left.choose()));
        assert(product(left, Multiset::empty()) =~= Multiset::empty());
    }
}

proof fn a_pair_has_two_rows(row: Row, others: Rows, pair: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        exists|other: Row| #[trigger] others.count(other) > 0 && pair == row + other,
    decreases others.len(),
{
    let other = others.choose();
    assert(others.count(other) > 0);
    if pair != row + other {
        a_pair_has_two_rows(row, others.remove(other), pair);
        let found = choose|found: Row| #[trigger]
            others.remove(other).count(found) > 0 && pair == row + found;
        assert(others.count(found) > 0);
    }
}

proof fn a_product_has_pairs(left: Rows, right: Rows, pair: Row)
    requires
        product(left, right).count(pair) > 0,
    ensures
        exists|row: Row, other: Row|
            #![trigger left.count(row), right.count(other)]
            left.count(row) > 0 && right.count(other) > 0 && pair == row + other,
    decreases left.len(),
{
    let row = left.choose();
    assert(left.count(row) > 0);
    if pair_with_each(row, right).count(pair) > 0 {
        a_pair_has_two_rows(row, right, pair);
    } else {
        let rest = left.remove(row);
        a_product_has_pairs(rest, right, pair);
        let (found, other) = choose|found: Row, other: Row|
            #![trigger rest.count(found), right.count(other)]
            rest.count(found) > 0 && right.count(other) > 0 && pair == found + other;
        assert(left.count(found) > 0);
    }
}

/// Whether some pair of these rows is joined.
pub open spec fn have_a_match(left: Rows, right: Rows, conditions: Seq<Expression>) -> bool {
    exists|row: Row, other: Row|
        #![trigger left.count(row), right.count(other)]
        left.count(row) > 0 && right.count(other) > 0 && passes_all(conditions, row + other)
}

pub proof fn nothing_matches(left: Rows, right: Rows, conditions: Seq<Expression>)
    requires
        !have_a_match(left, right, conditions),
    ensures
        join(left, right, conditions) == Multiset::<Row>::empty(),
{
    let pairs = product(left, right);
    assert forall|pair: Row| join(left, right, conditions).count(pair) == 0 by {
        if pairs.count(pair) > 0 {
            a_product_has_pairs(left, right, pair);
        }
    }
    assert(join(left, right, conditions) =~= Multiset::empty());
}

pub proof fn join_both_left(first: Rows, second: Rows, right: Rows, conditions: Seq<Expression>)
    ensures
        join(first.add(second), right, conditions) == join(first, right, conditions).add(
            join(second, right, conditions),
        ),
{
    product_with_both_left(first, second, right);
    assert(join(first.add(second), right, conditions) =~= join(first, right, conditions).add(
        join(second, right, conditions),
    ));
}

pub proof fn join_both_right(left: Rows, first: Rows, second: Rows, conditions: Seq<Expression>)
    ensures
        join(left, first.add(second), conditions) == join(left, first, conditions).add(
            join(left, second, conditions),
        ),
{
    product_with_both_right(left, first, second);
    assert(join(left, first.add(second), conditions) =~= join(left, first, conditions).add(
        join(left, second, conditions),
    ));
}

/// If rows of different parts never match, then each part can be joined on its own.
pub proof fn joins_of_parts_add_up<T>(
    parts: Seq<T>,
    left_of: spec_fn(T) -> Rows,
    right_of: spec_fn(T) -> Rows,
    conditions: Seq<Expression>,
)
    requires
        forall|i: int, j: int|
            0 <= i < parts.len() && 0 <= j < parts.len() && i != j ==> !#[trigger] have_a_match(
                left_of(parts[i]),
                right_of(parts[j]),
                conditions,
            ),
    ensures
        join(rows_of_items(parts, left_of), rows_of_items(parts, right_of), conditions)
            == rows_of_items(parts, |part: T| join(left_of(part), right_of(part), conditions)),
    decreases parts.len(),
{
    let joined = |part: T| join(left_of(part), right_of(part), conditions);
    if parts.len() == 0 {
        assert(join(Multiset::empty(), Multiset::empty(), conditions) =~= Multiset::empty());
    } else {
        let earlier = parts.drop_last();
        let last = parts.last();
        let n = earlier.len() as int;
        let (left, right) = (rows_of_items(earlier, left_of), rows_of_items(earlier, right_of));
        let (more_left, more_right) = (left_of(last), right_of(last));
        assert forall|i: int, j: int|
            0 <= i < n && 0 <= j < n && i != j implies !#[trigger] have_a_match(
            left_of(earlier[i]),
            right_of(earlier[j]),
            conditions,
        ) by {
            assert(!have_a_match(left_of(parts[i]), right_of(parts[j]), conditions));
        }
        joins_of_parts_add_up(earlier, left_of, right_of, conditions);
        assert(!have_a_match(left, more_right, conditions)) by {
            if have_a_match(left, more_right, conditions) {
                let (row, other) = choose|row: Row, other: Row|
                    #![trigger left.count(row), more_right.count(other)]
                    left.count(row) > 0 && more_right.count(other) > 0 && passes_all(
                        conditions,
                        row + other,
                    );
                let i = find_item_with_row(earlier, left_of, row);
                assert(!have_a_match(left_of(parts[i]), right_of(parts[n]), conditions));
                assert(left_of(parts[i]).count(row) > 0);
            }
        }
        assert(!have_a_match(more_left, right, conditions)) by {
            if have_a_match(more_left, right, conditions) {
                let (row, other) = choose|row: Row, other: Row|
                    #![trigger more_left.count(row), right.count(other)]
                    more_left.count(row) > 0 && right.count(other) > 0 && passes_all(
                        conditions,
                        row + other,
                    );
                let j = find_item_with_row(earlier, right_of, other);
                assert(!have_a_match(left_of(parts[n]), right_of(parts[j]), conditions));
                assert(right_of(parts[j]).count(other) > 0);
            }
        }
        nothing_matches(left, more_right, conditions);
        nothing_matches(more_left, right, conditions);
        join_both_left(left, more_left, right.add(more_right), conditions);
        join_both_right(left, right, more_right, conditions);
        join_both_right(more_left, right, more_right, conditions);
        assert(join(left.add(more_left), right.add(more_right), conditions) =~= rows_of_items(
            parts,
            joined,
        ));
    }
}

/// Projecting the rows of each item projects them all.
pub proof fn projections_of_parts_add_up<T>(
    parts: Seq<T>,
    rows_of: spec_fn(T) -> Rows,
    expressions: Seq<Expression>,
)
    ensures
        project(rows_of_items(parts, rows_of), expressions) == rows_of_items(
            parts,
            |part: T| project(rows_of(part), expressions),
        ),
    decreases parts.len(),
{
    if parts.len() > 0 {
        let earlier = parts.drop_last();
        projections_of_parts_add_up(earlier, rows_of, expressions);
        project_both(rows_of_items(earlier, rows_of), rows_of(parts.last()), expressions);
    }
}

/// Joining two single rows.
pub proof fn join_two_rows(row: Row, other: Row, conditions: Seq<Expression>)
    ensures
        join(Multiset::singleton(row), Multiset::singleton(other), conditions) == if passes_all(
            conditions,
            row + other,
        ) {
            Multiset::singleton(row + other)
        } else {
            Multiset::empty()
        },
{
    let nothing = Multiset::<Row>::empty();
    product_with_one_more_left(nothing, Multiset::singleton(other), row);
    pair_with_one_more(row, nothing, other);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(nothing.insert(other) =~= Multiset::singleton(other));
    assert(pair_with_each(row, nothing) =~= nothing);
    let pairs = product(Multiset::singleton(row), Multiset::singleton(other));
    assert(pairs =~= Multiset::singleton(row + other));
    if passes_all(conditions, row + other) {
        assert(filter(pairs, conditions) =~= pairs);
    } else {
        assert(filter(pairs, conditions) =~= nothing);
    }
}

} // verus!
