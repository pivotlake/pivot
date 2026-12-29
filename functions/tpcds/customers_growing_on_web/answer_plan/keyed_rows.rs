//! Bags of rows in which each key has at most one row, and what a plan makes of them. A key is an
//! integer from zero up to a count.
//!
//! Each fact here takes the result as arguments, and requires for each key what it is there. So a
//! proof never has to show that two functions are the same.

use super::row_facts::{
    filter_both, filter_one_or_none, has_key_below, join_nothing_left, join_nothing_right,
    join_one_or_none, keys_below, one_or_none, project_one_or_none, rows_of_all_keys,
    rows_with_key,
};
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, joins_of_parts_add_up, nothing_matches,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The row of each of the first `count` keys that has one.
pub open spec fn optional_rows(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
) -> Rows
    decreases count,
{
    if count == 0 {
        Multiset::empty()
    } else {
        optional_rows((count - 1) as nat, is_present, row_of).add(
            one_or_none(is_present(count - 1), row_of(count - 1)),
        )
    }
}

/// Rows that are given for each key are optional rows, if each key has at most one.
pub proof fn rows_of_keys_are_optional_rows(
    count: nat,
    rows_of: spec_fn(int) -> Rows,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int|
            0 <= key < count ==> #[trigger] rows_of(key) == one_or_none(is_present(key), row_of(key)),
    ensures
        rows_of_items(keys_below(count), rows_of) == optional_rows(count, is_present, row_of),
    decreases count,
{
    if count > 0 {
        let fewer = (count - 1) as nat;
        rows_of_keys_are_optional_rows(fewer, rows_of, is_present, row_of);
        assert(keys_below(count).drop_last() =~= keys_below(fewer));
        assert(keys_below(count).last() == fewer);
        assert(rows_of(fewer as int) == one_or_none(is_present(fewer as int), row_of(fewer as int)));
    }
}

/// Two rows of each key are two bags of optional rows.
pub proof fn rows_of_keys_are_two_optional_rows(
    count: nat,
    rows_of: spec_fn(int) -> Rows,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    other_has: spec_fn(int) -> bool,
    other_row_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int|
            0 <= key < count ==> #[trigger] rows_of(key) == one_or_none(is_present(key), row_of(key)).add(
                one_or_none(other_has(key), other_row_of(key)),
            ),
    ensures
        rows_of_items(keys_below(count), rows_of) == optional_rows(count, is_present, row_of).add(
            optional_rows(count, other_has, other_row_of),
        ),
    decreases count,
{
    if count > 0 {
        let fewer = (count - 1) as nat;
        rows_of_keys_are_two_optional_rows(fewer, rows_of, is_present, row_of, other_has, other_row_of);
        assert(keys_below(count).drop_last() =~= keys_below(fewer));
        assert(keys_below(count).last() == fewer);
        let key = fewer as int;
        assert(rows_of(key) == one_or_none(is_present(key), row_of(key)).add(
            one_or_none(other_has(key), other_row_of(key)),
        ));
        assert(rows_of_items(keys_below(count), rows_of) =~= optional_rows(count, is_present, row_of).add(
            optional_rows(count, other_has, other_row_of),
        ));
    }
}

/// Optional rows only depend on which keys have a row, and on the rows of those.
pub proof fn same_optional_rows(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    other_has: spec_fn(int) -> bool,
    other_row_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int| 0 <= key < count ==> #[trigger] is_present(key) == other_has(key),
        forall|key: int| 0 <= key < count && #[trigger] is_present(key) ==> row_of(key) == other_row_of(key),
    ensures
        optional_rows(count, is_present, row_of) == optional_rows(count, other_has, other_row_of),
    decreases count,
{
    if count > 0 {
        same_optional_rows((count - 1) as nat, is_present, row_of, other_has, other_row_of);
        assert(is_present(count - 1) == other_has(count - 1));
    }
}

/// There are no rows if no key has one.
pub proof fn no_optional_rows(count: nat, is_present: spec_fn(int) -> bool, row_of: spec_fn(int) -> Row)
    requires
        forall|key: int| 0 <= key < count ==> !#[trigger] is_present(key),
    ensures
        optional_rows(count, is_present, row_of) == Multiset::<Row>::empty(),
    decreases count,
{
    if count > 0 {
        no_optional_rows((count - 1) as nat, is_present, row_of);
        assert(!is_present(count - 1));
        assert(optional_rows(count, is_present, row_of) =~= Multiset::<Row>::empty());
    }
}

/// Which key an optional row is of.
pub proof fn find_key_of_optional_row(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    row: Row,
) -> (key: int)
    requires
        optional_rows(count, is_present, row_of).count(row) > 0,
    ensures
        0 <= key < count,
        is_present(key),
        row_of(key) == row,
    decreases count,
{
    if one_or_none(is_present(count - 1), row_of(count - 1)).count(row) > 0 {
        count - 1
    } else {
        find_key_of_optional_row((count - 1) as nat, is_present, row_of, row)
    }
}

/// `SELECT expressions` of optional rows.
pub proof fn project_optional_rows(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    expressions: Seq<Expression>,
    projected_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int|
            0 <= key < count && #[trigger] is_present(key) ==> projected_of(key) == evaluate_each(
                expressions,
                row_of(key),
            ),
    ensures
        project(optional_rows(count, is_present, row_of), expressions) == optional_rows(
            count,
            is_present,
            projected_of,
        ),
    decreases count,
{
    if count == 0 {
        assert(project(Multiset::<Row>::empty(), expressions) =~= Multiset::<Row>::empty());
    } else {
        let fewer = (count - 1) as nat;
        let key = fewer as int;
        project_optional_rows(fewer, is_present, row_of, expressions, projected_of);
        project_both(
            optional_rows(fewer, is_present, row_of),
            one_or_none(is_present(key), row_of(key)),
            expressions,
        );
        project_one_or_none(is_present(key), row_of(key), expressions);
    }
}

/// `WHERE conditions` on optional rows.
pub proof fn filter_optional_rows(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    conditions: Seq<Expression>,
    passes: spec_fn(int) -> bool,
)
    requires
        forall|key: int|
            0 <= key < count ==> #[trigger] passes(key) == (is_present(key) && passes_all(
                conditions,
                row_of(key),
            )),
    ensures
        filter(optional_rows(count, is_present, row_of), conditions) == optional_rows(
            count,
            passes,
            row_of,
        ),
    decreases count,
{
    if count == 0 {
        assert(filter(Multiset::<Row>::empty(), conditions) =~= Multiset::<Row>::empty());
    } else {
        let fewer = (count - 1) as nat;
        let key = fewer as int;
        filter_optional_rows(fewer, is_present, row_of, conditions, passes);
        filter_both(
            optional_rows(fewer, is_present, row_of),
            one_or_none(is_present(key), row_of(key)),
            conditions,
        );
        filter_one_or_none(is_present(key), row_of(key), conditions);
        assert(passes(key) == (is_present(key) && passes_all(conditions, row_of(key))));
    }
}

/// A join of optional rows, where only rows of the same key can match.
pub proof fn join_optional_rows(
    count: nat,
    left_has: spec_fn(int) -> bool,
    left_of: spec_fn(int) -> Row,
    right_has: spec_fn(int) -> bool,
    right_of: spec_fn(int) -> Row,
    conditions: Seq<Expression>,
    joined_has: spec_fn(int) -> bool,
    joined_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int, other: int|
            #![trigger left_of(key), right_of(other)]
            0 <= key < count && 0 <= other < count && key != other && left_has(key) && right_has(
                other,
            ) ==> !passes_all(conditions, left_of(key) + right_of(other)),
        forall|key: int|
            0 <= key < count ==> #[trigger] joined_has(key) == (left_has(key) && right_has(key)
                && passes_all(conditions, left_of(key) + right_of(key))),
        forall|key: int|
            0 <= key < count && #[trigger] joined_has(key) ==> joined_of(key) == left_of(key)
                + right_of(key),
    ensures
        join(
            optional_rows(count, left_has, left_of),
            optional_rows(count, right_has, right_of),
            conditions,
        ) == optional_rows(count, joined_has, joined_of),
    decreases count,
{
    let nothing = Multiset::<Row>::empty();
    if count == 0 {
        join_nothing_left(nothing, conditions);
    } else {
        let fewer = (count - 1) as nat;
        let key = fewer as int;
        let (left, right) = (
            optional_rows(fewer, left_has, left_of),
            optional_rows(fewer, right_has, right_of),
        );
        let (last_left, last_right) = (
            one_or_none(left_has(key), left_of(key)),
            one_or_none(right_has(key), right_of(key)),
        );
        join_optional_rows(
            fewer,
            left_has,
            left_of,
            right_has,
            right_of,
            conditions,
            joined_has,
            joined_of,
        );
        assert(!have_a_match(left, last_right, conditions)) by {
            assert forall|row: Row, other: Row|
                #![trigger left.count(row), last_right.count(other)]
                left.count(row) > 0 && last_right.count(other) > 0 implies !passes_all(
                conditions,
                row + other,
            ) by {
                let found = find_key_of_optional_row(fewer, left_has, left_of, row);
                assert(other == right_of(key));
                assert(!passes_all(conditions, left_of(found) + right_of(key)));
            }
        }
        assert(!have_a_match(last_left, right, conditions)) by {
            assert forall|row: Row, other: Row|
                #![trigger last_left.count(row), right.count(other)]
                last_left.count(row) > 0 && right.count(other) > 0 implies !passes_all(
                conditions,
                row + other,
            ) by {
                let found = find_key_of_optional_row(fewer, right_has, right_of, other);
                assert(row == left_of(key));
                assert(!passes_all(conditions, left_of(key) + right_of(found)));
            }
        }
        nothing_matches(left, last_right, conditions);
        nothing_matches(last_left, right, conditions);
        join_both_left(left, last_left, right.add(last_right), conditions);
        join_both_right(left, right, last_right, conditions);
        join_both_right(last_left, right, last_right, conditions);
        join_one_or_none(left_has(key), left_of(key), right_has(key), right_of(key), conditions);
        assert(joined_has(key) == (left_has(key) && right_has(key) && passes_all(
            conditions,
            left_of(key) + right_of(key),
        )));
        assert(join(left.add(last_left), right.add(last_right), conditions) =~= optional_rows(
            count,
            joined_has,
            joined_of,
        ));
    }
}

/// The rows of each key that a join has on its two sides.
pub open spec fn joined_by_key(
    left: Rows,
    left_column: int,
    right: Rows,
    right_column: int,
    conditions: Seq<Expression>,
) -> spec_fn(int) -> Rows {
    |key: int|
        join(
            rows_with_key(left, left_column)(key),
            rows_with_key(right, right_column)(key),
            conditions,
        )
}

/// A join in which only rows with the same key match is a join for each key.
pub proof fn join_by_key(
    left: Rows,
    left_column: int,
    right: Rows,
    right_column: int,
    conditions: Seq<Expression>,
    count: nat,
)
    requires
        forall|row: Row, other: Row|
            #![trigger left.count(row), right.count(other)]
            left.count(row) > 0 && right.count(other) > 0 && passes_all(conditions, row + other)
                ==> has_key_below(row, left_column, count) && other[right_column]
                == row[left_column],
    ensures
        join(left, right, conditions) == rows_of_items(
            keys_below(count),
            joined_by_key(left, left_column, right, right_column, conditions),
        ),
{
    let (left_of, right_of) = (rows_with_key(left, left_column), rows_with_key(right, right_column));
    let keys = keys_below(count);
    let (left_with, right_with) = (
        left.filter(|row: Row| has_key_below(row, left_column, count)),
        right.filter(|row: Row| has_key_below(row, right_column, count)),
    );
    let (left_without, right_without) = (
        left.filter(|row: Row| !has_key_below(row, left_column, count)),
        right.filter(|row: Row| !has_key_below(row, right_column, count)),
    );
    assert(left =~= left_with.add(left_without));
    assert(right =~= right_with.add(right_without));
    assert(!have_a_match(left_without, right, conditions)) by {
        assert forall|row: Row, other: Row|
            #![trigger left_without.count(row), right.count(other)]
            left_without.count(row) > 0 && right.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(left.count(row) > 0);
        }
    }
    assert(!have_a_match(left_with, right_without, conditions)) by {
        assert forall|row: Row, other: Row|
            #![trigger left_with.count(row), right_without.count(other)]
            left_with.count(row) > 0 && right_without.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(left.count(row) > 0 && right.count(other) > 0);
        }
    }
    nothing_matches(left_without, right, conditions);
    nothing_matches(left_with, right_without, conditions);
    join_both_left(left_with, left_without, right, conditions);
    join_both_right(left_with, right_with, right_without, conditions);
    rows_of_all_keys(left, left_column, count);
    rows_of_all_keys(right, right_column, count);
    assert forall|i: int, j: int|
        0 <= i < keys.len() && 0 <= j < keys.len() && i != j implies !#[trigger] have_a_match(
        left_of(keys[i]),
        right_of(keys[j]),
        conditions,
    ) by {
        let (first, second) = (left_of(keys[i]), right_of(keys[j]));
        assert forall|row: Row, other: Row|
            #![trigger first.count(row), second.count(other)]
            first.count(row) > 0 && second.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(left.count(row) > 0 && right.count(other) > 0);
        }
    }
    joins_of_parts_add_up(keys, left_of, right_of, conditions);
    assert(joined_by_key(left, left_column, right, right_column, conditions) =~= (|part: int|
        join(left_of(part), right_of(part), conditions)));
    assert(join(left, right, conditions) =~= join(left_with, right_with, conditions));
}

/// The rows of some families of optional rows, all together.
pub struct Family {
    pub is_present: spec_fn(int) -> bool,
    pub row_of: spec_fn(int) -> Row,
}

pub open spec fn rows_of_families(count: nat, families: Seq<Family>) -> Rows
    decreases families.len(),
{
    if families.len() == 0 {
        Multiset::empty()
    } else {
        rows_of_families(count, families.drop_last()).add(
            optional_rows(count, families.last().is_present, families.last().row_of),
        )
    }
}

/// A filter that lets through rows of one family only.
pub proof fn filter_one_family(
    count: nat,
    families: Seq<Family>,
    conditions: Seq<Expression>,
    family: int,
    passes: spec_fn(int) -> bool,
)
    requires
        forall|other: int, key: int|
            #![trigger (families[other].is_present)(key)]
            0 <= other < families.len() && other != family && 0 <= key < count && (
            families[other].is_present)(key) ==> !passes_all(conditions, (families[other].row_of)(key)),
        0 <= family < families.len(),
        forall|key: int|
            0 <= key < count ==> #[trigger] passes(key) == ((families[family].is_present)(key)
                && passes_all(conditions, (families[family].row_of)(key))),
    ensures
        filter(rows_of_families(count, families), conditions) == optional_rows(
            count,
            passes,
            families[family].row_of,
        ),
    decreases families.len(),
{
    let nothing = Multiset::<Row>::empty();
    let earlier = families.drop_last();
    let last = families.last();
    let last_rows = optional_rows(count, last.is_present, last.row_of);
    filter_both(rows_of_families(count, earlier), last_rows, conditions);
    if family == families.len() - 1 {
        filter_optional_rows(count, last.is_present, last.row_of, conditions, passes);
        filter_no_family(count, earlier, conditions);
        assert(filter(rows_of_families(count, families), conditions) =~= optional_rows(
            count,
            passes,
            last.row_of,
        ));
    } else {
        filter_one_family(count, earlier, conditions, family, passes);
        let never = |key: int| false;
        assert forall|key: int| 0 <= key < count implies #[trigger] never(key) == ((last.is_present)(key)
            && passes_all(conditions, (last.row_of)(key))) by {
            let other = families.len() - 1;
            if (families[other].is_present)(key) {
            }
        }
        filter_optional_rows(count, last.is_present, last.row_of, conditions, never);
        no_optional_rows(count, never, last.row_of);
        assert(filter(rows_of_families(count, families), conditions) =~= optional_rows(
            count,
            passes,
            families[family].row_of,
        ));
    }
}

/// A filter that lets through no row of any family.
pub proof fn filter_no_family(count: nat, families: Seq<Family>, conditions: Seq<Expression>)
    requires
        forall|other: int, key: int|
            #![trigger (families[other].is_present)(key)]
            0 <= other < families.len() && 0 <= key < count && (families[other].is_present)(key)
                ==> !passes_all(conditions, (families[other].row_of)(key)),
    ensures
        filter(rows_of_families(count, families), conditions) == Multiset::<Row>::empty(),
    decreases families.len(),
{
    let nothing = Multiset::<Row>::empty();
    if families.len() == 0 {
        assert(filter(nothing, conditions) =~= nothing);
    } else {
        let earlier = families.drop_last();
        let last = families.last();
        filter_no_family(count, earlier, conditions);
        filter_both(
            rows_of_families(count, earlier),
            optional_rows(count, last.is_present, last.row_of),
            conditions,
        );
        let never = |key: int| false;
        assert forall|key: int| 0 <= key < count implies #[trigger] never(key) == ((last.is_present)(key)
            && passes_all(conditions, (last.row_of)(key))) by {
            let other = families.len() - 1;
            if (families[other].is_present)(key) {
            }
        }
        filter_optional_rows(count, last.is_present, last.row_of, conditions, never);
        no_optional_rows(count, never, last.row_of);
        assert(filter(rows_of_families(count, families), conditions) =~= nothing);
    }
}

/// Whether a key has a row, and is one of `worker`.
pub open spec fn is_present_at(
    is_present: spec_fn(int) -> bool,
    worker_count: int,
    worker: int,
) -> spec_fn(int) -> bool {
    |key: int| is_present(key) && key % worker_count == worker
}

/// The optional rows of the keys of each worker.
pub open spec fn optional_rows_at(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    worker_count: int,
) -> spec_fn(int) -> Rows {
    |worker: int| optional_rows(count, is_present_at(is_present, worker_count, worker), row_of)
}

/// Whether a worker is the one that has `key`, and there is a row.
pub open spec fn is_row_at(is_there: bool, key: int, worker_count: int) -> spec_fn(int) -> bool {
    |worker: int| is_there && key % worker_count == worker
}

/// A row that the worker of its key has is with one of the first workers if its worker is one of
/// them.
proof fn one_worker_has_the_row(is_there: bool, row: Row, key: int, worker_count: int, workers: nat)
    requires
        0 <= key,
        0 < worker_count,
        workers <= worker_count,
    ensures
        rows_of_items(
            keys_below(workers),
            |worker: int| one_or_none(is_row_at(is_there, key, worker_count)(worker), row),
        ) == one_or_none(is_there && key % worker_count < workers, row),
    decreases workers,
{
    let rows_of = |worker: int| one_or_none(is_row_at(is_there, key, worker_count)(worker), row);
    if workers == 0 {
        assert(rows_of_items(keys_below(workers), rows_of) =~= Multiset::empty());
    } else {
        let fewer = (workers - 1) as nat;
        one_worker_has_the_row(is_there, row, key, worker_count, fewer);
        assert(keys_below(workers).drop_last() =~= keys_below(fewer));
        assert(keys_below(workers).last() == fewer);
        assert(rows_of_items(keys_below(workers), rows_of) =~= one_or_none(
            is_there && key % worker_count < workers,
            row,
        ));
    }
}

/// The optional rows of all workers together are all optional rows.
pub proof fn optional_rows_of_workers(
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
    worker_count: nat,
)
    requires
        worker_count > 0,
    ensures
        rows_of_items(
            keys_below(worker_count),
            optional_rows_at(count, is_present, row_of, worker_count as int),
        ) == optional_rows(count, is_present, row_of),
    decreases count,
{
    let workers = keys_below(worker_count);
    let rows_at = optional_rows_at(count, is_present, row_of, worker_count as int);
    if count == 0 {
        super::row_facts::items_without_rows_have_none(workers, rows_at);
    } else {
        let fewer = (count - 1) as nat;
        let key = fewer as int;
        let earlier = optional_rows_at(fewer, is_present, row_of, worker_count as int);
        let last = |worker: int|
            one_or_none(is_row_at(is_present(key), key, worker_count as int)(worker), row_of(key));
        optional_rows_of_workers(fewer, is_present, row_of, worker_count);
        one_worker_has_the_row(is_present(key), row_of(key), key, worker_count as int, worker_count);
        super::row_facts::rows_of_both_kinds(workers, earlier, last);
        assert(rows_at =~= (|worker: int| earlier(worker).add(last(worker))));
        assert(key % (worker_count as int) < worker_count);
    }
}

} // verus!
