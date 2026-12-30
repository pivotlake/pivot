//! Facts about a join that looks each row up in a table where a key is in one row only, and about
//! counting the rows that are made from the rows of one table.

use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{evaluate_each, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The condition of a join on one column of each side.
pub open spec fn equal_columns(left: int, right: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(left)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(right)),
        },
    ]
}

/// Whether `row` is one of `rows` and has `key` in `column`.
pub open spec fn is_row_with_key(rows: Rows, column: int, key: int, row: Row) -> bool {
    rows.count(row) > 0 && row[column] == Value::Integer(key)
}

pub open spec fn has_key(rows: Rows, column: int, key: int) -> bool {
    exists|row: Row| is_row_with_key(rows, column, key, row)
}

pub open spec fn row_with_key(rows: Rows, column: int, key: int) -> Row {
    choose|row: Row| is_row_with_key(rows, column, key, row)
}

/// Whether the rows have `width` columns, with an integer or NULL in `column`, and no integer is
/// there in two rows.
pub open spec fn is_keyed(rows: Rows, column: int, width: int) -> bool {
    &&& 0 <= column < width
    &&& forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> row.len() == width && (row[column] is Integer || row[column]
            == Value::Null)
    &&& forall|row: Row, other: Row|
        #![trigger rows.count(row), rows.count(other)]
        rows.count(row) > 0 && rows.count(other) > 0 && row[column] is Integer && row[column]
            == other[column] ==> row == other
    &&& forall|row: Row| #[trigger] rows.count(row) > 0 && row[column] is Integer ==> rows.count(row) == 1
}

/// A row with two columns passes the condition if both have the same integer.
pub proof fn equal_columns_have_the_same_integer(row: Row, left: int, right: int)
    requires
        0 <= left < row.len(),
        0 <= right < row.len(),
        row[left] is Integer || row[left] == Value::Null,
        row[right] is Integer || row[right] == Value::Null,
    ensures
        passes_all(equal_columns(left, right), row) == (row[left] is Integer && row[left]
            == row[right]),
{
    reveal_with_fuel(evaluate, 2);
    let conditions = equal_columns(left, right);
    assert(evaluate(conditions[0], row) == compare(row[left], CompareType::Equal, row[right]));
}

/// A table that is all of itself twice has no rows.
pub proof fn twice_itself_is_nothing(rows: Rows)
    requires
        rows == rows.add(rows),
    ensures
        rows == Multiset::<Row>::empty(),
{
    assert(rows.len() == 0);
    assert(rows =~= Multiset::empty());
}

pub proof fn project_no_rows(expressions: Seq<Expression>)
    ensures
        project(Multiset::empty(), expressions) == Multiset::<Row>::empty(),
{
}

pub proof fn project_one_row(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(
            evaluate_each(expressions, row),
        ),
{
    project_adds_a_row(Multiset::empty(), expressions, row);
    assert(Multiset::<Row>::empty().insert(row) =~= Multiset::singleton(row));
    assert(Multiset::<Row>::empty().insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
        evaluate_each(expressions, row),
    ));
}

/// A row that matches one row of the other table, which is there once, is joined with it.
proof fn join_one_row_with_its_match(row: Row, others: Rows, conditions: Seq<Expression>, found: Row)
    requires
        others.count(found) == 1,
        passes_all(conditions, row + found),
        forall|other: Row| #[trigger]
            others.count(other) > 0 && other != found ==> !passes_all(conditions, row + other),
    ensures
        join(Multiset::singleton(row), others, conditions) == Multiset::singleton(row + found),
{
    let one = Multiset::singleton(row);
    let rest = others.remove(found);
    assert(others =~= Multiset::singleton(found).add(rest));
    join_both_right(one, Multiset::singleton(found), rest, conditions);
    join_two_rows(row, found, conditions);
    assert(!have_a_match(one, rest, conditions)) by {
        if have_a_match(one, rest, conditions) {
            let (left, other) = choose|left: Row, other: Row|
                #![trigger one.count(left), rest.count(other)]
                one.count(left) > 0 && rest.count(other) > 0 && passes_all(conditions, left + other);
            assert(left == row);
            assert(others.count(other) > 0);
        }
    }
    nothing_matches(one, rest, conditions);
    assert(Multiset::singleton(row + found).add(Multiset::empty()) =~= Multiset::singleton(
        row + found,
    ));
}

/// The same with the one row on the right side of the join.
proof fn join_its_match_with_one_row(others: Rows, row: Row, conditions: Seq<Expression>, found: Row)
    requires
        others.count(found) == 1,
        passes_all(conditions, found + row),
        forall|other: Row| #[trigger]
            others.count(other) > 0 && other != found ==> !passes_all(conditions, other + row),
    ensures
        join(others, Multiset::singleton(row), conditions) == Multiset::singleton(found + row),
{
    let one = Multiset::singleton(row);
    let rest = others.remove(found);
    assert(others =~= Multiset::singleton(found).add(rest));
    join_both_left(Multiset::singleton(found), rest, one, conditions);
    join_two_rows(found, row, conditions);
    assert(!have_a_match(rest, one, conditions)) by {
        if have_a_match(rest, one, conditions) {
            let (other, right) = choose|other: Row, right: Row|
                #![trigger rest.count(other), one.count(right)]
                rest.count(other) > 0 && one.count(right) > 0 && passes_all(
                    conditions,
                    other + right,
                );
            assert(right == row);
            assert(others.count(other) > 0);
        }
    }
    nothing_matches(rest, one, conditions);
    assert(Multiset::singleton(found + row).add(Multiset::empty()) =~= Multiset::singleton(
        found + row,
    ));
}

/// What a row with a key in `column` is joined with, if the key is in one row of `others` only: that
/// row, or nothing.
pub proof fn look_up_on_the_right(row: Row, others: Rows, column: int, other_column: int, width: int)
    requires
        0 <= column < row.len(),
        row[column] is Integer || row[column] == Value::Null,
        is_keyed(others, other_column, width),
    ensures
        join(Multiset::singleton(row), others, equal_columns(column, row.len() + other_column))
            == if row[column] is Integer && has_key(others, other_column, row[column]->Integer_0) {
            Multiset::singleton(row + row_with_key(others, other_column, row[column]->Integer_0))
        } else {
            Multiset::empty()
        },
{
    let conditions = equal_columns(column, row.len() + other_column);
    let one = Multiset::singleton(row);
    assert forall|other: Row| #[trigger] others.count(other) > 0 implies passes_all(
        conditions,
        row + other,
    ) == (row[column] is Integer && row[column] == other[other_column]) by {
        let pair = row + other;
        assert(pair[column] == row[column]);
        assert(pair[row.len() + other_column] == other[other_column]);
        equal_columns_have_the_same_integer(pair, column, row.len() + other_column);
    }
    if row[column] is Integer && has_key(others, other_column, row[column]->Integer_0) {
        let found = row_with_key(others, other_column, row[column]->Integer_0);
        assert(is_row_with_key(others, other_column, row[column]->Integer_0, found));
        assert(others.count(found) == 1);
        join_one_row_with_its_match(row, others, conditions, found);
    } else {
        assert(!have_a_match(one, others, conditions)) by {
            if have_a_match(one, others, conditions) {
                let (left, other) = choose|left: Row, other: Row|
                    #![trigger one.count(left), others.count(other)]
                    one.count(left) > 0 && others.count(other) > 0 && passes_all(
                        conditions,
                        left + other,
                    );
                assert(left == row);
                assert(is_row_with_key(others, other_column, row[column]->Integer_0, other));
            }
        }
        nothing_matches(one, others, conditions);
    }
}

/// The same with the table of the keys on the left side of the join.
pub proof fn look_up_on_the_left(others: Rows, row: Row, other_column: int, column: int, width: int)
    requires
        0 <= column < row.len(),
        row[column] is Integer || row[column] == Value::Null,
        is_keyed(others, other_column, width),
    ensures
        join(others, Multiset::singleton(row), equal_columns(other_column, width + column))
            == if row[column] is Integer && has_key(others, other_column, row[column]->Integer_0) {
            Multiset::singleton(row_with_key(others, other_column, row[column]->Integer_0) + row)
        } else {
            Multiset::empty()
        },
{
    let conditions = equal_columns(other_column, width + column);
    let one = Multiset::singleton(row);
    assert forall|other: Row| #[trigger] others.count(other) > 0 implies passes_all(
        conditions,
        other + row,
    ) == (row[column] is Integer && row[column] == other[other_column]) by {
        let pair = other + row;
        assert(pair[other_column] == other[other_column]);
        assert(pair[width + column] == row[column]);
        equal_columns_have_the_same_integer(pair, other_column, width + column);
    }
    if row[column] is Integer && has_key(others, other_column, row[column]->Integer_0) {
        let found = row_with_key(others, other_column, row[column]->Integer_0);
        assert(is_row_with_key(others, other_column, row[column]->Integer_0, found));
        assert(others.count(found) == 1);
        join_its_match_with_one_row(others, row, conditions, found);
    } else {
        assert(!have_a_match(others, one, conditions)) by {
            if have_a_match(others, one, conditions) {
                let (other, right) = choose|other: Row, right: Row|
                    #![trigger others.count(other), one.count(right)]
                    others.count(other) > 0 && one.count(right) > 0 && passes_all(
                        conditions,
                        other + right,
                    );
                assert(right == row);
                assert(is_row_with_key(others, other_column, row[column]->Integer_0, other));
            }
        }
        nothing_matches(others, one, conditions);
    }
}

/// A row without a key adds no key.
pub proof fn row_without_key_adds_none(rows: Rows, row: Row, column: int, width: int)
    requires
        is_keyed(rows, column, width),
        row.len() == width,
        row[column] == Value::Null,
    ensures
        is_keyed(rows.insert(row), column, width),
        forall|key: int| #[trigger]
            has_key(rows.insert(row), column, key) == has_key(rows, column, key),
        forall|key: int|
            has_key(rows, column, key) ==> #[trigger] row_with_key(rows.insert(row), column, key)
                == row_with_key(rows, column, key),
{
    let all = rows.insert(row);
    assert forall|key: int| #[trigger] has_key(all, column, key) == has_key(rows, column, key) by {
        if has_key(rows, column, key) {
            assert(is_row_with_key(all, column, key, row_with_key(rows, column, key)));
        }
        if has_key(all, column, key) {
            assert(is_row_with_key(rows, column, key, row_with_key(all, column, key)));
        }
    }
    assert forall|key: int| has_key(rows, column, key) implies #[trigger] row_with_key(
        all,
        column,
        key,
    ) == row_with_key(rows, column, key) by {
        let (found, found_before) = (row_with_key(all, column, key), row_with_key(rows, column, key));
        assert(is_row_with_key(all, column, key, found_before));
        assert(all.count(found) > 0 && all.count(found_before) > 0);
    }
}

/// A row with a key that no row has adds this key only.
pub proof fn row_with_new_key_adds_it(rows: Rows, row: Row, column: int, width: int, key: int)
    requires
        is_keyed(rows, column, width),
        row.len() == width,
        row[column] == Value::Integer(key),
        !has_key(rows, column, key),
    ensures
        is_keyed(rows.insert(row), column, width),
        has_key(rows.insert(row), column, key),
        row_with_key(rows.insert(row), column, key) == row,
        forall|other: int|
            other != key ==> #[trigger] has_key(rows.insert(row), column, other) == has_key(
                rows,
                column,
                other,
            ),
        forall|other: int|
            has_key(rows, column, other) ==> #[trigger] row_with_key(rows.insert(row), column, other)
                == row_with_key(rows, column, other),
{
    let all = rows.insert(row);
    assert(rows.count(row) == 0) by {
        if rows.count(row) > 0 {
            assert(is_row_with_key(rows, column, key, row));
        }
    }
    assert forall|first: Row, second: Row|
        #![trigger all.count(first), all.count(second)]
        all.count(first) > 0 && all.count(second) > 0 && first[column] is Integer && first[column]
            == second[column] implies first == second by {
        if first == row && second != row {
            assert(is_row_with_key(rows, column, key, second));
        }
        if second == row && first != row {
            assert(is_row_with_key(rows, column, key, first));
        }
        if first != row && second != row {
            assert(rows.count(first) > 0 && rows.count(second) > 0);
        }
    }
    assert(is_row_with_key(all, column, key, row));
    assert(all.count(row_with_key(all, column, key)) > 0 && all.count(row) > 0);
    assert forall|other: int| other != key implies #[trigger] has_key(all, column, other)
        == has_key(rows, column, other) by {
        if has_key(rows, column, other) {
            assert(is_row_with_key(all, column, other, row_with_key(rows, column, other)));
        }
        if has_key(all, column, other) {
            assert(is_row_with_key(rows, column, other, row_with_key(all, column, other)));
        }
    }
    assert forall|other: int| has_key(rows, column, other) implies #[trigger] row_with_key(
        all,
        column,
        other,
    ) == row_with_key(rows, column, other) by {
        let (found, found_before) = (
            row_with_key(all, column, other),
            row_with_key(rows, column, other),
        );
        assert(is_row_with_key(all, column, other, found_before));
        assert(all.count(found) > 0 && all.count(found_before) > 0);
    }
}

/// The one row, if there is one.
pub open spec fn one_row(row: Option<Row>) -> Rows {
    match row {
        Some(row) => Multiset::singleton(row),
        None => Multiset::empty(),
    }
}

/// Whether `create` returns the row that `make` makes of a row, or nothing if it makes none.
pub open spec fn creates_one_row(
    create: spec_fn(Row) -> Rows,
    make: spec_fn(Row) -> Option<Row>,
) -> bool {
    forall|source: Row| #[trigger] create(source) == one_row(make(source))
}

/// How many of `rows` pass.
pub open spec fn count_passing(rows: Rows, passes: spec_fn(Row) -> bool) -> nat {
    rows.filter(passes).len()
}

pub proof fn one_more_row_is_counted(rows: Rows, row: Row, passes: spec_fn(Row) -> bool)
    ensures
        count_passing(rows.insert(row), passes) == count_passing(rows, passes) + if passes(row) {
            1nat
        } else {
            0nat
        },
{
    if passes(row) {
        assert(rows.insert(row).filter(passes) =~= rows.filter(passes).insert(row));
    } else {
        assert(rows.insert(row).filter(passes) =~= rows.filter(passes));
    }
}

pub proof fn rows_of_both_are_counted(first: Rows, second: Rows, passes: spec_fn(Row) -> bool)
    ensures
        count_passing(first.add(second), passes) == count_passing(first, passes) + count_passing(
            second,
            passes,
        ),
{
    assert(first.add(second).filter(passes) =~= first.filter(passes).add(second.filter(passes)));
}

pub proof fn no_rows_are_counted(passes: spec_fn(Row) -> bool)
    ensures
        count_passing(Multiset::empty(), passes) == 0,
{
    assert(Multiset::<Row>::empty().filter(passes) =~= Multiset::empty());
}

/// No more rows pass than there are.
pub proof fn passing_rows_are_some_rows(rows: Rows, passes: spec_fn(Row) -> bool)
    ensures
        count_passing(rows, passes) <= rows.len(),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
        no_rows_are_counted(passes);
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(others.insert(row) =~= rows);
        passing_rows_are_some_rows(others, passes);
        one_more_row_is_counted(others, row, passes);
    }
}

/// A row that passes is counted.
pub proof fn a_passing_row_is_counted(rows: Rows, passes: spec_fn(Row) -> bool, row: Row)
    requires
        rows.count(row) > 0,
        passes(row),
    ensures
        count_passing(rows, passes) > 0,
{
    let others = rows.remove(row);
    assert(others.insert(row) =~= rows);
    one_more_row_is_counted(others, row, passes);
}

/// Conditions that are the same for each of the rows let the same rows pass.
pub proof fn same_rows_pass(rows: Rows, first: spec_fn(Row) -> bool, second: spec_fn(Row) -> bool)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> first(row) == second(row),
    ensures
        rows.filter(first) == rows.filter(second),
{
    assert forall|row: Row| rows.filter(first).count(row) == rows.filter(second).count(row) by {
        if rows.count(row) > 0 {
            assert(first(row) == second(row));
        }
    }
    assert(rows.filter(first) =~= rows.filter(second));
}

/// As many made rows pass as there are rows that a passing row is made of.
pub proof fn made_rows_pass_as_often(
    sources: Rows,
    create: spec_fn(Row) -> Rows,
    make: spec_fn(Row) -> Option<Row>,
    makes_passing: spec_fn(Row) -> bool,
    passes: spec_fn(Row) -> bool,
)
    requires
        creates_one_row(create, make),
        forall|source: Row| #[trigger]
            sources.count(source) > 0 ==> makes_passing(source) == (make(source) matches Some(row)
                && passes(row)),
    ensures
        count_passing(for_each_row(sources, create), passes) == count_passing(
            sources,
            makes_passing,
        ),
    decreases sources.len(),
{
    if sources.len() == 0 {
        assert(sources =~= Multiset::empty());
        no_rows_are_counted(passes);
        no_rows_are_counted(makes_passing);
    } else {
        let source = sources.choose();
        let others = sources.remove(source);
        assert(sources.count(source) > 0);
        assert(others.insert(source) =~= sources);
        made_rows_pass_as_often(others, create, make, makes_passing, passes);
        for_each_row_adds_a_row(others, create, source);
        rows_of_both_are_counted(for_each_row(others, create), create(source), passes);
        one_more_row_is_counted(others, source, makes_passing);
        assert(create(source) == one_row(make(source)));
        match make(source) {
            Some(row) => {
                assert(Multiset::<Row>::empty().insert(row) =~= Multiset::singleton(row));
                one_more_row_is_counted(Multiset::empty(), row, passes);
                no_rows_are_counted(passes);
            },
            None => {
                no_rows_are_counted(passes);
            },
        }
    }
}

/// Every made row is made of one of the rows.
pub proof fn a_made_row_has_a_source(
    sources: Rows,
    create: spec_fn(Row) -> Rows,
    make: spec_fn(Row) -> Option<Row>,
    row: Row,
)
    requires
        creates_one_row(create, make),
        for_each_row(sources, create).count(row) > 0,
    ensures
        exists|source: Row| #[trigger] sources.count(source) > 0 && make(source) == Some(row),
    decreases sources.len(),
{
    if sources.len() > 0 {
        let source = sources.choose();
        let others = sources.remove(source);
        assert(sources.count(source) > 0);
        assert(create(source) == one_row(make(source)));
        if create(source).count(row) > 0 {
            assert(make(source) == Some(row));
        } else {
            a_made_row_has_a_source(others, create, make, row);
            let found = choose|found: Row| #[trigger]
                others.count(found) > 0 && make(found) == Some(row);
            assert(sources.count(found) > 0);
        }
    }
}

/// Rows that nothing is made of can be left out.
pub proof fn rows_that_make_nothing_do_not_matter(
    some: Rows,
    all: Rows,
    create: spec_fn(Row) -> Rows,
    make: spec_fn(Row) -> Option<Row>,
)
    requires
        creates_one_row(create, make),
        some.subset_of(all),
        all.filter(|source: Row| make(source) is Some).subset_of(some),
    ensures
        for_each_row(some, create) == for_each_row(all, create),
    decreases all.len(),
{
    if all.len() == 0 {
        assert(all =~= Multiset::empty());
        assert(some =~= Multiset::empty());
    } else {
        let makes_one = |source: Row| make(source) is Some;
        let source = all.choose();
        let others = all.remove(source);
        assert(all.count(source) > 0);
        assert(others.insert(source) =~= all);
        for_each_row_adds_a_row(others, create, source);
        assert(create(source) == one_row(make(source)));
        if some.count(source) == all.count(source) {
            let fewer = some.remove(source);
            assert(fewer.insert(source) =~= some);
            assert(fewer.subset_of(others));
            assert(others.filter(makes_one).subset_of(fewer)) by {
                assert forall|row: Row| others.filter(makes_one).count(row) <= fewer.count(row) by {
                    assert(all.filter(makes_one).count(row) <= some.count(row));
                }
            }
            rows_that_make_nothing_do_not_matter(fewer, others, create, make);
            for_each_row_adds_a_row(fewer, create, source);
        } else {
            assert(some.count(source) < all.count(source));
            assert(!makes_one(source)) by {
                assert(all.filter(makes_one).count(source) <= some.count(source));
            }
            assert(some.subset_of(others));
            assert(others.filter(makes_one).subset_of(some)) by {
                assert forall|row: Row| others.filter(makes_one).count(row) <= some.count(row) by {
                    assert(all.filter(makes_one).count(row) <= some.count(row));
                }
            }
            rows_that_make_nothing_do_not_matter(some, others, create, make);
            assert(for_each_row(others, create).add(Multiset::empty()) =~= for_each_row(
                others,
                create,
            ));
        }
    }
}

} // verus!
