//! Which rows the steps of a plan return, for proofs that only ask whether a row is among them,
//! and how often it is if no row is there twice.

use sql_semantics::facts::joined_rows::product_with_one_more_left;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, for_each_row, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether no row is there twice.
pub open spec fn has_each_row_once(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) <= 1
}

/// Whether every row has `width` values.
pub open spec fn have_width(rows: Rows, width: nat) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == width
}

/// A row is projected if and only if it is made from one of the rows.
pub proof fn projected_rows_have_sources(input: Rows, expressions: Seq<Expression>, row: Row)
    ensures
        project(input, expressions).count(row) > 0 <==> exists|source: Row| #[trigger]
            input.count(source) > 0 && evaluate_each(expressions, source) == row,
{
    if project(input, expressions).count(row) > 0 {
        projected_row_has_a_source(input, expressions, row);
    }
    if exists|source: Row| #[trigger]
        input.count(source) > 0 && evaluate_each(expressions, source) == row {
        let source = choose|source: Row| #[trigger]
            input.count(source) > 0 && evaluate_each(expressions, source) == row;
        project_adds_a_row(input.remove(source), expressions, source);
        assert(input.remove(source).insert(source) =~= input);
    }
}

/// The row that is made from `source` is projected.
pub proof fn source_is_projected(input: Rows, expressions: Seq<Expression>, source: Row)
    requires
        input.count(source) > 0,
    ensures
        project(input, expressions).count(evaluate_each(expressions, source)) > 0,
{
    projected_rows_have_sources(input, expressions, evaluate_each(expressions, source));
}

/// A row that only one row makes, which is there once, is projected at most once.
pub proof fn row_of_one_source_is_projected_once(
    input: Rows,
    expressions: Seq<Expression>,
    row: Row,
)
    requires
        forall|first: Row, second: Row|
            #![trigger input.count(first), input.count(second)]
            input.count(first) > 0 && input.count(second) > 0 && evaluate_each(expressions, first)
                == row && evaluate_each(expressions, second) == row ==> first == second,
        forall|source: Row| #[trigger]
            input.count(source) > 0 && evaluate_each(expressions, source) == row ==> input.count(
                source,
            ) == 1,
    ensures
        project(input, expressions).count(row) <= 1,
    decreases input.len(),
{
    if input.len() > 0 {
        let one = input.choose();
        let others = input.remove(one);
        assert(input.count(one) > 0);
        if evaluate_each(expressions, one) == row {
            if project(others, expressions).count(row) > 0 {
                projected_row_has_a_source(others, expressions, row);
                let source = choose|source: Row| #[trigger]
                    others.count(source) > 0 && evaluate_each(expressions, source) == row;
                assert(input.count(source) > 0);
                assert(source == one);
            }
        } else {
            assert forall|first: Row, second: Row|
                #![trigger others.count(first), others.count(second)]
                others.count(first) > 0 && others.count(second) > 0 && evaluate_each(
                    expressions,
                    first,
                ) == row && evaluate_each(expressions, second) == row implies first == second by {
                assert(input.count(first) > 0 && input.count(second) > 0);
            }
            assert forall|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(expressions, source)
                    == row implies others.count(source) == 1 by {
                assert(input.count(source) > 0);
            }
            row_of_one_source_is_projected_once(others, expressions, row);
        }
    }
}

/// A row followed by another one says which two rows they are, if the length of the first is
/// known.
pub proof fn pair_has_its_rows(row: Row, other: Row)
    ensures
        (row + other).take(row.len() as int) == row,
        (row + other).skip(row.len() as int) == other,
{
    assert((row + other).take(row.len() as int) =~= row);
    assert((row + other).skip(row.len() as int) =~= other);
}

/// A pair of `row` and each of `others` is there as often as the other row is.
pub proof fn count_pairs_of_row(row: Row, others: Rows, other: Row)
    ensures
        pair_with_each(row, others).count(row + other) == others.count(other),
    decreases others.len(),
{
    if others.len() > 0 {
        let one = others.choose();
        count_pairs_of_row(row, others.remove(one), other);
        pair_has_its_rows(row, other);
        pair_has_its_rows(row, one);
    }
}

/// Every pair of `row` and each of `others` is `row` followed by one of them.
pub proof fn pair_of_row_has_another(row: Row, others: Rows, pair: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(pair.skip(row.len() as int)) > 0,
        pair == row + pair.skip(row.len() as int),
    decreases others.len(),
{
    if others.len() > 0 {
        let one = others.choose();
        if pair == row + one {
            pair_has_its_rows(row, one);
        } else {
            pair_of_row_has_another(row, others.remove(one), pair);
        }
    }
}

/// Every row of a product is a left row followed by a right one.
pub proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        pair == rows.0 + rows.1,
    decreases left.len(),
{
    let one = left.choose();
    if pair_with_each(one, right).count(pair) > 0 {
        pair_of_row_has_another(one, right, pair);
        (one, pair.skip(one.len() as int))
    } else {
        find_rows_of_pair(left.remove(one), right, pair)
    }
}

/// A left row followed by a right one is in the product as often as there are such two rows,
/// if all left rows are as long.
pub proof fn count_pairs(left: Rows, right: Rows, row: Row, other: Row)
    requires
        have_width(left, row.len()),
    ensures
        product(left, right).count(row + other) == left.count(row) * right.count(other),
    decreases left.len(),
{
    if left.len() > 0 {
        let one = left.choose();
        let others = left.remove(one);
        assert(left.count(one) > 0);
        assert(have_width(others, row.len())) by {
            assert forall|any: Row| #[trigger] others.count(any) > 0 implies any.len()
                == row.len() by {
                assert(left.count(any) > 0);
            }
        }
        count_pairs(others, right, row, other);
        if one == row {
            count_pairs_of_row(row, right, other);
            assert((left.count(row) - 1) * right.count(other) + right.count(other) == left.count(
                row,
            ) * right.count(other)) by (nonlinear_arith);
        } else {
            if pair_with_each(one, right).count(row + other) > 0 {
                pair_of_row_has_another(one, right, row + other);
                pair_has_its_rows(row, other);
                pair_has_its_rows(one, (row + other).skip(one.len() as int));
                assert(false);
            }
        }
    } else {
        assert(left.count(row) == 0);
    }
}

/// The product of rows that are each there once has each pair once, if all left rows are as
/// long.
pub proof fn pairs_of_single_rows_are_single(left: Rows, right: Rows, width: nat)
    requires
        has_each_row_once(left),
        has_each_row_once(right),
        have_width(left, width),
    ensures
        has_each_row_once(product(left, right)),
{
    assert forall|pair: Row| #[trigger] product(left, right).count(pair) <= 1 by {
        if product(left, right).count(pair) > 0 {
            let (row, other) = find_rows_of_pair(left, right, pair);
            count_pairs(left, right, row, other);
            assert(left.count(row) * right.count(other) <= 1) by (nonlinear_arith)
                requires
                    left.count(row) <= 1,
                    right.count(other) <= 1,
            ;
        }
    }
}

/// A left row followed by a right one is in the product.
pub proof fn pair_is_in_product(left: Rows, right: Rows, row: Row, other: Row)
    requires
        left.count(row) > 0,
        right.count(other) > 0,
    ensures
        product(left, right).count(row + other) > 0,
{
    product_with_one_more_left(left.remove(row), right, row);
    assert(left.remove(row).insert(row) =~= left);
    count_pairs_of_row(row, right, other);
}

/// A row is among those created for each row if and only if it is created for one of them.
pub proof fn created_rows_have_sources(input: Rows, create: spec_fn(Row) -> Rows, row: Row)
    ensures
        for_each_row(input, create).count(row) > 0 <==> exists|source: Row| #[trigger]
            input.count(source) > 0 && create(source).count(row) > 0,
    decreases input.len(),
{
    if input.len() > 0 {
        let one = input.choose();
        let others = input.remove(one);
        assert(input.count(one) > 0);
        created_rows_have_sources(others, create, row);
        if for_each_row(input, create).count(row) > 0 && create(one).count(row) == 0 {
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && create(source).count(row) > 0;
            assert(input.count(source) > 0);
        }
    }
    if exists|source: Row| #[trigger] input.count(source) > 0 && create(source).count(row) > 0 {
        let source = choose|source: Row| #[trigger]
            input.count(source) > 0 && create(source).count(row) > 0;
        for_each_row_adds_a_row(input.remove(source), create, source);
        assert(input.remove(source).insert(source) =~= input);
    }
}

/// A row that only one of the items has, and only once, is among the rows of all items once.
pub proof fn row_of_one_item_is_there_once<T, V>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
    row: V,
)
    requires
        forall|i: int, j: int|
            0 <= i < j < items.len() ==> !(rows_of(#[trigger] items[i]).count(row) > 0 && rows_of(
                #[trigger] items[j],
            ).count(row) > 0),
        forall|i: int| 0 <= i < items.len() ==> rows_of(#[trigger] items[i]).count(row) <= 1,
    ensures
        rows_of_items(items, rows_of).count(row) <= 1,
        rows_of_items(items, rows_of).count(row) > 0 <==> exists|i: int|
            0 <= i < items.len() && rows_of(#[trigger] items[i]).count(row) > 0,
    decreases items.len(),
{
    if items.len() > 0 {
        let earlier = items.drop_last();
        let last = items.len() - 1;
        assert forall|i: int| 0 <= i < earlier.len() implies earlier[i] == items[i] by {}
        row_of_one_item_is_there_once(earlier, rows_of, row);
        assert(items.last() == items[last]);
        if rows_of_items(earlier, rows_of).count(row) > 0 {
            let i = choose|i: int|
                0 <= i < earlier.len() && rows_of(#[trigger] earlier[i]).count(row) > 0;
            assert(rows_of(items[i]).count(row) > 0);
            assert(rows_of(items[last]).count(row) == 0);
        }
        if exists|i: int| 0 <= i < items.len() && rows_of(#[trigger] items[i]).count(row) > 0 {
            let i = choose|i: int|
                0 <= i < items.len() && rows_of(#[trigger] items[i]).count(row) > 0;
            if i < last {
                assert(rows_of(earlier[i]).count(row) > 0);
            }
        }
    }
}

/// The rows that are kept of the first rows of a list, with one more row.
pub proof fn one_more_row_is_kept_or_not(rows: Seq<Row>, i: int, is_kept: spec_fn(Row) -> bool)
    requires
        0 <= i < rows.len(),
    ensures
        rows.take(i + 1).to_multiset().filter(is_kept) == if is_kept(rows[i]) {
            rows.take(i).to_multiset().filter(is_kept).insert(rows[i])
        } else {
            rows.take(i).to_multiset().filter(is_kept)
        },
{
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    let earlier = rows.take(i).to_multiset();
    assert(rows.take(i + 1).to_multiset() =~= earlier.insert(rows[i]));
    if is_kept(rows[i]) {
        assert(earlier.insert(rows[i]).filter(is_kept) =~= earlier.filter(is_kept).insert(rows[i]));
    } else {
        assert(earlier.insert(rows[i]).filter(is_kept) =~= earlier.filter(is_kept));
    }
}

} // verus!
