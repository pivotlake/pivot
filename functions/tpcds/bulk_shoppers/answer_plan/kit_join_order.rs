//! Joins in another order: a plan that joins the first two of three inputs and then the third
//! returns the rows of one that joins the last two and then the first with them, if for every
//! three rows both make the same row or none.
//!
//! A tail uses this when the order of the plan pairs up many rows before a later join drops most
//! of them: it runs the joins in the other order, and proves with
//! `joins_can_be_regrouped` that the rows are those of the plan.
//!
//! The lemmas under it read a join one row at a time, and a proof of a plan can use them
//! directly: a join returns, for each row of its first input, what it makes of that row
//! (`rows_are_joined_one_by_one`), and `for_each_row_of_created`, `for_each_row_creates_the_same`
//! and `for_each_kept_row` say what several joins, or a join of filtered rows, make of each row.

use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The values of `outputs` on `row` if it passes `conditions`, and no row otherwise.
pub open spec fn select_row(conditions: Seq<Expression>, outputs: Seq<Expression>, row: Row) -> Rows {
    if passes_all(conditions, row) {
        Multiset::singleton(evaluate_each(outputs, row))
    } else {
        Multiset::empty()
    }
}

/// What a plan returns for three rows, one of each input, if it joins the first two inputs and
/// then the third: `first_conditions` and `first_outputs` are those of the first join, on a row
/// of the first input followed by a row of the second, and the others are those of the second
/// join, on a row of the first join followed by a row of the third input.
pub open spec fn rows_of_first_two_joined(
    first_conditions: Seq<Expression>,
    first_outputs: Seq<Expression>,
    second_conditions: Seq<Expression>,
    second_outputs: Seq<Expression>,
    first: Row,
    second: Row,
    third: Row,
) -> Rows {
    if passes_all(first_conditions, first + second) {
        select_row(
            second_conditions,
            second_outputs,
            evaluate_each(first_outputs, first + second) + third,
        )
    } else {
        Multiset::empty()
    }
}

/// What a plan returns for three rows, one of each input, if it joins the last two inputs and
/// then the first with them: `inner_conditions` and `inner_outputs` are those of the join of
/// the last two, on a row of the second input followed by a row of the third, and the others
/// are those of the outer join, on a row of the first input followed by a row of the inner join.
pub open spec fn rows_of_last_two_joined(
    inner_conditions: Seq<Expression>,
    inner_outputs: Seq<Expression>,
    outer_conditions: Seq<Expression>,
    outer_outputs: Seq<Expression>,
    first: Row,
    second: Row,
    third: Row,
) -> Rows {
    if passes_all(inner_conditions, second + third) {
        select_row(
            outer_conditions,
            outer_outputs,
            first + evaluate_each(inner_outputs, second + third),
        )
    } else {
        Multiset::empty()
    }
}

/// What a join returns for `row` and one row of the other input.
pub open spec fn match_of(conditions: Seq<Expression>, outputs: Seq<Expression>, row: Row) -> spec_fn(
    Row,
) -> Rows {
    |other: Row| select_row(conditions, outputs, row + other)
}

/// What a join returns for one row and all of `others`.
pub open spec fn matches_of(others: Rows, conditions: Seq<Expression>, outputs: Seq<Expression>) -> spec_fn(
    Row,
) -> Rows {
    |row: Row| for_each_row(others, match_of(conditions, outputs, row))
}

/// The rows created for the rows of both inputs are those created for each.
pub proof fn for_each_row_of_both(first: Rows, second: Rows, create: spec_fn(Row) -> Rows)
    ensures
        for_each_row(first.add(second), create) == for_each_row(first, create).add(
            for_each_row(second, create),
        ),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(for_each_row(first, create).add(for_each_row(second, create)) =~= for_each_row(
            first,
            create,
        ));
    } else {
        let row = second.choose();
        let rest = second.remove(row);
        for_each_row_of_both(first, rest, create);
        for_each_row_adds_a_row(first.add(rest), create, row);
        for_each_row_adds_a_row(rest, create, row);
        assert(second =~= rest.insert(row));
        assert(first.add(second) =~= first.add(rest).insert(row));
        assert(for_each_row(first.add(second), create) =~= for_each_row(first, create).add(
            for_each_row(second, create),
        ));
    }
}

/// The rows created for one row.
pub proof fn for_each_row_of_one(row: Row, create: spec_fn(Row) -> Rows)
    ensures
        for_each_row(Multiset::singleton(row), create) == create(row),
{
    let nothing = Multiset::<Row>::empty();
    for_each_row_adds_a_row(nothing, create, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(for_each_row(nothing, create).add(create(row)) =~= create(row));
}

/// What `create` makes of a row that `is_kept` holds for, and nothing for another row.
pub open spec fn create_for_kept(is_kept: spec_fn(Row) -> bool, create: spec_fn(Row) -> Rows) -> spec_fn(
    Row,
) -> Rows {
    |row: Row|
        if is_kept(row) {
            create(row)
        } else {
            Multiset::empty()
        }
}

/// The rows created for the rows that are kept are those created for every row, if nothing is
/// created for a row that is not kept.
pub proof fn for_each_kept_row(
    input: Rows,
    is_kept: spec_fn(Row) -> bool,
    create: spec_fn(Row) -> Rows,
)
    ensures
        for_each_row(input.filter(is_kept), create) == for_each_row(
            input,
            create_for_kept(is_kept, create),
        ),
    decreases input.len(),
{
    let nothing = Multiset::<Row>::empty();
    if input.len() == 0 {
        assert(input.filter(is_kept) =~= nothing);
    } else {
        let row = input.choose();
        let rest = input.remove(row);
        for_each_kept_row(rest, is_kept, create);
        assert(input =~= rest.insert(row));
        let kept_of_rest = rest.filter(is_kept);
        if is_kept(row) {
            assert(input.filter(is_kept) =~= kept_of_rest.insert(row));
            for_each_row_adds_a_row(kept_of_rest, create, row);
        } else {
            assert(input.filter(is_kept) =~= kept_of_rest);
            assert(for_each_row(kept_of_rest, create).add(nothing) =~= for_each_row(
                kept_of_rest,
                create,
            ));
        }
    }
}

/// The values of `expressions` on one row.
pub open spec fn read_row(expressions: Seq<Expression>) -> spec_fn(Row) -> Rows {
    |row: Row| Multiset::singleton(evaluate_each(expressions, row))
}

/// A projection returns, for each row of the input, the values of the expressions on it.
pub proof fn rows_are_projected_one_by_one(input: Rows, expressions: Seq<Expression>)
    ensures
        project(input, expressions) == for_each_row(input, read_row(expressions)),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        rows_are_projected_one_by_one(rest, expressions);
        let read = evaluate_each(expressions, row);
        assert(project(rest, expressions).insert(read) =~= project(rest, expressions).add(
            Multiset::singleton(read),
        ));
    }
}

/// Two functions that create the same rows for each row of the input create the same rows for
/// all of them.
pub proof fn for_each_row_creates_the_same(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    other: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row| input.count(row) > 0 ==> #[trigger] create(row) == other(row),
    ensures
        for_each_row(input, create) == for_each_row(input, other),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create(earlier)
            == other(earlier) by {
            assert(input.count(earlier) > 0);
        }
        for_each_row_creates_the_same(rest, create, other);
        assert(input.count(row) > 0);
    }
}

/// Creating rows for created rows is creating, for each row of the input, the rows for the rows
/// created for it.
pub proof fn for_each_row_of_created(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    create_next: spec_fn(Row) -> Rows,
    create_both: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row|
            input.count(row) > 0 ==> #[trigger] create_both(row) == for_each_row(
                create(row),
                create_next,
            ),
    ensures
        for_each_row(for_each_row(input, create), create_next) == for_each_row(input, create_both),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create_both(earlier)
            == for_each_row(create(earlier), create_next) by {
            assert(input.count(earlier) > 0);
        }
        for_each_row_of_created(rest, create, create_next, create_both);
        for_each_row_of_both(for_each_row(rest, create), create(row), create_next);
        assert(input.count(row) > 0);
    }
}

/// Projecting the rows of both inputs projects each.
pub proof fn project_both(first: Rows, second: Rows, expressions: Seq<Expression>)
    ensures
        project(first.add(second), expressions) == project(first, expressions).add(
            project(second, expressions),
        ),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(project(first, expressions).add(project(second, expressions)) =~= project(
            first,
            expressions,
        ));
    } else {
        let row = second.choose();
        let rest = second.remove(row);
        project_both(first, rest, expressions);
        project_adds_a_row(first.add(rest), expressions, row);
        project_adds_a_row(rest, expressions, row);
        assert(second =~= rest.insert(row));
        assert(first.add(second) =~= first.add(rest).insert(row));
        assert(project(first.add(second), expressions) =~= project(first, expressions).add(
            project(second, expressions),
        ));
    }
}

/// A join of one row with `others` returns what it returns for the row and each of them.
pub proof fn one_row_is_joined_with_each(
    row: Row,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    ensures
        project(filter(pair_with_each(row, others), conditions), outputs) == for_each_row(
            others,
            match_of(conditions, outputs, row),
        ),
    decreases others.len(),
{
    let nothing = Multiset::<Row>::empty();
    if others.len() == 0 {
        assert(filter(pair_with_each(row, others), conditions) =~= nothing);
    } else {
        let other = others.choose();
        let rest = others.remove(other);
        one_row_is_joined_with_each(row, rest, conditions, outputs);
        let pairs = pair_with_each(row, rest);
        let pair = row + other;
        let kept = if passes_all(conditions, pair) {
            Multiset::singleton(pair)
        } else {
            nothing
        };
        assert(filter(pairs.insert(pair), conditions) =~= filter(pairs, conditions).add(kept));
        project_both(filter(pairs, conditions), kept, outputs);
        if passes_all(conditions, pair) {
            project_adds_a_row(nothing, outputs, pair);
            assert(nothing.insert(pair) =~= kept);
            assert(project(nothing, outputs).insert(evaluate_each(outputs, pair)) =~= select_row(
                conditions,
                outputs,
                pair,
            ));
        }
        assert(project(kept, outputs) == match_of(conditions, outputs, row)(other));
    }
}

/// A join returns, for each row of the input, what it returns for the row and each row of the
/// other input.
pub proof fn rows_are_joined_one_by_one(
    input: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    ensures
        project(filter(product(input, others), conditions), outputs) == for_each_row(
            input,
            matches_of(others, conditions, outputs),
        ),
    decreases input.len(),
{
    if input.len() == 0 {
        assert(filter(product(input, others), conditions) =~= Multiset::empty());
    } else {
        let row = input.choose();
        let rest = input.remove(row);
        rows_are_joined_one_by_one(rest, others, conditions, outputs);
        one_row_is_joined_with_each(row, others, conditions, outputs);
        let (earlier, pairs) = (product(rest, others), pair_with_each(row, others));
        assert(filter(earlier.add(pairs), conditions) =~= filter(earlier, conditions).add(
            filter(pairs, conditions),
        ));
        project_both(filter(earlier, conditions), filter(pairs, conditions), outputs);
    }
}

/// Creating rows for no row, or no rows for every row, creates nothing.
pub proof fn nothing_is_created(input: Rows, create: spec_fn(Row) -> Rows)
    requires
        forall|row: Row| input.count(row) > 0 ==> #[trigger] create(row) == Multiset::<Row>::empty(),
    ensures
        for_each_row(input, create) == Multiset::<Row>::empty(),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create(earlier)
            == Multiset::<Row>::empty() by {
            assert(input.count(earlier) > 0);
        }
        nothing_is_created(rest, create);
        assert(input.count(row) > 0);
        assert(for_each_row(rest, create).add(create(row)) =~= Multiset::<Row>::empty());
    }
}

/// What the plan that joins the first two inputs first returns for a row of each of them and
/// one row of the third.
spec fn first_two_joined_with(
    first_conditions: Seq<Expression>,
    first_outputs: Seq<Expression>,
    second_conditions: Seq<Expression>,
    second_outputs: Seq<Expression>,
    first_row: Row,
    second_row: Row,
) -> spec_fn(Row) -> Rows {
    |third_row: Row|
        rows_of_first_two_joined(
            first_conditions,
            first_outputs,
            second_conditions,
            second_outputs,
            first_row,
            second_row,
            third_row,
        )
}

/// The same for the plan that joins the last two inputs first.
spec fn last_two_joined_with(
    inner_conditions: Seq<Expression>,
    inner_outputs: Seq<Expression>,
    outer_conditions: Seq<Expression>,
    outer_outputs: Seq<Expression>,
    first_row: Row,
    second_row: Row,
) -> spec_fn(Row) -> Rows {
    |third_row: Row|
        rows_of_last_two_joined(
            inner_conditions,
            inner_outputs,
            outer_conditions,
            outer_outputs,
            first_row,
            second_row,
            third_row,
        )
}

/// What the plan that joins the first two inputs first returns for a row of each of them and
/// every row of `third`.
spec fn first_two_joined_with_each(
    third: Rows,
    first_conditions: Seq<Expression>,
    first_outputs: Seq<Expression>,
    second_conditions: Seq<Expression>,
    second_outputs: Seq<Expression>,
    first_row: Row,
) -> spec_fn(Row) -> Rows {
    |second_row: Row|
        for_each_row(
            third,
            first_two_joined_with(
                first_conditions,
                first_outputs,
                second_conditions,
                second_outputs,
                first_row,
                second_row,
            ),
        )
}

/// The same for the plan that joins the last two inputs first.
spec fn last_two_joined_with_each(
    third: Rows,
    inner_conditions: Seq<Expression>,
    inner_outputs: Seq<Expression>,
    outer_conditions: Seq<Expression>,
    outer_outputs: Seq<Expression>,
    first_row: Row,
) -> spec_fn(Row) -> Rows {
    |second_row: Row|
        for_each_row(
            third,
            last_two_joined_with(
                inner_conditions,
                inner_outputs,
                outer_conditions,
                outer_outputs,
                first_row,
                second_row,
            ),
        )
}

/// The plan that joins the first two inputs first returns, for each row of the first input and
/// each row of the second, what it returns for them and each row of the third.
proof fn first_two_are_joined_row_by_row(
    first: Rows,
    second: Rows,
    third: Rows,
    first_conditions: Seq<Expression>,
    first_outputs: Seq<Expression>,
    second_conditions: Seq<Expression>,
    second_outputs: Seq<Expression>,
    create: spec_fn(Row) -> Rows,
)
    requires
        forall|first_row: Row|
            first.count(first_row) > 0 ==> #[trigger] create(first_row) == for_each_row(
                second,
                first_two_joined_with_each(
                    third,
                    first_conditions,
                    first_outputs,
                    second_conditions,
                    second_outputs,
                    first_row,
                ),
            ),
    ensures
        project(
            filter(
                product(
                    project(filter(product(first, second), first_conditions), first_outputs),
                    third,
                ),
                second_conditions,
            ),
            second_outputs,
        ) == for_each_row(first, create),
{
    let joined = project(filter(product(first, second), first_conditions), first_outputs);
    let join_third = matches_of(third, second_conditions, second_outputs);
    let join_second = matches_of(second, first_conditions, first_outputs);
    rows_are_joined_one_by_one(joined, third, second_conditions, second_outputs);
    rows_are_joined_one_by_one(first, second, first_conditions, first_outputs);
    assert forall|first_row: Row| first.count(first_row) > 0 implies #[trigger] create(first_row)
        == for_each_row(join_second(first_row), join_third) by {
        let join_row = match_of(first_conditions, first_outputs, first_row);
        let with_each = first_two_joined_with_each(
            third,
            first_conditions,
            first_outputs,
            second_conditions,
            second_outputs,
            first_row,
        );
        assert forall|second_row: Row| second.count(second_row) > 0 implies #[trigger] with_each(
            second_row,
        ) == for_each_row(join_row(second_row), join_third) by {
            let pair = first_row + second_row;
            let rows_of = first_two_joined_with(
                first_conditions,
                first_outputs,
                second_conditions,
                second_outputs,
                first_row,
                second_row,
            );
            if passes_all(first_conditions, pair) {
                let joined_row = evaluate_each(first_outputs, pair);
                for_each_row_of_one(joined_row, join_third);
                for_each_row_creates_the_same(
                    third,
                    rows_of,
                    match_of(second_conditions, second_outputs, joined_row),
                );
            } else {
                nothing_is_created(third, rows_of);
                assert(join_row(second_row) =~= Multiset::<Row>::empty());
            }
        }
        for_each_row_of_created(second, join_row, join_third, with_each);
    }
    for_each_row_of_created(first, join_second, join_third, create);
}

/// The plan that joins the last two inputs first returns, for each row of the first input and
/// each row of the second, what it returns for them and each row of the third.
proof fn last_two_are_joined_row_by_row(
    first: Rows,
    second: Rows,
    third: Rows,
    inner_conditions: Seq<Expression>,
    inner_outputs: Seq<Expression>,
    outer_conditions: Seq<Expression>,
    outer_outputs: Seq<Expression>,
    create: spec_fn(Row) -> Rows,
)
    requires
        forall|first_row: Row|
            first.count(first_row) > 0 ==> #[trigger] create(first_row) == for_each_row(
                second,
                last_two_joined_with_each(
                    third,
                    inner_conditions,
                    inner_outputs,
                    outer_conditions,
                    outer_outputs,
                    first_row,
                ),
            ),
    ensures
        project(
            filter(
                product(
                    first,
                    project(filter(product(second, third), inner_conditions), inner_outputs),
                ),
                outer_conditions,
            ),
            outer_outputs,
        ) == for_each_row(first, create),
{
    let joined = project(filter(product(second, third), inner_conditions), inner_outputs);
    let join_third = matches_of(third, inner_conditions, inner_outputs);
    rows_are_joined_one_by_one(first, joined, outer_conditions, outer_outputs);
    rows_are_joined_one_by_one(second, third, inner_conditions, inner_outputs);
    assert forall|first_row: Row| first.count(first_row) > 0 implies #[trigger] create(first_row)
        == matches_of(joined, outer_conditions, outer_outputs)(first_row) by {
        let join_first = match_of(outer_conditions, outer_outputs, first_row);
        let with_each = last_two_joined_with_each(
            third,
            inner_conditions,
            inner_outputs,
            outer_conditions,
            outer_outputs,
            first_row,
        );
        assert forall|second_row: Row| second.count(second_row) > 0 implies #[trigger] with_each(
            second_row,
        ) == for_each_row(join_third(second_row), join_first) by {
            let join_row = match_of(inner_conditions, inner_outputs, second_row);
            let rows_of = last_two_joined_with(
                inner_conditions,
                inner_outputs,
                outer_conditions,
                outer_outputs,
                first_row,
                second_row,
            );
            assert forall|third_row: Row| third.count(third_row) > 0 implies #[trigger] rows_of(
                third_row,
            ) == for_each_row(join_row(third_row), join_first) by {
                let pair = second_row + third_row;
                if passes_all(inner_conditions, pair) {
                    for_each_row_of_one(evaluate_each(inner_outputs, pair), join_first);
                }
            }
            for_each_row_of_created(third, join_row, join_first, rows_of);
        }
        for_each_row_of_created(second, join_third, join_first, with_each);
    }
    for_each_row_creates_the_same(
        first,
        create,
        matches_of(joined, outer_conditions, outer_outputs),
    );
}

/// A plan that joins `first` with `second` and then with `third` returns the rows of a plan that
/// joins `second` with `third`, and then `first` with them, if both return the same for every
/// three rows of the inputs.
pub proof fn joins_can_be_regrouped(
    first: Rows,
    second: Rows,
    third: Rows,
    first_conditions: Seq<Expression>,
    first_outputs: Seq<Expression>,
    second_conditions: Seq<Expression>,
    second_outputs: Seq<Expression>,
    inner_conditions: Seq<Expression>,
    inner_outputs: Seq<Expression>,
    outer_conditions: Seq<Expression>,
    outer_outputs: Seq<Expression>,
)
    requires
        forall|first_row: Row, second_row: Row, third_row: Row|
            first.count(first_row) > 0 && second.count(second_row) > 0 && third.count(third_row) > 0
                ==> #[trigger] rows_of_first_two_joined(
                first_conditions,
                first_outputs,
                second_conditions,
                second_outputs,
                first_row,
                second_row,
                third_row,
            ) == rows_of_last_two_joined(
                inner_conditions,
                inner_outputs,
                outer_conditions,
                outer_outputs,
                first_row,
                second_row,
                third_row,
            ),
    ensures
        project(
            filter(
                product(
                    project(filter(product(first, second), first_conditions), first_outputs),
                    third,
                ),
                second_conditions,
            ),
            second_outputs,
        ) == project(
            filter(
                product(
                    first,
                    project(filter(product(second, third), inner_conditions), inner_outputs),
                ),
                outer_conditions,
            ),
            outer_outputs,
        ),
{
    let create = |first_row: Row|
        for_each_row(
            second,
            first_two_joined_with_each(
                third,
                first_conditions,
                first_outputs,
                second_conditions,
                second_outputs,
                first_row,
            ),
        );
    let create_other = |first_row: Row|
        for_each_row(
            second,
            last_two_joined_with_each(
                third,
                inner_conditions,
                inner_outputs,
                outer_conditions,
                outer_outputs,
                first_row,
            ),
        );
    first_two_are_joined_row_by_row(
        first,
        second,
        third,
        first_conditions,
        first_outputs,
        second_conditions,
        second_outputs,
        create,
    );
    last_two_are_joined_row_by_row(
        first,
        second,
        third,
        inner_conditions,
        inner_outputs,
        outer_conditions,
        outer_outputs,
        create_other,
    );
    assert forall|first_row: Row| first.count(first_row) > 0 implies #[trigger] create(first_row)
        == create_other(first_row) by {
        let with_each = first_two_joined_with_each(
            third,
            first_conditions,
            first_outputs,
            second_conditions,
            second_outputs,
            first_row,
        );
        let other_with_each = last_two_joined_with_each(
            third,
            inner_conditions,
            inner_outputs,
            outer_conditions,
            outer_outputs,
            first_row,
        );
        assert forall|second_row: Row| second.count(second_row) > 0 implies #[trigger] with_each(
            second_row,
        ) == other_with_each(second_row) by {
            for_each_row_creates_the_same(
                third,
                first_two_joined_with(
                    first_conditions,
                    first_outputs,
                    second_conditions,
                    second_outputs,
                    first_row,
                    second_row,
                ),
                last_two_joined_with(
                    inner_conditions,
                    inner_outputs,
                    outer_conditions,
                    outer_outputs,
                    first_row,
                    second_row,
                ),
            );
        }
        for_each_row_creates_the_same(second, with_each, other_with_each);
    }
    for_each_row_creates_the_same(first, create, create_other);
}

/// Every row of a `project` has a value for each of the expressions.
pub proof fn projected_rows_have_all_columns(input: Rows, expressions: Seq<Expression>)
    ensures
        forall|row: Row| #[trigger]
            project(input, expressions).count(row) > 0 ==> row.len() == expressions.len(),
    decreases input.len(),
{
    if input.len() > 0 {
        let first = input.choose();
        let rest = input.remove(first);
        projected_rows_have_all_columns(rest, expressions);
        assert forall|row: Row| #[trigger]
            project(input, expressions).count(row) > 0 implies row.len() == expressions.len() by {
            let values = evaluate_each(expressions, first);
            assert(project(input, expressions) == project(rest, expressions).insert(values));
            if row != values {
                assert(project(rest, expressions).count(row) > 0);
            }
        }
    }
}

} // verus!
