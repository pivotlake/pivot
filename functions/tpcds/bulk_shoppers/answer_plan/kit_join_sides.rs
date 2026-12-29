//! A join with its sides swapped: a plan that pairs the rows of a first input with those of a
//! second returns the rows of the join that pairs the second with the first, with the columns
//! put back in the order of the plan.
//!
//! A tail uses this when the plan has the large input first: pivot's join keeps the rows of its
//! second input in memory.
//!
//! `second_rows_are_joined_one_by_one` reads a join one row of its second input at a time, as
//! `kit_join_order::rows_are_joined_one_by_one` does for the first.

use super::kit_join::{
    can_be_keys, columns_are_kept, equal_columns, join_on_equal_columns, joined_columns,
    keys_are_compared, keys_match, values_match,
};
use super::kit_join_order::{
    for_each_row_creates_the_same, match_of, matches_of, nothing_is_created, project_both,
    rows_are_joined_one_by_one, select_row,
};
use super::kit_pick::pick_columns_of;
use super::kit_rows::{has_values_of, sends_exactly, sends_joined, sent_rows_have_the_types};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, have_types, sends_types};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{
    evaluate_each, filter, for_each_row, passes_all, project, read_columns,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// What `create` makes of `row` and one other row.
spec fn create_with(create: spec_fn(Row, Row) -> Rows, row: Row) -> spec_fn(Row) -> Rows {
    |other: Row| create(row, other)
}

/// What `create` makes of one row and `other`.
spec fn create_before(create: spec_fn(Row, Row) -> Rows, other: Row) -> spec_fn(Row) -> Rows {
    |row: Row| create(row, other)
}

/// What `create` makes of one row and each of `others`.
spec fn create_with_each(others: Rows, create: spec_fn(Row, Row) -> Rows) -> spec_fn(Row) -> Rows {
    |row: Row| for_each_row(others, create_with(create, row))
}

/// What `create` makes of each of `rows` and one other row.
spec fn create_before_each(rows: Rows, create: spec_fn(Row, Row) -> Rows) -> spec_fn(Row) -> Rows {
    |other: Row| for_each_row(rows, create_before(create, other))
}

/// A function that creates the rows of two others for each row creates the rows of both.
pub proof fn for_each_row_creates_both(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    first: spec_fn(Row) -> Rows,
    second: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row| input.count(row) > 0 ==> #[trigger] create(row) == first(row).add(second(row)),
    ensures
        for_each_row(input, create) == for_each_row(input, first).add(for_each_row(input, second)),
    decreases input.len(),
{
    if input.len() == 0 {
        assert(for_each_row(input, create) =~= for_each_row(input, first).add(
            for_each_row(input, second),
        ));
    } else {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create(earlier)
            == first(earlier).add(second(earlier)) by {
            assert(input.count(earlier) > 0);
        }
        for_each_row_creates_both(rest, create, first, second);
        assert(input.count(row) > 0);
        assert(for_each_row(input, create) =~= for_each_row(input, first).add(
            for_each_row(input, second),
        ));
    }
}

/// Creating rows for every pair of a row of each input does not depend on which input comes
/// first.
proof fn pairs_are_made_in_either_order(
    rows: Rows,
    others: Rows,
    create: spec_fn(Row, Row) -> Rows,
)
    ensures
        for_each_row(rows, create_with_each(others, create)) == for_each_row(
            others,
            create_before_each(rows, create),
        ),
    decreases rows.len(),
{
    if rows.len() == 0 {
        nothing_is_created(others, create_before_each(rows, create));
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        pairs_are_made_in_either_order(rest, others, create);
        assert forall|other: Row| others.count(other) > 0 implies #[trigger] create_before_each(
            rows,
            create,
        )(other) == create_before_each(rest, create)(other).add(create_with(create, row)(other)) by {
            assert(create_before(create, other)(row) == create_with(create, row)(other));
        }
        for_each_row_creates_both(
            others,
            create_before_each(rows, create),
            create_before_each(rest, create),
            create_with(create, row),
        );
    }
}

/// What a join returns for one row of the first input and `other`, a row of the second.
pub open spec fn match_before(conditions: Seq<Expression>, outputs: Seq<Expression>, other: Row) -> spec_fn(
    Row,
) -> Rows {
    |row: Row| select_row(conditions, outputs, row + other)
}

/// What a join returns for all of `rows`, the first input, and one row of the second.
pub open spec fn matches_before(rows: Rows, conditions: Seq<Expression>, outputs: Seq<Expression>) -> spec_fn(
    Row,
) -> Rows {
    |other: Row| for_each_row(rows, match_before(conditions, outputs, other))
}

/// A join returns, for each row of its second input, what it returns for each row of the first
/// input and that row.
pub proof fn second_rows_are_joined_one_by_one(
    first: Rows,
    second: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    ensures
        project(filter(product(first, second), conditions), outputs) == for_each_row(
            second,
            matches_before(first, conditions, outputs),
        ),
{
    let create = |row: Row, other: Row| select_row(conditions, outputs, row + other);
    rows_are_joined_one_by_one(first, second, conditions, outputs);
    pairs_are_made_in_either_order(first, second, create);
    assert forall|row: Row| first.count(row) > 0 implies #[trigger] matches_of(
        second,
        conditions,
        outputs,
    )(row) == create_with_each(second, create)(row) by {
        assert forall|other: Row| second.count(other) > 0 implies #[trigger] match_of(
            conditions,
            outputs,
            row,
        )(other) == create_with(create, row)(other) by {}
        for_each_row_creates_the_same(
            second,
            match_of(conditions, outputs, row),
            create_with(create, row),
        );
    }
    for_each_row_creates_the_same(
        first,
        matches_of(second, conditions, outputs),
        create_with_each(second, create),
    );
    assert forall|other: Row| second.count(other) > 0 implies #[trigger] create_before_each(
        first,
        create,
    )(other) == matches_before(first, conditions, outputs)(other) by {
        assert forall|row: Row| first.count(row) > 0 implies #[trigger] create_before(
            create,
            other,
        )(row) == match_before(conditions, outputs, other)(row) by {}
        for_each_row_creates_the_same(
            first,
            create_before(create, other),
            match_before(conditions, outputs, other),
        );
    }
    for_each_row_creates_the_same(
        second,
        create_before_each(first, create),
        matches_before(first, conditions, outputs),
    );
}

/// Projecting created rows is creating the projected rows.
proof fn created_rows_are_projected(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    expressions: Seq<Expression>,
    create_projected: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row|
            input.count(row) > 0 ==> #[trigger] create_projected(row) == project(
                create(row),
                expressions,
            ),
    ensures
        project(for_each_row(input, create), expressions) == for_each_row(input, create_projected),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create_projected(
            earlier,
        ) == project(create(earlier), expressions) by {
            assert(input.count(earlier) > 0);
        }
        created_rows_are_projected(rest, create, expressions, create_projected);
        project_both(for_each_row(rest, create), create(row), expressions);
        assert(input.count(row) > 0);
    }
}

/// A join returns the rows of the join with the sides swapped, once `order` is projected from
/// them, if for every pair of rows both make the same row or none.
pub proof fn swapped_join_returns_the_same(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    swapped_conditions: Seq<Expression>,
    swapped_outputs: Seq<Expression>,
    order: Seq<Expression>,
)
    requires
        forall|row: Row, other: Row|
            #![trigger left.count(row), right.count(other)]
            left.count(row) > 0 && right.count(other) > 0 ==> select_row(
                conditions,
                outputs,
                row + other,
            ) == project(select_row(swapped_conditions, swapped_outputs, other + row), order),
    ensures
        project(filter(product(left, right), conditions), outputs) == project(
            project(filter(product(right, left), swapped_conditions), swapped_outputs),
            order,
        ),
{
    let create = |row: Row, other: Row| select_row(conditions, outputs, row + other);
    let swapped_matches = matches_of(left, swapped_conditions, swapped_outputs);
    rows_are_joined_one_by_one(left, right, conditions, outputs);
    rows_are_joined_one_by_one(right, left, swapped_conditions, swapped_outputs);
    pairs_are_made_in_either_order(left, right, create);
    assert forall|row: Row| left.count(row) > 0 implies #[trigger] matches_of(
        right,
        conditions,
        outputs,
    )(row) == create_with_each(right, create)(row) by {
        for_each_row_creates_the_same(
            right,
            match_of(conditions, outputs, row),
            create_with(create, row),
        );
    }
    for_each_row_creates_the_same(
        left,
        matches_of(right, conditions, outputs),
        create_with_each(right, create),
    );
    assert forall|other: Row| right.count(other) > 0 implies #[trigger] create_before_each(
        left,
        create,
    )(other) == project(swapped_matches(other), order) by {
        let swapped_match = match_of(swapped_conditions, swapped_outputs, other);
        assert forall|row: Row| left.count(row) > 0 implies #[trigger] create_before(
            create,
            other,
        )(row) == project(swapped_match(row), order) by {
            assert(left.count(row) > 0 && right.count(other) > 0);
        }
        created_rows_are_projected(left, swapped_match, order, create_before(create, other));
    }
    created_rows_are_projected(right, swapped_matches, order, create_before_each(left, create));
}

/// Whether every row has `width` columns.
pub open spec fn have_width(rows: Rows, width: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == width
}

/// Where the columns of a join with swapped sides are in the order of the plan: the
/// `first_count` columns of the plan's first input come after the `second_count` others.
pub open spec fn first_side_first(first_count: nat, second_count: nat) -> Seq<usize> {
    Seq::new(
        first_count + second_count,
        |i: int|
            if i < first_count {
                (second_count + i) as usize
            } else {
                (i - first_count) as usize
            },
    )
}

/// Two values match in either order.
pub proof fn values_match_either_way(value: Value, other: Value)
    ensures
        values_match(value, other) == values_match(other, value),
{
}

/// The rows of one value.
proof fn project_one_row(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(
            evaluate_each(expressions, row),
        ),
        project(Multiset::<Row>::empty(), expressions) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    project_adds_a_row(nothing, expressions, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(nothing.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
        evaluate_each(expressions, row),
    ));
}

/// A join on equal columns returns the rows of the join with the sides swapped, once the
/// columns of the first side are put first again.
pub proof fn sides_of_join_can_be_swapped(
    first: Rows,
    second: Rows,
    (first_width, second_width): (int, int),
    (first_keys, second_keys): (Seq<usize>, Seq<usize>),
    (first_output, second_output): (Seq<usize>, Seq<usize>),
)
    requires
        have_width(first, first_width),
        have_width(second, second_width),
        first_keys.len() == second_keys.len(),
        forall|i: int| 0 <= i < first_keys.len() ==> #[trigger] first_keys[i] < first_width,
        forall|i: int| 0 <= i < second_keys.len() ==> #[trigger] second_keys[i] < second_width,
        forall|i: int| 0 <= i < first_output.len() ==> #[trigger] first_output[i] < first_width,
        forall|i: int| 0 <= i < second_output.len() ==> #[trigger] second_output[i] < second_width,
        first_output.len() + second_output.len() <= usize::MAX,
    ensures
        project(
            filter(product(first, second), equal_columns(first_keys, first_width, second_keys)),
            joined_columns(first_output, first_width, second_output),
        ) == project(
            project(
                filter(
                    product(second, first),
                    equal_columns(second_keys, second_width, first_keys),
                ),
                joined_columns(second_output, second_width, first_output),
            ),
            read_columns(first_side_first(first_output.len(), second_output.len())),
        ),
{
    let conditions = equal_columns(first_keys, first_width, second_keys);
    let outputs = joined_columns(first_output, first_width, second_output);
    let swapped_conditions = equal_columns(second_keys, second_width, first_keys);
    let swapped_outputs = joined_columns(second_output, second_width, first_output);
    let order = read_columns(first_side_first(first_output.len(), second_output.len()));
    assert forall|row: Row, other: Row|
        #![trigger first.count(row), second.count(other)]
        first.count(row) > 0 && second.count(other) > 0 implies select_row(
        conditions,
        outputs,
        row + other,
    ) == project(select_row(swapped_conditions, swapped_outputs, other + row), order) by {
        keys_are_compared(row, other, first_keys, second_keys);
        keys_are_compared(other, row, second_keys, first_keys);
        assert(keys_match(row, first_keys, other, second_keys) == keys_match(
            other,
            second_keys,
            row,
            first_keys,
        )) by {
            assert forall|i: int| 0 <= i < first_keys.len() implies values_match(
                row[#[trigger] first_keys[i] as int],
                other[second_keys[i] as int],
            ) == values_match(other[#[trigger] second_keys[i] as int], row[first_keys[i] as int]) by {
                values_match_either_way(row[first_keys[i] as int], other[second_keys[i] as int]);
            }
        }
        columns_are_kept(row, other, first_output, second_output);
        columns_are_kept(other, row, second_output, first_output);
        let swapped = pick_columns(other, second_output) + pick_columns(row, first_output);
        project_one_row(swapped, order);
        assert(evaluate_each(order, swapped) =~= pick_columns(row, first_output) + pick_columns(
            other,
            second_output,
        ));
    }
    swapped_join_returns_the_same(
        first,
        second,
        conditions,
        outputs,
        swapped_conditions,
        swapped_outputs,
        order,
    );
}

/// The same rows as `join_on_equal_columns(first, second, ..)`:
/// `project(filter(product(first, second), equal_columns(..)), joined_columns(..))`. It keeps
/// all rows of `first` in memory, so that should be the smaller input.
pub fn join_keeping_first(
    first: RecordBatchOperatorSpec,
    second: RecordBatchOperatorSpec,
    (first_types, second_types): (&Vec<Type>, &Vec<Type>),
    (first_keys, second_keys): (Vec<usize>, Vec<usize>),
    (first_output, second_output): (Vec<usize>, Vec<usize>),
) -> (joined: RecordBatchOperatorSpec)
    requires
        first.worker_count() == second.worker_count(),
        sends_types(first, first_types@),
        sends_types(second, second_types@),
        can_be_keys(second_types@, second_keys@, first_types@, first_keys@),
        has_columns(first_types@, first_output@),
        has_columns(second_types@, second_output@),
        0 < first_output.len() + second_output.len() <= usize::MAX,
        !pick_columns(first_types@, first_output@).contains(Type::Variant),
    ensures
        joined.worker_count() == second.worker_count(),
        sends_types(
            joined,
            pick_columns(first_types@, first_output@) + pick_columns(second_types@, second_output@),
        ),
        sends_joined(
            joined,
            first,
            second,
            equal_columns(first_keys@, first_types.len() as int, second_keys@),
            joined_columns(first_output@, first_types.len() as int, second_output@),
        ),
        forall|first_rows: Rows, second_rows: Rows|
            #![trigger
                sends_exactly(first, first_rows, first_types@),
                sends_exactly(second, second_rows, second_types@)
            ]
            {
                &&& sends_exactly(first, first_rows, first_types@)
                &&& sends_exactly(second, second_rows, second_types@)
            } ==> sends_exactly(
                joined,
                project(
                    filter(
                        product(first_rows, second_rows),
                        equal_columns(first_keys@, first_types.len() as int, second_keys@),
                    ),
                    joined_columns(first_output@, first_types.len() as int, second_output@),
                ),
                pick_columns(first_types@, first_output@) + pick_columns(
                    second_types@,
                    second_output@,
                ),
            ),
{
    let ghost keys = (first_keys@, second_keys@);
    let ghost output = (first_output@, second_output@);
    let ghost widths = (first_types.len() as int, second_types.len() as int);
    let ghost swapped_types = pick_columns(second_types@, second_output@) + pick_columns(
        first_types@,
        first_output@,
    );
    let ghost joined_types = pick_columns(first_types@, first_output@) + pick_columns(
        second_types@,
        second_output@,
    );
    let first_count = first_output.len();
    let second_count = second_output.len();
    let mut order: Vec<usize> = Vec::with_capacity(first_count + second_count);
    for i in 0..first_count
        invariant
            first_count + second_count <= usize::MAX,
            order.len() == i,
            forall|k: int| 0 <= k < i ==> #[trigger] order[k] == second_count + k,
    {
        order.push(second_count + i);
    }
    for i in 0..second_count
        invariant
            order.len() == first_count + i,
            forall|k: int| 0 <= k < first_count ==> #[trigger] order[k] == second_count + k,
            forall|k: int| first_count <= k < first_count + i ==> #[trigger] order[k] == k - first_count,
    {
        order.push(i);
    }
    let swapped = join_on_equal_columns(
        second,
        first,
        (second_types, first_types),
        (second_keys, first_keys),
        (second_output, first_output),
    );
    proof {
        assert(order@ =~= first_side_first(first_count as nat, second_count as nat));
        assert(pick_columns(swapped_types, order@) =~= joined_types);
    }
    let joined = pick_columns_of(swapped, order, Ghost(swapped_types));
    proof {
        let conditions = equal_columns(keys.0, widths.0, keys.1);
        let outputs = joined_columns(output.0, widths.0, output.1);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] joined.can_send(sent, true) implies exists|
            first_taken: Seq<Seq<RecordBatch>>,
            second_taken: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] first.can_send(first_taken, true)
                &&& #[trigger] second.can_send(second_taken, true)
                &&& rows_of_workers(sent) == project(
                    filter(
                        product(rows_of_workers(first_taken), rows_of_workers(second_taken)),
                        conditions,
                    ),
                    outputs,
                )
            } by {
            let swapped_sent = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                swapped.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    read_columns(first_side_first(first_count as nat, second_count as nat)),
                );
            let (second_taken, first_taken) = choose|
                second_taken: Seq<Seq<RecordBatch>>,
                first_taken: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] second.can_send(second_taken, true)
                    &&& #[trigger] first.can_send(first_taken, true)
                    &&& rows_of_workers(swapped_sent) == project(
                        filter(
                            product(rows_of_workers(second_taken), rows_of_workers(first_taken)),
                            equal_columns(keys.1, widths.1, keys.0),
                        ),
                        joined_columns(output.1, widths.1, output.0),
                    )
                };
            let (first_rows, second_rows) = (
                rows_of_workers(first_taken),
                rows_of_workers(second_taken),
            );
            assert(have_types(first_taken, first_types@));
            assert(have_types(second_taken, second_types@));
            sent_rows_have_the_types(first_taken, first_types@);
            sent_rows_have_the_types(second_taken, second_types@);
            assert(have_width(first_rows, widths.0)) by {
                assert forall|row: Row| #[trigger] first_rows.count(row) > 0 implies row.len()
                    == widths.0 by {
                    assert(has_values_of(row, first_types@));
                }
            }
            assert(have_width(second_rows, widths.1)) by {
                assert forall|row: Row| #[trigger] second_rows.count(row) > 0 implies row.len()
                    == widths.1 by {
                    assert(has_values_of(row, second_types@));
                }
            }
            sides_of_join_can_be_swapped(first_rows, second_rows, widths, keys, output);
            assert(first.can_send(first_taken, true) && second.can_send(second_taken, true));
        }
        assert forall|first_rows: Rows, second_rows: Rows|
            #![trigger
                sends_exactly(first, first_rows, first_types@),
                sends_exactly(second, second_rows, second_types@)
            ]
            {
                &&& sends_exactly(first, first_rows, first_types@)
                &&& sends_exactly(second, second_rows, second_types@)
            } implies sends_exactly(
            joined,
            project(filter(product(first_rows, second_rows), conditions), outputs),
            joined_types,
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                joined.can_send(sent, true) implies rows_of_workers(sent) == project(
                filter(product(first_rows, second_rows), conditions),
                outputs,
            ) by {
                let (first_taken, second_taken) = choose|
                    first_taken: Seq<Seq<RecordBatch>>,
                    second_taken: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] first.can_send(first_taken, true)
                        &&& #[trigger] second.can_send(second_taken, true)
                        &&& rows_of_workers(sent) == project(
                            filter(
                                product(
                                    rows_of_workers(first_taken),
                                    rows_of_workers(second_taken),
                                ),
                                conditions,
                            ),
                            outputs,
                        )
                    };
            }
        }
    }
    joined
}

} // verus!
