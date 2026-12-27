//! Facts about the groups of `GROUP BY` that several proofs share.

use crate::facts::properties::project_adds_a_row;
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::batch::Batch;
use crate::pipeline::verified_operator::all_rows;
use crate::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use crate::sql::expression::Expression;
use crate::sql::operator::{evaluate_each, project};
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// Whether `keys` are the keys of all groups of `input`, each once.
pub open spec fn are_group_keys(keys: Seq<Row>, input: Rows, groups: Seq<Expression>) -> bool {
    &&& keys.no_duplicates()
    &&& forall|row: Row| #[trigger]
        input.count(row) > 0 ==> keys.contains(evaluate_group_key(groups, row))
    &&& forall|i: int|
        0 <= i < keys.len() ==> select_group(input, groups, #[trigger] keys[i]).len() > 0
}

/// Whether every row of `input` is in the group of `key`.
pub open spec fn have_key(input: Rows, groups: Seq<Expression>, key: Row) -> bool {
    forall|row: Row| #[trigger] input.count(row) > 0 ==> evaluate_group_key(groups, row) == key
}

/// The rows to return for the groups with `keys`.
pub open spec fn aggregate_each(
    keys: Seq<Row>,
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
) -> Seq<Row> {
    keys.map_values(
        |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
    )
}

/// One row for each key is what `GROUP BY` returns.
pub proof fn a_row_for_each_key_is_the_aggregate(
    keys: Seq<Row>,
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
        are_group_keys(keys, input, groups),
    ensures
        aggregate_each(keys, input, groups, functions).to_multiset() == aggregate(
            input,
            groups,
            functions,
        ),
{
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let output = aggregate_each(keys, input, groups, functions);
    let all_keys = input.dom().map(key_of);
    assert forall|i: int| 0 <= i < keys.len() implies all_keys.contains(#[trigger] keys[i])
        && keys[i].len() == groups.len() by {
        let group = select_group(input, groups, keys[i]);
        let row = group.choose();
        assert(group.count(row) > 0);
        assert(input.dom().contains(row));
        assert(key_of(row) == keys[i]);
    }
    assert(output.no_duplicates()) by {
        assert forall|i: int, j: int|
            0 <= i < output.len() && 0 <= j < output.len() && i != j implies output[i]
            != output[j] by {
            assert(output[i].take(groups.len() as int) =~= keys[i]);
            assert(output[j].take(groups.len() as int) =~= keys[j]);
        }
    }
    output.lemma_multiset_has_no_duplicates();
    let expected = all_keys.map(output_row);
    assert forall|row: Row| output.contains(row) == #[trigger] expected.contains(row) by {
        if output.contains(row) {
            let i = output.index_of(row);
            assert(all_keys.contains(keys[i]));
            assert(output_row(keys[i]) == row);
        }
        if expected.contains(row) {
            let key = choose|key: Row| all_keys.contains(key) && output_row(key) == row;
            let input_row = choose|input_row: Row|
                input.dom().contains(input_row) && key_of(input_row) == key;
            assert(input.count(input_row) > 0);
            let i = keys.index_of(key);
            assert(output[i] == row);
        }
    }
    assert(output.to_multiset() =~= aggregate(input, groups, functions));
}

/// Rows with a new key are a new group, and change no other.
pub proof fn add_group(
    keys: Seq<Row>,
    input: Rows,
    groups: Seq<Expression>,
    key: Row,
    more: Rows,
)
    requires
        are_group_keys(keys, input, groups),
        have_key(more, groups, key),
        more.len() > 0,
        !keys.contains(key),
    ensures
        are_group_keys(keys.push(key), input.add(more), groups),
        select_group(input.add(more), groups, key) == more,
        forall|i: int|
            0 <= i < keys.len() ==> select_group(input.add(more), groups, #[trigger] keys[i])
                == select_group(input, groups, keys[i]),
{
    let all = input.add(more);
    let new_keys = keys.push(key);
    assert(select_group(all, groups, key) =~= more);
    assert forall|i: int| 0 <= i < keys.len() implies select_group(
        all,
        groups,
        #[trigger] keys[i],
    ) == select_group(input, groups, keys[i]) by {
        assert(keys.contains(keys[i]));
        assert(select_group(all, groups, keys[i]) =~= select_group(input, groups, keys[i]));
    }
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies new_keys.contains(
        evaluate_group_key(groups, row),
    ) by {
        let row_key = evaluate_group_key(groups, row);
        if input.count(row) > 0 {
            assert(keys.contains(row_key));
            assert(new_keys[keys.index_of(row_key)] == row_key);
        } else {
            assert(more.count(row) > 0);
            assert(new_keys[keys.len() as int] == row_key);
        }
    }
    assert forall|i: int| 0 <= i < new_keys.len() implies select_group(
        all,
        groups,
        #[trigger] new_keys[i],
    ).len() > 0 by {
        if i < keys.len() {
            assert(new_keys[i] == keys[i]);
        }
    }
}

/// Rows with the key of a group add to it, and change no other.
pub proof fn add_to_group(
    keys: Seq<Row>,
    input: Rows,
    groups: Seq<Expression>,
    group: int,
    more: Rows,
)
    requires
        are_group_keys(keys, input, groups),
        0 <= group < keys.len(),
        have_key(more, groups, keys[group]),
    ensures
        are_group_keys(keys, input.add(more), groups),
        forall|i: int|
            0 <= i < keys.len() ==> select_group(input.add(more), groups, #[trigger] keys[i])
                == if i == group {
                select_group(input, groups, keys[i]).add(more)
            } else {
                select_group(input, groups, keys[i])
            },
{
    let all = input.add(more);
    assert forall|i: int| 0 <= i < keys.len() implies select_group(
        all,
        groups,
        #[trigger] keys[i],
    ) == if i == group {
        select_group(input, groups, keys[i]).add(more)
    } else {
        select_group(input, groups, keys[i])
    } by {
        if i == group {
            assert(select_group(all, groups, keys[i]) =~= select_group(input, groups, keys[i]).add(
                more,
            ));
        } else {
            assert(select_group(all, groups, keys[i]) =~= select_group(input, groups, keys[i]));
        }
    }
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies keys.contains(
        evaluate_group_key(groups, row),
    ) by {
        assert(input.count(row) > 0 || more.count(row) > 0);
    }
}

/// Whether no row of `first` is in a group with one of `second`.
pub open spec fn share_no_group(first: Rows, second: Rows, groups: Seq<Expression>) -> bool {
    forall|a: Row, b: Row| #[trigger]
        first.count(a) > 0 && #[trigger] second.count(b) > 0 ==> evaluate_group_key(groups, a)
            != evaluate_group_key(groups, b)
}

/// Rows that share no group can be aggregated apart from each other.
pub proof fn separate_groups_add_up(
    first: Rows,
    second: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
        share_no_group(first, second, groups),
    ensures
        aggregate(first.add(second), groups, functions) == aggregate(first, groups, functions).add(
            aggregate(second, groups, functions),
        ),
{
    let all = first.add(second);
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let output_row = |input: Rows|
        |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key));
    let rows_of = |input: Rows| input.dom().map(key_of).map(output_row(input));
    assert forall|row: Row| #[trigger] first.count(row) > 0 implies select_group(
        all,
        groups,
        key_of(row),
    ) == select_group(first, groups, key_of(row)) by {
        assert(select_group(all, groups, key_of(row)) =~= select_group(
            first,
            groups,
            key_of(row),
        ));
    }
    assert forall|row: Row| #[trigger] second.count(row) > 0 implies select_group(
        all,
        groups,
        key_of(row),
    ) == select_group(second, groups, key_of(row)) by {
        assert(select_group(all, groups, key_of(row)) =~= select_group(
            second,
            groups,
            key_of(row),
        ));
    }
    assert forall|output: Row| {
        &&& #[trigger] rows_of(all).contains(output) == (rows_of(first).contains(output)
            || rows_of(second).contains(output))
        &&& !(rows_of(first).contains(output) && rows_of(second).contains(output))
    } by {
        // The input row that an output row has its key from.
        let origin = |input: Rows|
            choose|row: Row|
                input.count(row) > 0 && #[trigger] output_row(input)(key_of(row)) == output;
        assert forall|input: Rows| #[trigger] rows_of(input).contains(output) implies {
            let row = origin(input);
            &&& input.count(row) > 0
            &&& output_row(input)(key_of(row)) == output
            &&& output.take(groups.len() as int) == key_of(row)
        } by {
            let key = choose|key: Row|
                input.dom().map(key_of).contains(key) && output_row(input)(key) == output;
            let row = choose|row: Row| input.dom().contains(row) && key_of(row) == key;
            assert(input.count(row) > 0 && output_row(input)(key_of(row)) == output);
            let row = origin(input);
            assert(output.take(groups.len() as int) =~= key_of(row));
        }
        if rows_of(all).contains(output) {
            let row = origin(all);
            if first.count(row) > 0 {
                assert(first.dom().contains(row));
                assert(first.dom().map(key_of).contains(key_of(row)));
                assert(output_row(first)(key_of(row)) == output);
            } else {
                assert(second.count(row) > 0);
                assert(second.dom().contains(row));
                assert(second.dom().map(key_of).contains(key_of(row)));
                assert(output_row(second)(key_of(row)) == output);
            }
        }
        if rows_of(first).contains(output) {
            let row = origin(first);
            assert(all.count(row) > 0);
            assert(all.dom().contains(row));
            assert(all.dom().map(key_of).contains(key_of(row)));
            assert(output_row(all)(key_of(row)) == output);
        }
        if rows_of(second).contains(output) {
            let row = origin(second);
            assert(all.count(row) > 0);
            assert(all.dom().contains(row));
            assert(all.dom().map(key_of).contains(key_of(row)));
            assert(output_row(all)(key_of(row)) == output);
        }
    }
    assert forall|input: Rows| #[trigger]
        aggregate(input, groups, functions) == Multiset::from_set(rows_of(input)) by {
        assert(input.dom().map(|row: Row| evaluate_group_key(groups, row)) =~= input.dom().map(
            key_of,
        ));
        assert(rows_of(input) =~= input.dom().map(key_of).map(
            |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
        ));
    }
    assert(aggregate(all, groups, functions) =~= aggregate(first, groups, functions).add(
        aggregate(second, groups, functions),
    ));
}

/// The same for the rows of several workers, if `worker_of` tells from the key of a row
/// which worker has it.
pub proof fn groups_of_workers_add_up<T>(
    by_worker: Seq<T>,
    rows_of: spec_fn(T) -> Rows,
    worker_of: spec_fn(Row) -> int,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
        forall|w: int, row: Row|
            0 <= w < by_worker.len() && #[trigger] rows_of(by_worker[w]).count(row) > 0
                ==> worker_of(evaluate_group_key(groups, row)) == w,
    ensures
        rows_of_items(by_worker, |item: T| aggregate(rows_of(item), groups, functions))
            == aggregate(rows_of_items(by_worker, rows_of), groups, functions),
        forall|row: Row| #[trigger]
            rows_of_items(by_worker, rows_of).count(row) > 0 ==> 0 <= worker_of(
                evaluate_group_key(groups, row),
            ) < by_worker.len(),
    decreases by_worker.len(),
{
    let aggregated = |item: T| aggregate(rows_of(item), groups, functions);
    if by_worker.len() == 0 {
        assert(Multiset::<Row>::empty().dom() =~= Set::empty());
        assert(aggregate(Multiset::empty(), groups, functions) =~= Multiset::empty());
    } else {
        let earlier = by_worker.drop_last();
        let last = by_worker.len() - 1;
        assert forall|w: int, row: Row|
            0 <= w < earlier.len() && #[trigger] rows_of(earlier[w]).count(
                row,
            ) > 0 implies worker_of(evaluate_group_key(groups, row)) == w by {
            assert(earlier[w] == by_worker[w]);
        }
        groups_of_workers_add_up(earlier, rows_of, worker_of, groups, functions);
        assert(by_worker.last() == by_worker[last]);
        separate_groups_add_up(
            rows_of_items(earlier, rows_of),
            rows_of(by_worker.last()),
            groups,
            functions,
        );
    }
}

/// With `GROUP BY`, no rows give no rows.
pub proof fn no_rows_have_no_groups(
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
    ensures
        all_rows(Seq::<RecordBatch>::empty()).to_multiset() == aggregate(
            Multiset::empty(),
            groups,
            functions,
        ),
{
    let nothing = Multiset::<Row>::empty();
    let keys = Seq::<Row>::empty();
    assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
    assert(aggregate_each(keys, nothing, groups, functions) =~= Seq::empty());
    a_row_for_each_key_is_the_aggregate(keys, nothing, groups, functions);
}

/// The columns that a count does not need can be left out before.
pub proof fn projected_rows_have_the_same_counts(
    rows: Rows,
    expressions: Seq<Expression>,
    groups: Seq<Expression>,
    projected_groups: Seq<Expression>,
)
    requires
        groups.len() > 0,
        projected_groups.len() > 0,
        forall|row: Row| #[trigger]
            evaluate_group_key(groups, row) == evaluate_group_key(
                projected_groups,
                evaluate_each(expressions, row),
            ),
    ensures
        aggregate(rows, groups, seq![AggregateFunction::CountStar]) == aggregate(
            project(rows, expressions),
            projected_groups,
            seq![AggregateFunction::CountStar],
        ),
{
    let functions = seq![AggregateFunction::CountStar];
    let projected = project(rows, expressions);
    let keys = rows.dom().map(|row: Row| evaluate_group_key(groups, row));
    let projected_keys = projected.dom().map(
        |row: Row| evaluate_group_key(projected_groups, row),
    );
    let count = |key: Row| key + evaluate_aggregates(functions, select_group(rows, groups, key));
    let count_projected = |key: Row|
        key + evaluate_aggregates(functions, select_group(projected, projected_groups, key));
    assert forall|key: Row| #[trigger] count(key) == count_projected(key) by {
        projected_group_has_as_many_rows(rows, expressions, groups, projected_groups, key);
        assert(count(key) =~= count_projected(key));
    }
    assert forall|key: Row| keys.contains(key) == #[trigger] projected_keys.contains(key) by {
        projected_group_has_as_many_rows(rows, expressions, groups, projected_groups, key);
        has_key_if_the_group_has_rows(rows, groups, key);
        has_key_if_the_group_has_rows(projected, projected_groups, key);
    }
    assert(keys =~= projected_keys);
    assert(count =~= count_projected);
}

proof fn has_key_if_the_group_has_rows(rows: Rows, groups: Seq<Expression>, key: Row)
    ensures
        rows.dom().map(|row: Row| evaluate_group_key(groups, row)).contains(key) == (select_group(
            rows,
            groups,
            key,
        ).len() > 0),
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let group = select_group(rows, groups, key);
    if rows.dom().map(key_of).contains(key) {
        let row = choose|row: Row| rows.dom().contains(row) && key_of(row) == key;
        assert(group.count(row) > 0);
    }
    if group.len() > 0 {
        let row = group.choose();
        assert(group.count(row) > 0);
        assert(rows.dom().contains(row));
        assert(key_of(row) == key);
    }
}

proof fn projected_group_has_as_many_rows(
    rows: Rows,
    expressions: Seq<Expression>,
    groups: Seq<Expression>,
    projected_groups: Seq<Expression>,
    key: Row,
)
    requires
        forall|row: Row| #[trigger]
            evaluate_group_key(groups, row) == evaluate_group_key(
                projected_groups,
                evaluate_each(expressions, row),
            ),
    ensures
        select_group(rows, groups, key).len() == select_group(
            project(rows, expressions),
            projected_groups,
            key,
        ).len(),
    decreases rows.len(),
{
    let group = select_group(rows, groups, key);
    let projected_group = select_group(project(rows, expressions), projected_groups, key);
    if rows.len() == 0 {
        assert(group =~= Multiset::empty());
        assert(projected_group =~= Multiset::empty());
    } else {
        let row = rows.choose();
        assert(rows.count(row) > 0);
        let others = rows.remove(row);
        projected_group_has_as_many_rows(others, expressions, groups, projected_groups, key);
        let other_group = select_group(others, groups, key);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
        let projected_row = evaluate_each(expressions, row);
        let other_projected = select_group(project(others, expressions), projected_groups, key);
        assert(evaluate_group_key(groups, row) == evaluate_group_key(
            projected_groups,
            projected_row,
        ));
        if evaluate_group_key(groups, row) == key {
            assert(group =~= other_group.insert(row));
            assert(projected_group =~= other_projected.insert(projected_row));
        } else {
            assert(group =~= other_group);
            assert(projected_group =~= other_projected);
        }
    }
}

} // verus!
