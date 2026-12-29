//! Facts about `GROUP BY` with a function that has several right values, like a sum of floats:
//! which outputs are right for rows of one group, for rows that share no group, and for rows whose
//! sums nobody looks at.

use super::row_facts::values_with_a_row;
use sql_semantics::facts::aggregated_values::floats_have_the_value_of_each_row;
use sql_semantics::facts::group_bags::{have_key, share_no_group};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::aggregate::{
    Additions, AggregateFunction, aggregate_to_any, are_right_results, can_return,
    evaluate_group_key, find_floats, find_group_keys, has_values, select_group,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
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

/// Whether `output` is a right output of `GROUP BY` with functions that can have several right
/// values. The facts here say which outputs are right, so that other proofs need not look into
/// what makes them so.
#[verifier::opaque]
pub open spec fn is_right_output(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Rows,
) -> bool {
    aggregate_to_any(input, groups, functions)(output)
}

/// The rows that `GROUP BY` returns if `results` has the values of the functions for each group.
pub open spec fn rows_with_results(
    input: Rows,
    groups: Seq<Expression>,
    results: spec_fn(Row) -> Row,
) -> Set<Row> {
    input.dom().map(|row: Row| evaluate_group_key(groups, row)).map(|key: Row| key + results(key))
}

/// Right results give a right output.
pub proof fn right_results_give_a_right_output(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    results: spec_fn(Row) -> Row,
    output: Rows,
)
    requires
        groups.len() > 0,
        are_right_results(results, input, groups, functions),
        output == Multiset::from_set(rows_with_results(input, groups, results)),
    ensures
        is_right_output(input, groups, functions, output),
{
    reveal(is_right_output);
    assert(find_group_keys(input, groups).map(|key: Row| key + results(key)) =~= rows_with_results(
        input,
        groups,
        results,
    ));
}

/// The results that a right output was made with.
pub proof fn find_results_of_output(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Rows,
) -> (results: spec_fn(Row) -> Row)
    requires
        groups.len() > 0,
        is_right_output(input, groups, functions, output),
    ensures
        are_right_results(results, input, groups, functions),
        output == Multiset::from_set(rows_with_results(input, groups, results)),
{
    reveal(is_right_output);
    let results = choose|results: spec_fn(Row) -> Row| #[trigger]
        are_right_results(results, input, groups, functions) && output == Multiset::from_set(
            find_group_keys(input, groups).map(|key: Row| key + results(key)),
        );
    assert(find_group_keys(input, groups).map(|key: Row| key + results(key)) =~= rows_with_results(
        input,
        groups,
        results,
    ));
    results
}

/// Whether `key` is the key of a group of `input`.
pub open spec fn is_group_key(input: Rows, groups: Seq<Expression>, key: Row) -> bool {
    exists|row: Row| #[trigger] input.count(row) > 0 && evaluate_group_key(groups, row) == key
}

/// The keys of the groups are the keys of the rows.
pub proof fn group_keys_are_keys_of_rows(input: Rows, groups: Seq<Expression>, key: Row)
    requires
        groups.len() > 0,
    ensures
        find_group_keys(input, groups).contains(key) == is_group_key(input, groups, key),
        input.dom().map(|row: Row| evaluate_group_key(groups, row)).contains(key) == is_group_key(
            input,
            groups,
            key,
        ),
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = input.dom().map(key_of);
    if keys.contains(key) {
        let row = choose|row: Row| input.dom().contains(row) && key == key_of(row);
        assert(input.count(row) > 0);
    }
    if is_group_key(input, groups, key) {
        let row = choose|row: Row| #[trigger]
            input.count(row) > 0 && evaluate_group_key(groups, row) == key;
        assert(input.dom().contains(row));
        assert(key == key_of(row));
    }
}

/// Which row of the input an output row has its key from.
pub proof fn find_source_of_output_row(
    input: Rows,
    groups: Seq<Expression>,
    results: spec_fn(Row) -> Row,
    row: Row,
) -> (source: Row)
    requires
        groups.len() > 0,
        rows_with_results(input, groups, results).contains(row),
    ensures
        input.count(source) > 0,
        row == evaluate_group_key(groups, source) + results(evaluate_group_key(groups, source)),
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = input.dom().map(key_of);
    let key = choose|key: Row| keys.contains(key) && row == key + results(key);
    let source = choose|source: Row| input.dom().contains(source) && key == key_of(source);
    source
}

/// A group of the input has its row in the output.
pub proof fn group_has_its_output_row(
    input: Rows,
    groups: Seq<Expression>,
    results: spec_fn(Row) -> Row,
    source: Row,
)
    requires
        input.count(source) > 0,
    ensures
        rows_with_results(input, groups, results).contains(
            evaluate_group_key(groups, source) + results(evaluate_group_key(groups, source)),
        ),
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = input.dom().map(key_of);
    assert(input.dom().contains(source));
    assert(keys.contains(key_of(source)));
}

/// No rows give no rows.
pub proof fn no_rows_have_no_totals(groups: Seq<Expression>, functions: Seq<AggregateFunction>)
    requires
        groups.len() > 0,
    ensures
        is_right_output(Multiset::empty(), groups, functions, Multiset::empty()),
{
    let nothing = Multiset::<Row>::empty();
    let results = |key: Row| Seq::<Value>::empty();
    assert forall|key: Row| !find_group_keys(nothing, groups).contains(key) by {
        group_keys_are_keys_of_rows(nothing, groups, key);
    }
    assert(are_right_results(results, nothing, groups, functions));
    assert forall|row: Row| !rows_with_results(nothing, groups, results).contains(row) by {
        if rows_with_results(nothing, groups, results).contains(row) {
            let source = find_source_of_output_row(nothing, groups, results, row);
        }
    }
    assert(Multiset::from_set(rows_with_results(nothing, groups, results)) =~= nothing);
    right_results_give_a_right_output(nothing, groups, functions, results, nothing);
}

/// Rows that are all in one group give one row, with any right values of the functions.
pub proof fn one_group_has_one_total(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    key: Row,
    values: Row,
)
    requires
        groups.len() > 0,
        have_key(input, groups, key),
        input.len() > 0,
        values.len() == functions.len(),
        forall|i: int|
            0 <= i < functions.len() ==> can_return(#[trigger] functions[i], input, values[i]),
    ensures
        is_right_output(input, groups, functions, Multiset::singleton(key + values)),
{
    let results = |any: Row| values;
    let first = input.choose();
    assert(input.count(first) > 0);
    assert(select_group(input, groups, key) =~= input);
    assert forall|other: Row| #[trigger]
        find_group_keys(input, groups).contains(other) implies other == key by {
        group_keys_are_keys_of_rows(input, groups, other);
    }
    assert(are_right_results(results, input, groups, functions));
    let rows = rows_with_results(input, groups, results);
    assert forall|row: Row| rows.contains(row) == (row == key + values) by {
        if rows.contains(row) {
            let source = find_source_of_output_row(input, groups, results, row);
        }
        group_has_its_output_row(input, groups, results, first);
    }
    assert(Multiset::from_set(rows) =~= Multiset::singleton(key + values));
    right_results_give_a_right_output(
        input,
        groups,
        functions,
        results,
        Multiset::singleton(key + values),
    );
}

/// Rows that share no group can be aggregated apart from each other.
pub proof fn separate_groups_have_separate_totals(
    first: Rows,
    second: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    first_output: Rows,
    second_output: Rows,
)
    requires
        groups.len() > 0,
        share_no_group(first, second, groups),
        is_right_output(first, groups, functions, first_output),
        is_right_output(second, groups, functions, second_output),
    ensures
        is_right_output(first.add(second), groups, functions, first_output.add(second_output)),
{
    let all = first.add(second);
    let first_results = find_results_of_output(first, groups, functions, first_output);
    let second_results = find_results_of_output(second, groups, functions, second_output);
    let results = |key: Row|
        if is_group_key(first, groups, key) {
            first_results(key)
        } else {
            second_results(key)
        };
    assert forall|row: Row| #[trigger] first.count(row) > 0 implies {
        let key = evaluate_group_key(groups, row);
        &&& select_group(all, groups, key) == select_group(first, groups, key)
        &&& is_group_key(first, groups, key)
    } by {
        let key = evaluate_group_key(groups, row);
        assert(select_group(all, groups, key) =~= select_group(first, groups, key));
    }
    assert forall|row: Row| #[trigger] second.count(row) > 0 implies {
        let key = evaluate_group_key(groups, row);
        &&& select_group(all, groups, key) == select_group(second, groups, key)
        &&& !is_group_key(first, groups, key)
    } by {
        let key = evaluate_group_key(groups, row);
        assert(select_group(all, groups, key) =~= select_group(second, groups, key));
    }
    assert forall|key: Row| #[trigger] find_group_keys(all, groups).contains(key) implies {
        &&& results(key).len() == functions.len()
        &&& forall|i: int|
            0 <= i < functions.len() ==> can_return(
                #[trigger] functions[i],
                select_group(all, groups, key),
                results(key)[i],
            )
    } by {
        group_keys_are_keys_of_rows(all, groups, key);
        group_keys_are_keys_of_rows(first, groups, key);
        group_keys_are_keys_of_rows(second, groups, key);
        let row = choose|row: Row| #[trigger]
            all.count(row) > 0 && evaluate_group_key(groups, row) == key;
        if first.count(row) > 0 {
            assert(find_group_keys(first, groups).contains(key));
        } else {
            assert(second.count(row) > 0);
            assert(find_group_keys(second, groups).contains(key));
        }
    }
    assert(are_right_results(results, all, groups, functions));
    let all_rows = rows_with_results(all, groups, results);
    let first_rows = rows_with_results(first, groups, first_results);
    let second_rows = rows_with_results(second, groups, second_results);
    assert forall|row: Row|
        {
            &&& #[trigger] all_rows.contains(row) == (first_rows.contains(row)
                || second_rows.contains(row))
            &&& !(first_rows.contains(row) && second_rows.contains(row))
        } by {
        if all_rows.contains(row) {
            let source = find_source_of_output_row(all, groups, results, row);
            if first.count(source) > 0 {
                group_has_its_output_row(first, groups, first_results, source);
            } else {
                assert(second.count(source) > 0);
                group_has_its_output_row(second, groups, second_results, source);
            }
        }
        if first_rows.contains(row) {
            let source = find_source_of_output_row(first, groups, first_results, row);
            assert(all.count(source) > 0);
            group_has_its_output_row(all, groups, results, source);
        }
        if second_rows.contains(row) {
            let source = find_source_of_output_row(second, groups, second_results, row);
            assert(all.count(source) > 0);
            group_has_its_output_row(all, groups, results, source);
        }
        if first_rows.contains(row) && second_rows.contains(row) {
            let source = find_source_of_output_row(first, groups, first_results, row);
            let other = find_source_of_output_row(second, groups, second_results, row);
            let (key, other_key) = (
                evaluate_group_key(groups, source),
                evaluate_group_key(groups, other),
            );
            assert(key.len() == groups.len() && other_key.len() == groups.len());
            assert(row.take(groups.len() as int) =~= key);
            assert(row.take(groups.len() as int) =~= other_key);
        }
    }
    assert(Multiset::from_set(all_rows) =~= first_output.add(second_output));
    right_results_give_a_right_output(
        all,
        groups,
        functions,
        results,
        first_output.add(second_output),
    );
}

/// The same for the rows of several items, if `item_of` tells from the key of a row which item
/// has it.
pub proof fn groups_of_items_have_their_totals<T>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Rows,
    item_of: spec_fn(Row) -> int,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    outputs_of: spec_fn(T) -> Rows,
)
    requires
        groups.len() > 0,
        forall|i: int, row: Row|
            0 <= i < items.len() && #[trigger] rows_of(items[i]).count(row) > 0 ==> item_of(
                evaluate_group_key(groups, row),
            ) == i,
        forall|i: int|
            0 <= i < items.len() ==> is_right_output(
                rows_of(#[trigger] items[i]),
                groups,
                functions,
                outputs_of(items[i]),
            ),
    ensures
        is_right_output(
            rows_of_items(items, rows_of),
            groups,
            functions,
            rows_of_items(items, outputs_of),
        ),
        forall|row: Row| #[trigger]
            rows_of_items(items, rows_of).count(row) > 0 ==> 0 <= item_of(
                evaluate_group_key(groups, row),
            ) < items.len(),
    decreases items.len(),
{
    if items.len() == 0 {
        no_rows_have_no_totals(groups, functions);
    } else {
        let earlier = items.drop_last();
        let last = items.len() - 1;
        assert forall|i: int, row: Row|
            0 <= i < earlier.len() && #[trigger] rows_of(earlier[i]).count(row) > 0 implies item_of(
            evaluate_group_key(groups, row),
        ) == i by {
            assert(earlier[i] == items[i]);
        }
        assert forall|i: int| 0 <= i < earlier.len() implies is_right_output(
            rows_of(#[trigger] earlier[i]),
            groups,
            functions, outputs_of(earlier[i])) by {
            assert(earlier[i] == items[i]);
        }
        groups_of_items_have_their_totals(earlier, rows_of, item_of, groups, functions, outputs_of);
        assert(items.last() == items[last]);
        separate_groups_have_separate_totals(
            rows_of_items(earlier, rows_of),
            rows_of(items.last()),
            groups,
            functions,
            rows_of_items(earlier, outputs_of),
            outputs_of(items.last()),
        );
    }
}

/// Whether `argument` is a float or NULL on every row.
pub open spec fn has_only_floats(argument: Expression, rows: Rows) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> evaluate(argument, row) == Value::Null || evaluate(
            argument,
            row,
        ) is Float
}

/// A way to add up the floats of a group.
proof fn find_additions(argument: Expression, group: Rows) -> (additions: Additions)
    requires
        has_only_floats(argument, group),
    ensures
        additions.floats() == find_floats(argument, group),
    decreases group.len(),
{
    if group.len() == 0 {
        Additions::Zero
    } else {
        let row = group.choose();
        let others = group.remove(row);
        assert(group.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies group.count(other)
            > 0 by {}
        let earlier = find_additions(argument, others);
        floats_have_the_value_of_each_row(argument, others, row);
        assert(others.insert(row) =~= group);
        match evaluate(argument, row) {
            Value::Float(value) => {
                let additions = Additions::Add(
                    Box::new(earlier),
                    Box::new(Additions::Float(value)),
                );
                reveal_with_fuel(Additions::floats, 3);
                assert(Additions::Float(value).floats() == Multiset::singleton(
                    Value::Float(value),
                ));
                assert(additions.floats() == earlier.floats().add(
                    Additions::Float(value).floats(),
                ));
                assert(additions.floats() =~= earlier.floats().insert(Value::Float(value)));
                additions
            },
            _ => earlier,
        }
    }
}

/// A sum of floats has a right value for any group, which is a float or NULL.
pub proof fn find_sum_of_floats(argument: Expression, group: Rows) -> (total: Value)
    requires
        has_only_floats(argument, group),
    ensures
        can_return(AggregateFunction::SumOfFloats(argument), group, total),
        total == Value::Null || total is Float,
{
    if has_values(argument, group) {
        let additions = find_additions(argument, group);
        Value::Float(additions.result())
    } else {
        Value::Null
    }
}

/// What is added up of projected rows can be added up of the rows themselves, with the expression
/// that gives the same value there.
pub proof fn floats_of_projected_rows(
    rows: Rows,
    expressions: Seq<Expression>,
    argument: Expression,
    source: Expression,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate(argument, evaluate_each(expressions, row))
                == evaluate(source, row),
    ensures
        find_floats(argument, project(rows, expressions)) == find_floats(source, rows),
        has_values(argument, project(rows, expressions)) == has_values(source, rows),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(rows, expressions) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rows =~= rest.insert(row));
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate(
            argument,
            evaluate_each(expressions, other),
        ) == evaluate(source, other) by {
            assert(rows.count(other) > 0);
        }
        floats_of_projected_rows(rest, expressions, argument, source);
        project_adds_a_row(rest, expressions, row);
        let projected = evaluate_each(expressions, row);
        floats_have_the_value_of_each_row(argument, project(rest, expressions), projected);
        floats_have_the_value_of_each_row(source, rest, row);
        values_with_a_row(argument, project(rest, expressions), projected);
        values_with_a_row(source, rest, row);
    }
}

/// A sum of the same floats has the same right values.
pub proof fn same_floats_have_the_same_sums(
    argument: Expression,
    group: Rows,
    other_argument: Expression,
    other_group: Rows,
    total: Value,
)
    requires
        find_floats(argument, group) == find_floats(other_argument, other_group),
        has_values(argument, group) == has_values(other_argument, other_group),
    ensures
        can_return(AggregateFunction::SumOfFloats(argument), group, total) == can_return(
            AggregateFunction::SumOfFloats(other_argument),
            other_group,
            total,
        ),
{
}

/// Whether `total` is a right sum of the floats of a group, which is a float or NULL.
pub open spec fn is_float_sum(argument: Expression, group: Rows, total: Value) -> bool {
    &&& can_return(AggregateFunction::SumOfFloats(argument), group, total)
    &&& total == Value::Null || total is Float
}

/// Whether `row` is the key of a row of the input, followed by a float or NULL.
pub open spec fn is_total_of_a_group(row: Row, input: Rows, groups: Seq<Expression>) -> bool {
    exists|source: Row|
        {
            &&& #[trigger] input.count(source) > 0
            &&& row.len() == groups.len() + 1
            &&& row.take(groups.len() as int) == evaluate_group_key(groups, source)
            &&& row[groups.len() as int] == Value::Null || row[groups.len() as int] is Float
        }
}

/// Rows whose values are floats have a right output for a sum of them, whatever the groups are.
pub proof fn find_some_totals(input: Rows, groups: Seq<Expression>, argument: Expression) -> (output:
    Rows)
    requires
        groups.len() > 0,
        has_only_floats(argument, input),
    ensures
        is_right_output(input, groups, seq![AggregateFunction::SumOfFloats(argument)], output),
        forall|row: Row| #[trigger] output.count(row) > 0 ==> is_total_of_a_group(row, input, groups),
{
    let function = AggregateFunction::SumOfFloats(argument);
    let functions = seq![function];
    let is_right = |key: Row, total: Value|
        is_float_sum(argument, select_group(input, groups, key), total);
    let results = |key: Row|
        seq![
            choose|total: Value| #[trigger]
                is_float_sum(argument, select_group(input, groups, key), total),
        ];
    assert forall|key: Row| is_right(key, #[trigger] results(key)[0]) by {
        let group = select_group(input, groups, key);
        assert forall|row: Row| #[trigger] group.count(row) > 0 implies input.count(row) > 0 by {}
        let total = find_sum_of_floats(argument, group);
        assert(is_float_sum(argument, group, total));
    }
    assert forall|key: Row| #[trigger] find_group_keys(input, groups).contains(key) implies {
        &&& results(key).len() == functions.len()
        &&& forall|i: int|
            0 <= i < functions.len() ==> can_return(
                #[trigger] functions[i],
                select_group(input, groups, key),
                results(key)[i],
            )
    } by {
        assert(is_right(key, results(key)[0]));
    }
    assert(are_right_results(results, input, groups, functions));
    let rows = rows_with_results(input, groups, results);
    let output = Multiset::from_set(rows);
    right_results_give_a_right_output(input, groups, functions, results, output);
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies is_total_of_a_group(
        row,
        input,
        groups,
    ) by {
        assert(rows.contains(row));
        let source = find_source_of_output_row(input, groups, results, row);
        let key = evaluate_group_key(groups, source);
        assert(is_right(key, results(key)[0]));
        assert(key.len() == groups.len());
        assert(row.take(groups.len() as int) =~= key);
        assert(row[groups.len() as int] == results(key)[0]);
    }
    output
}

} // verus!
