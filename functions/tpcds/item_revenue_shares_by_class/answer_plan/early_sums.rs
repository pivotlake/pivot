//! Rows can be added up by their key before they are joined on it. A row of the other input is
//! joined with all rows of its key or with none, so a group of the join gets the same sum from
//! one total for each key as from the rows themselves.

use sql_semantics::facts::aggregated_values::{sum_adds_a_row, sums_add_up};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::facts::joined_rows::{join, join_both_left, join_both_right, join_two_rows};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    find_summand, has_values, select_group, sum,
};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// The key, which is the first column.
pub open spec fn first_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The amount, which is the second column.
pub open spec fn amount() -> Expression {
    Expression::Column(1)
}

/// The sum of an argument.
pub open spec fn sum_of(argument: Expression) -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument, scale: 2 }]
}

/// One total for each key.
pub open spec fn totals_by_key(rows: Rows) -> Rows {
    aggregate(rows, first_column(), sum_of(amount()))
}

pub open spec fn is_key(value: Value) -> bool {
    value is Null || value is Integer
}

/// Whether the rows have a key and an amount.
pub open spec fn have_keys(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() >= 2 && is_key(row[0])
}

/// Whether two groups have the same sum, and both have rows or none does.
pub open spec fn has_same_sum(argument: Expression, group: Rows, other_argument: Expression, other: Rows) -> bool {
    &&& (group.len() > 0) == (other.len() > 0)
    &&& sum(argument, group) == sum(other_argument, other)
    &&& has_values(argument, group) == has_values(other_argument, other)
}

/// Whether both have the same sum for a key.
pub open spec fn agree_on(rows: Rows, others: Rows, key: Row) -> bool {
    has_same_sum(
        amount(),
        select_group(rows, first_column(), key),
        amount(),
        select_group(others, first_column(), key),
    )
}

proof fn one_more_value(argument: Expression, group: Rows, row: Row)
    ensures
        has_values(argument, group.insert(row)) == (has_values(argument, group) || evaluate(
            argument,
            row,
        ) != Value::Null),
{
    let all = group.insert(row);
    assert(all.count(row) > 0);
    if has_values(argument, group) {
        let found = choose|found: Row| #[trigger]
            group.count(found) > 0 && evaluate(argument, found) != Value::Null;
        assert(all.count(found) > 0);
    }
    if has_values(argument, all) {
        let found = choose|found: Row| #[trigger]
            all.count(found) > 0 && evaluate(argument, found) != Value::Null;
        assert(found == row || group.count(found) > 0);
    }
}

proof fn values_of_both(argument: Expression, first: Rows, second: Rows)
    ensures
        has_values(argument, first.add(second)) == (has_values(argument, first) || has_values(
            argument,
            second,
        )),
{
    let all = first.add(second);
    if has_values(argument, first) {
        let row = choose|row: Row| #[trigger]
            first.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(all.count(row) > 0);
    }
    if has_values(argument, second) {
        let row = choose|row: Row| #[trigger]
            second.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(all.count(row) > 0);
    }
    if has_values(argument, all) {
        let row = choose|row: Row| #[trigger]
            all.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(first.count(row) > 0 || second.count(row) > 0);
    }
}

proof fn no_values_add_up_to_nothing(argument: Expression, group: Rows)
    requires
        !has_values(argument, group),
    ensures
        sum(argument, group) == 0,
    decreases group.len(),
{
    if group.len() > 0 {
        let row = group.choose();
        assert(group.count(row) > 0);
        let others = group.remove(row);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies evaluate(
            argument,
            other,
        ) == Value::Null by {
            assert(group.count(other) > 0);
        }
        no_values_add_up_to_nothing(argument, others);
    }
}

/// The total of a key is the sum of its rows.
proof fn totals_agree_on(rows: Rows, key: Row)
    ensures
        agree_on(rows, totals_by_key(rows), key),
{
    let groups = first_column();
    let functions = sum_of(amount());
    let totals = totals_by_key(rows);
    let keys = rows.dom().map(|row: Row| evaluate_group_key(groups, row));
    let total_of = |key: Row|
        key + evaluate_aggregates(functions, select_group(rows, groups, key));
    assert(totals == Multiset::from_set(keys.map(total_of)));
    let (own, total) = (select_group(rows, groups, key), select_group(totals, groups, key));
    assert forall|row: Row| #[trigger] total.count(row) > 0 implies total.count(row) == 1 && row
        == total_of(key) && keys.contains(key) by {
        assert(totals.count(row) > 0);
        assert(keys.map(total_of).contains(row));
        let found = choose|found: Row| keys.contains(found) && total_of(found) == row;
        let source = choose|source: Row|
            rows.dom().contains(source) && evaluate_group_key(groups, source) == found;
        assert(found.len() == 1);
        assert(row[0] == found[0]);
        assert(evaluate_group_key(groups, row) =~= found);
    }
    let nothing = Multiset::<Row>::empty();
    if own.len() > 0 {
        let source = own.choose();
        assert(own.count(source) > 0);
        assert(rows.dom().contains(source));
        assert(keys.contains(key));
        let row = total_of(key);
        assert(keys.map(total_of).contains(row));
        assert(totals.count(row) > 0);
        assert(key.len() == 1);
        assert(evaluate_group_key(groups, row) =~= key);
        assert(total =~= nothing.insert(row));
        assert(row[1] == evaluate_aggregate(functions[0], own));
        sum_adds_a_row(amount(), nothing, row);
        one_more_value(amount(), nothing, row);
        if !has_values(amount(), own) {
            no_values_add_up_to_nothing(amount(), own);
        }
    } else {
        assert(own =~= nothing);
        assert(total =~= nothing) by {
            assert forall|row: Row| total.count(row) == 0 by {
                if total.count(row) > 0 {
                    let source = choose|source: Row|
                        rows.dom().contains(source) && evaluate_group_key(groups, source) == key;
                    assert(own.count(source) > 0);
                }
            }
        }
    }
}

/// Whether the column is equal to the first one after the row.
pub open spec fn is_key_after(column: int, width: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(column)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(width)),
        },
    ]
}

/// The rows of a join on the key.
pub open spec fn join_on_key(
    items: Rows,
    rows: Rows,
    (column, width): (int, int),
    outputs: Seq<Expression>,
) -> Rows {
    project(filter(product(items, rows), is_key_after(column, width)), outputs)
}

/// Whether the groups of the join only read the first input, and its sum the amount.
pub open spec fn groups_read_items(
    width: int,
    outputs: Seq<Expression>,
    groups: Seq<Expression>,
    item_groups: Seq<Expression>,
    argument: Expression,
) -> bool {
    forall|item: Row, row: Row|
        item.len() == width && row.len() >= 2 ==> {
            let joined = #[trigger] evaluate_each(outputs, item + row);
            &&& evaluate_group_key(groups, joined) == evaluate_group_key(item_groups, item)
            &&& evaluate(argument, joined) == row[1]
        }
}

proof fn keys_match_if_equal(item: Row, row: Row, column: int)
    requires
        0 <= column < item.len(),
        is_key(item[column]),
        row.len() >= 2,
        is_key(row[0]),
    ensures
        passes_all(is_key_after(column, item.len() as int), item + row) == (item[column]
            != Value::Null && item[column] == row[0]),
{
    reveal_with_fuel(evaluate, 2);
    let pair = item + row;
    let conditions = is_key_after(column, item.len() as int);
    assert(pair[column] == item[column]);
    assert(pair[item.len() as int] == row[0]);
    let compared = evaluate(conditions[0], pair);
    assert(passes_all(conditions, pair) == (compared == Value::Boolean(true)));
}

/// What one item gets of the join: the rows of its key, in its own group.
proof fn one_item_gets_the_rows_of_its_key(
    item: Row,
    rows: Rows,
    (column, width): (int, int),
    outputs: Seq<Expression>,
    groups: Seq<Expression>,
    item_groups: Seq<Expression>,
    argument: Expression,
    group: Row,
)
    requires
        0 <= column < width,
        item.len() == width,
        is_key(item[column]),
        have_keys(rows),
        groups_read_items(width, outputs, groups, item_groups, argument),
    ensures
        ({
            let found = select_group(
                join_on_key(Multiset::singleton(item), rows, (column, width), outputs),
                groups,
                group,
            );
            if item[column] != Value::Null && evaluate_group_key(item_groups, item) == group {
                has_same_sum(
                    argument,
                    found,
                    amount(),
                    select_group(rows, first_column(), seq![item[column]]),
                )
            } else {
                found == Multiset::<Row>::empty()
            }
        }),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    let one = Multiset::singleton(item);
    let conditions = is_key_after(column, width);
    let key = seq![item[column]];
    let joined = join_on_key(one, rows, (column, width), outputs);
    if rows.len() == 0 {
        assert(rows =~= nothing);
        join_both_right(one, nothing, nothing, conditions);
        assert(nothing.add(nothing) =~= nothing);
        let none = join(one, nothing, conditions);
        assert(none =~= nothing) by {
            assert forall|pair: Row| none.count(pair) == 0 by {
                assert(none.add(none).count(pair) == none.count(pair) + none.count(pair));
            }
        }
        assert(project(nothing, outputs) =~= nothing);
        assert(select_group(joined, groups, group) =~= nothing);
        assert(select_group(rows, first_column(), key) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rest.add(Multiset::singleton(row)) =~= rows);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len() >= 2
            && is_key(other[0]) by {
            assert(rows.count(other) > 0);
        }
        one_item_gets_the_rows_of_its_key(
            item,
            rest,
            (column, width),
            outputs,
            groups,
            item_groups,
            argument,
            group,
        );
        join_both_right(one, rest, Multiset::singleton(row), conditions);
        join_two_rows(item, row, conditions);
        keys_match_if_equal(item, row, column);
        let before = join(one, rest, conditions);
        let joined_before = project(before, outputs);
        let own_before = select_group(rest, first_column(), key);
        assert(evaluate_group_key(first_column(), row) =~= seq![row[0]]);
        assert(seq![row[0]][0] == row[0] && key[0] == item[column]);
        if item[column] != Value::Null && item[column] == row[0] {
            let made = evaluate_each(outputs, item + row);
            assert(join(one, rows, conditions) =~= before.insert(item + row));
            project_adds_a_row(before, outputs, item + row);
            assert(joined == joined_before.insert(made));
            assert(select_group(rows, first_column(), key) =~= own_before.insert(row));
            if evaluate_group_key(item_groups, item) == group {
                let found = select_group(joined_before, groups, group);
                assert(select_group(joined, groups, group) =~= found.insert(made));
                sum_adds_a_row(argument, found, made);
                sum_adds_a_row(amount(), own_before, row);
                one_more_value(argument, found, made);
                one_more_value(amount(), own_before, row);
            } else {
                assert(select_group(joined, groups, group) =~= select_group(
                    joined_before,
                    groups,
                    group,
                ));
            }
        } else {
            assert(join(one, rows, conditions) =~= before);
            if item[column] != Value::Null {
                assert(select_group(rows, first_column(), key) =~= own_before);
            }
        }
    }
}

/// A group of a join has the rows that each part of the first input gets.
proof fn select_group_of_both(
    first: Rows,
    second: Rows,
    rows: Rows,
    (column, width): (int, int),
    outputs: Seq<Expression>,
    groups: Seq<Expression>,
    group: Row,
)
    ensures
        select_group(
            join_on_key(first.add(second), rows, (column, width), outputs),
            groups,
            group,
        ) == select_group(join_on_key(first, rows, (column, width), outputs), groups, group).add(
            select_group(join_on_key(second, rows, (column, width), outputs), groups, group),
        ),
{
    let conditions = is_key_after(column, width);
    join_both_left(first, second, rows, conditions);
    project_both(join(first, rows, conditions), join(second, rows, conditions), outputs);
    assert(select_group(
        join_on_key(first.add(second), rows, (column, width), outputs),
        groups,
        group,
    ) =~= select_group(join_on_key(first, rows, (column, width), outputs), groups, group).add(
        select_group(join_on_key(second, rows, (column, width), outputs), groups, group),
    ));
}

/// A group of the join has the same sum with the totals as with the rows.
proof fn groups_of_joins_agree(
    items: Rows,
    rows: Rows,
    (column, width): (int, int),
    (outputs, total_outputs): (Seq<Expression>, Seq<Expression>),
    groups: Seq<Expression>,
    item_groups: Seq<Expression>,
    argument: Expression,
    group: Row,
)
    requires
        0 <= column < width,
        forall|item: Row| #[trigger]
            items.count(item) > 0 ==> item.len() == width && is_key(item[column]),
        have_keys(rows),
        have_keys(totals_by_key(rows)),
        groups_read_items(width, outputs, groups, item_groups, argument),
        groups_read_items(width, total_outputs, groups, item_groups, argument),
    ensures
        has_same_sum(
            argument,
            select_group(join_on_key(items, rows, (column, width), outputs), groups, group),
            argument,
            select_group(
                join_on_key(items, totals_by_key(rows), (column, width), total_outputs),
                groups,
                group,
            ),
        ),
    decreases items.len(),
{
    let nothing = Multiset::<Row>::empty();
    let conditions = is_key_after(column, width);
    let totals = totals_by_key(rows);
    if items.len() == 0 {
        assert(items =~= nothing);
        assert(product(items, rows) =~= nothing);
        assert(product(items, totals) =~= nothing);
        assert(filter(nothing, conditions) =~= nothing);
        assert(project(nothing, outputs) =~= nothing);
        assert(project(nothing, total_outputs) =~= nothing);
    } else {
        let item = items.choose();
        let rest = items.remove(item);
        let one = Multiset::singleton(item);
        assert(items.count(item) > 0);
        assert(rest.add(one) =~= items);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len() == width
            && is_key(other[column]) by {
            assert(items.count(other) > 0);
        }
        groups_of_joins_agree(
            rest,
            rows,
            (column, width),
            (outputs, total_outputs),
            groups,
            item_groups,
            argument,
            group,
        );
        totals_agree_on(rows, seq![item[column]]);
        select_group_of_both(rest, one, rows, (column, width), outputs, groups, group);
        select_group_of_both(rest, one, totals, (column, width), total_outputs, groups, group);
        let of_rest = select_group(
            join_on_key(rest, rows, (column, width), outputs),
            groups,
            group,
        );
        let of_one = select_group(join_on_key(one, rows, (column, width), outputs), groups, group);
        let totals_of_rest = select_group(
            join_on_key(rest, totals, (column, width), total_outputs),
            groups,
            group,
        );
        let totals_of_one = select_group(
            join_on_key(one, totals, (column, width), total_outputs),
            groups,
            group,
        );
        one_item_gets_the_rows_of_its_key(
            item,
            rows,
            (column, width),
            outputs,
            groups,
            item_groups,
            argument,
            group,
        );
        one_item_gets_the_rows_of_its_key(
            item,
            totals,
            (column, width),
            total_outputs,
            groups,
            item_groups,
            argument,
            group,
        );
        sums_add_up(argument, of_rest, of_one);
        sums_add_up(argument, totals_of_rest, totals_of_one);
        values_of_both(argument, of_rest, of_one);
        values_of_both(argument, totals_of_rest, totals_of_one);
    }
}

/// Inputs whose groups all have the same sums have the same aggregate.
proof fn same_sums_are_the_same_aggregate(
    rows: Rows,
    others: Rows,
    groups: Seq<Expression>,
    argument: Expression,
)
    requires
        groups.len() > 0,
        forall|group: Row| #[trigger]
            has_same_sum(
                argument,
                select_group(rows, groups, group),
                argument,
                select_group(others, groups, group),
            ),
    ensures
        aggregate(rows, groups, sum_of(argument)) == aggregate(others, groups, sum_of(argument)),
{
    let all_keys = rows.dom().map(|row: Row| evaluate_group_key(groups, row));
    let keys = all_keys.to_seq();
    all_keys.lemma_to_seq_no_duplicates();
    assert forall|key: Row| #[trigger]
        keys.contains(key) == (select_group(rows, groups, key).len() > 0) by {
        all_keys.lemma_to_seq_to_set_id();
        assert(keys.to_set().contains(key) == all_keys.contains(key));
        let own = select_group(rows, groups, key);
        if all_keys.contains(key) {
            let row = choose|row: Row|
                rows.dom().contains(row) && evaluate_group_key(groups, row) == key;
            assert(own.count(row) > 0);
        }
        if own.len() > 0 {
            let row = own.choose();
            assert(own.count(row) > 0);
            assert(rows.dom().contains(row));
        }
    }
    assert forall|input: Rows| input == rows || input == others implies #[trigger] are_group_keys(
        keys,
        input,
        groups,
    ) by {
        assert forall|row: Row| #[trigger] input.count(row) > 0 implies keys.contains(
            evaluate_group_key(groups, row),
        ) by {
            let key = evaluate_group_key(groups, row);
            assert(select_group(input, groups, key).count(row) > 0);
            assert(has_same_sum(
                argument,
                select_group(rows, groups, key),
                argument,
                select_group(others, groups, key),
            ));
        }
        assert forall|i: int| 0 <= i < keys.len() implies select_group(
            input,
            groups,
            #[trigger] keys[i],
        ).len() > 0 by {
            assert(keys.contains(keys[i]));
            assert(has_same_sum(
                argument,
                select_group(rows, groups, keys[i]),
                argument,
                select_group(others, groups, keys[i]),
            ));
        }
    }
    let functions = sum_of(argument);
    a_row_for_each_key_is_the_aggregate(keys, rows, groups, functions);
    a_row_for_each_key_is_the_aggregate(keys, others, groups, functions);
    let expected = aggregate_each(keys, rows, groups, functions);
    let made = aggregate_each(keys, others, groups, functions);
    assert forall|i: int| 0 <= i < keys.len() implies expected[i] == made[i] by {
        let (own, other) = (
            select_group(rows, groups, keys[i]),
            select_group(others, groups, keys[i]),
        );
        assert(has_same_sum(argument, own, argument, other));
        assert(evaluate_aggregates(functions, own) =~= evaluate_aggregates(functions, other));
    }
    assert(made =~= expected);
}

/// The totals have the keys of the rows.
pub proof fn totals_have_keys(rows: Rows)
    requires
        have_keys(rows),
    ensures
        have_keys(totals_by_key(rows)),
{
    let groups = first_column();
    let keys = rows.dom().map(|row: Row| evaluate_group_key(groups, row));
    let total_of = |key: Row|
        key + evaluate_aggregates(sum_of(amount()), select_group(rows, groups, key));
    assert forall|total: Row| #[trigger] totals_by_key(rows).count(total) > 0 implies total.len()
        >= 2 && is_key(total[0]) by {
        assert(keys.map(total_of).contains(total));
        let key = choose|key: Row| keys.contains(key) && total_of(key) == total;
        let source = choose|source: Row|
            rows.dom().contains(source) && evaluate_group_key(groups, source) == key;
        assert(rows.count(source) > 0);
        assert(key.len() == 1);
        assert(key[0] == source[0]);
        assert(total[0] == key[0]);
    }
}

/// The sums of the groups of a join are the same if its second input is added up by the key
/// before. The join with the totals can return other columns, as long as the groups and the sum
/// read the same from them.
pub proof fn rows_can_be_added_up_before_the_join(
    items: Rows,
    rows: Rows,
    (column, width): (int, int),
    (outputs, total_outputs): (Seq<Expression>, Seq<Expression>),
    groups: Seq<Expression>,
    item_groups: Seq<Expression>,
    argument: Expression,
)
    requires
        0 <= column < width,
        groups.len() > 0,
        forall|item: Row| #[trigger]
            items.count(item) > 0 ==> item.len() == width && is_key(item[column]),
        have_keys(rows),
        groups_read_items(width, outputs, groups, item_groups, argument),
        groups_read_items(width, total_outputs, groups, item_groups, argument),
    ensures
        aggregate(
            join_on_key(items, rows, (column, width), outputs),
            groups,
            sum_of(argument),
        ) == aggregate(
            join_on_key(items, totals_by_key(rows), (column, width), total_outputs),
            groups,
            sum_of(argument),
        ),
{
    totals_have_keys(rows);
    let joined = join_on_key(items, rows, (column, width), outputs);
    let joined_totals = join_on_key(items, totals_by_key(rows), (column, width), total_outputs);
    assert forall|group: Row| #[trigger]
        has_same_sum(
            argument,
            select_group(joined, groups, group),
            argument,
            select_group(joined_totals, groups, group),
        ) by {
        groups_of_joins_agree(
            items,
            rows,
            (column, width),
            (outputs, total_outputs),
            groups,
            item_groups,
            argument,
            group,
        );
    }
    same_sums_are_the_same_aggregate(joined, joined_totals, groups, argument);
}

} // verus!
