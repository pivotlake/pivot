//! Why the rows that are sent are an answer of the query: what the query returns for the group
//! of one slot, and that all of it together is what it returns for all groups.

use super::key_sums::{
    Slot, a_row_is_in_the_group_of_its_slot, a_slot_has_the_aggregates, group_of_slot,
    is_keyed_row, is_slot_of, key_groups, key_of_slot, sum_and_count, sum_value,
};
use super::profit_rows::{
    average, average_value, checked_average, first_and_count, is_above, is_kept_row,
    is_value_above, item_averages, item_columns, items_above, store_averages, three_columns,
    threshold_columns, threshold_row, thresholds, two_columns,
};
use super::row_lists::{
    filter_maps_each_row, listed_rows_are_rows_of_items, mapping_each_item_maps_all,
    maps_each_row, product_maps_each_row, project_maps_each_row, project_one_row,
};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::facts::joined_rows::{join, join_two_rows};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::aggregate::{
    aggregate, aggregate_to_any, are_right_results, can_return, evaluate_aggregates,
    evaluate_group_key, find_group_keys, is_value_of_row, select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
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

/// The average of a row with the sum and the count of a slot.
pub proof fn average_of_a_slot(row: Row, slot: Slot)
    requires
        row.len() == 3,
        row[1] == sum_value(slot),
        row[2] == Value::Integer(slot.count as int),
    ensures
        evaluate(average(), row) == average_value(slot),
{
    reveal_with_fuel(evaluate, 3);
}

/// The store's averages: one, if the scan kept a sale, and otherwise none.
pub proof fn the_store_has_one_average(kept: Rows, store: Value, slot: Slot)
    requires
        is_slot_of(slot, kept),
        forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_row(row, true, store),
    ensures
        store_averages(kept) == if slot.rows > 0 {
            Multiset::singleton(seq![average_value(slot)])
        } else {
            Multiset::<Row>::empty()
        },
{
    reveal_with_fuel(evaluate, 1);
    let groups = seq![Expression::Column(0)];
    let functions = sum_and_count();
    if slot.rows == 0 {
        let keys = Seq::<Row>::empty();
        assert(are_group_keys(keys, kept, groups));
        a_row_for_each_key_is_the_aggregate(keys, kept, groups, functions);
        assert(aggregate_each(keys, kept, groups, functions) =~= Seq::<Row>::empty());
        assert(aggregate(kept, groups, functions) =~= Multiset::<Row>::empty());
        project_one_row(seq![], seq![average()]);
        project_one_row(seq![], seq![Expression::Column(0)]);
    } else {
        let key = seq![store];
        let keys = seq![key];
        assert forall|row: Row| #[trigger] kept.count(row) > 0 implies evaluate_group_key(
            groups,
            row,
        ) == key by {
            assert(evaluate_group_key(groups, row) =~= key);
        }
        assert(select_group(kept, groups, key) =~= kept);
        assert(keys[0] == key);
        assert(are_group_keys(keys, kept, groups));
        a_row_for_each_key_is_the_aggregate(keys, kept, groups, functions);
        a_slot_has_the_aggregates(slot, kept);
        let grouped = seq![store, sum_value(slot), Value::Integer(slot.count as int)];
        assert(key + evaluate_aggregates(functions, kept) =~= grouped);
        assert(aggregate_each(keys, kept, groups, functions) =~= seq![grouped]);
        assert(seq![grouped].to_multiset() =~= Multiset::singleton(grouped));
        average_of_a_slot(grouped, slot);
        let averaged = seq![average_value(slot)];
        assert(evaluate_each(seq![average()], grouped) =~= averaged);
        project_one_row(grouped, seq![average()]);
        assert(evaluate_each(seq![Expression::Column(0)], averaged) =~= averaged);
        project_one_row(averaged, seq![Expression::Column(0)]);
    }
}

/// The average that the query reads for the store, which is NULL if there is none.
pub open spec fn store_average(slot: Slot) -> Value {
    if slot.rows > 0 {
        average_value(slot)
    } else {
        Value::Null
    }
}

/// What the query can read of the store's averages, where it goes on with one threshold.
pub proof fn the_store_has_one_threshold(kept: Rows, constants: Row, slot: Slot) -> (read: Rows)
    requires
        is_slot_of(slot, kept),
        forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_row(row, true, constants[0]),
        constants.len() == 3,
        constants[1] is Integer,
        slot.rows > 0 ==> 1 <= constants[1]->Integer_0,
        0 <= constants[1]->Integer_0,
    ensures
        aggregate_to_any(store_averages(kept), seq![], first_and_count())(read),
        thresholds(read, constants) == Multiset::singleton(
            threshold_row(store_average(slot), constants[2]),
        ),
{
    let averages = store_averages(kept);
    let averaged = seq![average_value(slot)];
    the_store_has_one_average(kept, constants[0], slot);
    let first = store_average(slot);
    let count: int = if slot.rows > 0 {
        1
    } else {
        0
    };
    let result = seq![first, Value::Integer(count)];
    let results = |key: Row| result;
    let functions = first_and_count();
    let keys = find_group_keys(averages, seq![]);
    let no_key = Seq::<Value>::empty();
    assert(select_group(averages, seq![], no_key) =~= averages) by {
        assert forall|row: Row| evaluate_group_key(seq![], row) == no_key by {
            assert(evaluate_group_key(seq![], row) =~= no_key);
        }
    }
    assert(are_right_results(results, averages, seq![], functions)) by {
        assert forall|key: Row| #[trigger] keys.contains(key) implies {
            &&& results(key).len() == functions.len()
            &&& forall|i: int|
                0 <= i < functions.len() ==> can_return(
                    #[trigger] functions[i],
                    select_group(averages, seq![], key),
                    results(key)[i],
                )
        } by {
            assert(key == no_key);
            let group = select_group(averages, seq![], key);
            if slot.rows > 0 {
                reveal_with_fuel(evaluate, 1);
                assert(group.count(averaged) > 0);
                assert(evaluate(Expression::Column(0), averaged) == first);
                assert(is_value_of_row(first, Expression::Column(0), group));
            }
            assert(can_return(functions[0], group, result[0]));
            assert(can_return(functions[1], group, result[1]));
        }
    }
    let rows = keys.map(|key: Row| key + results(key));
    let read = Multiset::from_set(rows);
    assert(aggregate_to_any(averages, seq![], functions)(read));
    assert(no_key + result =~= result);
    assert(keys.contains(no_key));
    assert(rows.contains(no_key + results(no_key)));
    assert(rows =~= set![result]);
    assert(read =~= Multiset::singleton(result));
    assert(evaluate_each(checked_average(constants[1]), result) =~= seq![first]) by {
        reveal_with_fuel(evaluate, 3);
    }
    project_one_row(result, checked_average(constants[1]));
    assert(evaluate_each(threshold_columns(constants[2]), seq![first]) =~= threshold_row(
        first,
        constants[2],
    )) by {
        reveal_with_fuel(evaluate, 3);
    }
    project_one_row(seq![first], threshold_columns(constants[2]));
    read
}

/// The row that the query has for the group of `key`, before it compares the averages.
pub open spec fn group_row(kept: Rows, key: Row) -> Row {
    key + evaluate_aggregates(sum_and_count(), select_group(kept, key_groups(), key))
}

/// The items among `grouped` whose average is above that of the `threshold` row, where
/// `grouped` has an item, the sum of its profits and how many it has in each row.
pub open spec fn outputs_of_groups(grouped: Rows, threshold: Row) -> Rows {
    items_above(project(grouped, item_columns()), Multiset::singleton(threshold))
}

/// The row that the query returns for the group of `key`, if it returns one.
pub open spec fn output_of_key(kept: Rows, threshold: Row) -> spec_fn(Row) -> Rows {
    |key: Row| outputs_of_groups(Multiset::singleton(group_row(kept, key)), threshold)
}

/// What the query returns for all groups is what it returns for each of them.
proof fn outputs_are_for_each_group(threshold: Row)
    ensures
        maps_each_row(|grouped: Rows| outputs_of_groups(grouped, threshold)),
{
    let right = Multiset::singleton(threshold);
    let map = |grouped: Rows| outputs_of_groups(grouped, threshold);
    let averages = |rows: Rows| project(rows, item_columns());
    let pairs = |rows: Rows| product(rows, right);
    let above = |rows: Rows| filter(rows, is_above());
    let wide = |rows: Rows| project(rows, three_columns());
    let narrow = |rows: Rows| project(rows, two_columns());
    project_maps_each_row(item_columns());
    product_maps_each_row(right);
    filter_maps_each_row(is_above());
    project_maps_each_row(three_columns());
    project_maps_each_row(two_columns());
    let nothing = Multiset::<Row>::empty();
    assert(map(nothing) == narrow(wide(above(pairs(averages(nothing))))));
    assert forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second)) by {
        let (a, b) = (averages(first), averages(second));
        assert(averages(first.add(second)) == a.add(b));
        let (c, d) = (pairs(a), pairs(b));
        assert(pairs(a.add(b)) == c.add(d));
        let (e, f) = (above(c), above(d));
        assert(above(c.add(d)) == e.add(f));
        let (g, h) = (wide(e), wide(f));
        assert(wide(e.add(f)) == g.add(h));
        assert(narrow(g.add(h)) == narrow(g).add(narrow(h)));
        assert(map(first.add(second)) == narrow(wide(above(pairs(averages(first.add(second)))))));
        assert(map(first) == narrow(g));
        assert(map(second) == narrow(h));
    }
}

/// The items above the threshold are those among the groups of all keys.
pub proof fn items_above_are_those_of_each_key(kept: Rows, keys: Seq<Row>, threshold: Row)
    requires
        are_group_keys(keys, kept, key_groups()),
    ensures
        items_above(item_averages(kept), Multiset::singleton(threshold)) == rows_of_items(
            keys,
            output_of_key(kept, threshold),
        ),
{
    let functions = sum_and_count();
    let row_of = |key: Row| group_row(kept, key);
    let rows_of = |key: Row| Multiset::singleton(group_row(kept, key));
    let map = |grouped: Rows| outputs_of_groups(grouped, threshold);
    a_row_for_each_key_is_the_aggregate(keys, kept, key_groups(), functions);
    assert(aggregate_each(keys, kept, key_groups(), functions) =~= keys.map_values(row_of));
    listed_rows_are_rows_of_items(keys, row_of, rows_of);
    outputs_are_for_each_group(threshold);
    mapping_each_item_maps_all(keys, rows_of, output_of_key(kept, threshold), map);
}

/// The item and its average that the query has for the group of a slot.
proof fn averaged_row_of_a_slot(kept: Rows, i: int, slot: Slot)
    requires
        0 <= i,
        is_slot_of(slot, group_of_slot(kept, i)),
    ensures
        project(Multiset::singleton(group_row(kept, key_of_slot(i))), item_columns())
            == Multiset::singleton(seq![key_of_slot(i)[0], average_value(slot)]),
{
    let key = key_of_slot(i);
    a_slot_has_the_aggregates(slot, group_of_slot(kept, i));
    let grouped = group_row(kept, key);
    assert(grouped =~= seq![key[0], sum_value(slot), Value::Integer(slot.count as int)]);
    average_of_a_slot(grouped, slot);
    assert(evaluate_each(item_columns(), grouped) =~= seq![key[0], average_value(slot)]) by {
        reveal_with_fuel(evaluate, 1);
    }
    project_one_row(grouped, item_columns());
}

/// Whether a row with an item's average and the threshold passes the comparison.
proof fn passing_is_being_above(joined: Row)
    requires
        joined.len() == 4,
        joined[1] is Null || joined[1] is Float,
        joined[3] is Null || joined[3] is Float,
    ensures
        passes_all(is_above(), joined) == is_value_above(joined[1], joined[3]),
{
    assert(evaluate(is_above()[0], joined) == compare(joined[1], CompareType::Greater, joined[3]))
        by {
        reveal_with_fuel(evaluate, 2);
    }
    if passes_all(is_above(), joined) {
        assert(evaluate(is_above()[0], joined) == Value::Boolean(true));
    }
}

/// The columns that are left of a row with an item's average and the threshold.
proof fn columns_of_a_joined_row(joined: Row)
    requires
        joined.len() == 4,
    ensures
        project(project(Multiset::singleton(joined), three_columns()), two_columns())
            == Multiset::singleton(seq![joined[0], joined[1]]),
        project(project(Multiset::empty(), three_columns()), two_columns())
            == Multiset::<Row>::empty(),
{
    let wide = seq![joined[0], joined[1], joined[2]];
    assert(evaluate_each(three_columns(), joined) =~= wide) by {
        reveal_with_fuel(evaluate, 1);
    }
    project_one_row(joined, three_columns());
    assert(evaluate_each(two_columns(), wide) =~= seq![joined[0], joined[1]]) by {
        reveal_with_fuel(evaluate, 1);
    }
    project_one_row(wide, two_columns());
}

/// The row that the query returns for one item and its average: the same, if the average is
/// above the threshold.
proof fn output_of_one_average(averaged: Row, threshold: Row)
    requires
        averaged.len() == 2,
        averaged[1] is Null || averaged[1] is Float,
        threshold.len() == 2,
        threshold[1] is Null || threshold[1] is Float,
    ensures
        items_above(Multiset::singleton(averaged), Multiset::singleton(threshold))
            == if is_value_above(averaged[1], threshold[1]) {
            Multiset::singleton(averaged)
        } else {
            Multiset::<Row>::empty()
        },
{
    join_two_rows(averaged, threshold, is_above());
    let joined = averaged + threshold;
    passing_is_being_above(joined);
    columns_of_a_joined_row(joined);
    assert(seq![joined[0], joined[1]] =~= averaged);
}

/// The row that the query returns for the group of a slot: the key and the average, if that is
/// above the threshold.
pub proof fn output_of_one_slot(kept: Rows, i: int, slot: Slot, threshold: Row)
    requires
        0 <= i,
        is_slot_of(slot, group_of_slot(kept, i)),
        threshold.len() == 2,
        threshold[1] is Null || threshold[1] is Float,
    ensures
        output_of_key(kept, threshold)(key_of_slot(i)) == if is_value_above(
            average_value(slot),
            threshold[1],
        ) {
            Multiset::singleton(seq![key_of_slot(i)[0], average_value(slot)])
        } else {
            Multiset::<Row>::empty()
        },
{
    averaged_row_of_a_slot(kept, i, slot);
    output_of_one_average(seq![key_of_slot(i)[0], average_value(slot)], threshold);
}

/// The sales without a key are all in the group of the first slot.
pub proof fn rows_without_keys_are_one_group(kept: Rows, store: Value)
    requires
        forall|row: Row| #[trigger]
            kept.count(row) > 0 ==> is_keyed_row(row) && is_kept_row(row, true, store),
    ensures
        group_of_slot(kept, 0) == kept,
{
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies evaluate_group_key(
        key_groups(),
        row,
    ) == key_of_slot(0) by {
        a_row_is_in_the_group_of_its_slot(row);
    }
    assert(group_of_slot(kept, 0) =~= kept);
}

} // verus!
