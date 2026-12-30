//! The sums of a state can be added up in parts: each worker adds up those of its own customers
//! and counts them, and the parts of all workers together give what the plan gets from all sums
//! at once.

use super::plan_parts::{only_first, sum_and_count};
use sql_semantics::facts::aggregated_values::{sum_adds_a_row, sums_add_up};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    find_summand, has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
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

/// The second column: the sum of a customer, or the total of a part.
pub open spec fn second() -> Expression {
    Expression::Column(1)
}

/// The third column: how many sums a part has.
pub open spec fn third() -> Expression {
    Expression::Column(2)
}

/// The rows of one state.
pub open spec fn of_state(rows: Rows, key: Row) -> Rows {
    select_group(rows, only_first(), key)
}

/// The sums that are not NULL.
pub open spec fn with_sum(rows: Rows) -> Rows {
    rows.filter(|row: Row| evaluate(second(), row) != Value::Null)
}

/// The totals of the parts, and how many sums all of them have.
pub open spec fn total_and_counts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: second(), scale: 2 },
        AggregateFunction::Sum(third()),
    ]
}

/// Whether the parts of the state `key` have the total and the count of its sums.
pub open spec fn stand_for_state(parts: Rows, sums: Rows, key: Row) -> bool {
    let (part, own) = (of_state(parts, key), of_state(sums, key));
    &&& (part.len() > 0) == (own.len() > 0)
    &&& sum(second(), part) == sum(second(), own)
    &&& has_values(second(), part) == has_values(second(), own)
    &&& sum(third(), part) == with_sum(own).len()
    &&& part.len() > 0 ==> has_values(third(), part)
}

/// The same for every state.
pub open spec fn stand_for(parts: Rows, sums: Rows) -> bool {
    forall|key: Row| #[trigger] stand_for_state(parts, sums, key)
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

/// The parts of two workers stand for the sums of both.
pub proof fn parts_of_both_stand_for_both(
    parts: Rows,
    sums: Rows,
    more_parts: Rows,
    more_sums: Rows,
)
    requires
        stand_for(parts, sums),
        stand_for(more_parts, more_sums),
    ensures
        stand_for(parts.add(more_parts), sums.add(more_sums)),
{
    assert forall|key: Row| #[trigger]
        stand_for_state(parts.add(more_parts), sums.add(more_sums), key) by {
        assert(stand_for_state(parts, sums, key));
        assert(stand_for_state(more_parts, more_sums, key));
        let (part, more_part) = (of_state(parts, key), of_state(more_parts, key));
        let (own, more_own) = (of_state(sums, key), of_state(more_sums, key));
        assert(of_state(parts.add(more_parts), key) =~= part.add(more_part));
        assert(of_state(sums.add(more_sums), key) =~= own.add(more_own));
        assert(with_sum(own.add(more_own)) =~= with_sum(own).add(with_sum(more_own)));
        sums_add_up(second(), part, more_part);
        sums_add_up(second(), own, more_own);
        sums_add_up(third(), part, more_part);
        values_of_both(second(), part, more_part);
        values_of_both(second(), own, more_own);
        values_of_both(third(), part, more_part);
    }
}

/// The value of an expression on the only row of a group.
proof fn sum_of_one(argument: Expression, row: Row)
    ensures
        sum(argument, Multiset::singleton(row)) == find_summand(evaluate(argument, row)),
        has_values(argument, Multiset::singleton(row)) == (evaluate(argument, row) != Value::Null),
{
    let nothing = Multiset::<Row>::empty();
    sum_adds_a_row(argument, nothing, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(sum(argument, nothing) == 0);
    assert(Multiset::singleton(row).count(row) == 1);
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

/// What a worker sends of its sums, one row for each state, stands for them.
pub proof fn a_part_stands_for_its_sums(sums: Rows)
    ensures
        stand_for(aggregate(sums, only_first(), sum_and_count()), sums),
{
    let groups = only_first();
    let parts = aggregate(sums, groups, sum_and_count());
    let keys = sums.dom().map(|row: Row| evaluate_group_key(groups, row));
    let part_of = |key: Row| key + evaluate_aggregates(sum_and_count(), of_state(sums, key));
    assert(parts == Multiset::from_set(keys.map(part_of)));
    assert forall|row: Row| #[trigger] parts.count(row) > 0 implies parts.count(row) == 1 && row
        == part_of(evaluate_group_key(groups, row)) && keys.contains(
        evaluate_group_key(groups, row),
    ) by {
        assert(keys.map(part_of).contains(row));
        let key = choose|key: Row| keys.contains(key) && part_of(key) == row;
        let source = choose|source: Row|
            sums.dom().contains(source) && evaluate_group_key(groups, source) == key;
        assert(key.len() == 1);
        assert(row[0] == key[0]);
        assert(evaluate_group_key(groups, row) =~= key);
    }
    assert forall|key: Row| #[trigger] stand_for_state(parts, sums, key) by {
        let (part, own) = (of_state(parts, key), of_state(sums, key));
        if own.len() > 0 {
            let source = own.choose();
            assert(own.count(source) > 0);
            assert(sums.dom().contains(source));
            assert(keys.contains(key));
            let row = part_of(key);
            assert(keys.map(part_of).contains(row));
            assert(parts.count(row) > 0);
            assert(key.len() == 1);
            assert(evaluate_group_key(groups, row) =~= key);
            assert(part =~= Multiset::singleton(row)) by {
                assert forall|other: Row| part.count(other) == Multiset::singleton(row).count(
                    other,
                ) by {
                    if part.count(other) > 0 {
                        assert(parts.count(other) > 0);
                    }
                }
            }
            assert(row[1] == evaluate_aggregate(sum_and_count()[0], own));
            assert(row[2] == evaluate_aggregate(sum_and_count()[1], own));
            sum_of_one(second(), row);
            sum_of_one(third(), row);
            if !has_values(second(), own) {
                no_values_add_up_to_nothing(second(), own);
            }
        } else {
            assert(own =~= Multiset::empty());
            assert(part =~= Multiset::empty()) by {
                assert forall|other: Row| part.count(other) == 0 by {
                    if part.count(other) > 0 {
                        assert(parts.count(other) > 0);
                        let source = choose|source: Row|
                            sums.dom().contains(source) && evaluate_group_key(groups, source)
                                == key;
                        assert(own.count(source) > 0);
                    }
                }
            }
            assert(with_sum(own) =~= Multiset::empty());
        }
    }
}

/// Adding up the parts gives what the plan gets from the sums.
pub proof fn merged_parts_are_the_totals(parts: Rows, sums: Rows)
    requires
        stand_for(parts, sums),
    ensures
        aggregate(parts, only_first(), total_and_counts()) == aggregate(
            sums,
            only_first(),
            sum_and_count(),
        ),
{
    let groups = only_first();
    let all_keys = sums.dom().map(|row: Row| evaluate_group_key(groups, row));
    let keys = all_keys.to_seq();
    all_keys.lemma_to_seq_no_duplicates();
    assert forall|key: Row| #[trigger] keys.contains(key) == (of_state(sums, key).len() > 0) by {
        all_keys.lemma_to_seq_to_set_id();
        assert(keys.to_set().contains(key) == all_keys.contains(key));
        if all_keys.contains(key) {
            let row = choose|row: Row|
                sums.dom().contains(row) && evaluate_group_key(groups, row) == key;
            assert(of_state(sums, key).count(row) > 0);
        }
        if of_state(sums, key).len() > 0 {
            let row = of_state(sums, key).choose();
            assert(of_state(sums, key).count(row) > 0);
            assert(sums.dom().contains(row));
        }
    }
    assert forall|rows: Rows| rows == parts || rows == sums implies #[trigger] are_group_keys(
        keys,
        rows,
        groups,
    ) by {
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
            evaluate_group_key(groups, row),
        ) by {
            let key = evaluate_group_key(groups, row);
            assert(of_state(rows, key).count(row) > 0);
            assert(stand_for_state(parts, sums, key));
        }
        assert forall|i: int| 0 <= i < keys.len() implies select_group(
            rows,
            groups,
            #[trigger] keys[i],
        ).len() > 0 by {
            assert(keys.contains(keys[i]));
            assert(stand_for_state(parts, sums, keys[i]));
        }
    }
    a_row_for_each_key_is_the_aggregate(keys, parts, groups, total_and_counts());
    a_row_for_each_key_is_the_aggregate(keys, sums, groups, sum_and_count());
    let merged = aggregate_each(keys, parts, groups, total_and_counts());
    let expected = aggregate_each(keys, sums, groups, sum_and_count());
    assert forall|i: int| 0 <= i < keys.len() implies merged[i] == expected[i] by {
        assert(keys.contains(keys[i]));
        assert(stand_for_state(parts, sums, keys[i]));
        let (part, own) = (of_state(parts, keys[i]), of_state(sums, keys[i]));
        assert(evaluate_aggregates(total_and_counts(), part) =~= evaluate_aggregates(
            sum_and_count(),
            own,
        ));
    }
    assert(merged =~= expected);
}

} // verus!
