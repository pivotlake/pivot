//! The returns to stores outside the state do not matter to the plan: it only keeps the sums of
//! stores of the state, and it only averages the sums of such stores. So the answer is the same
//! if the sums are those of the returns to stores of the state only.
//!
//! The returns are in two parts: the wanted ones, which have the key of a store of the state
//! and of a day of the year, and the others. No sum has returns of both parts, because a sum is
//! of one store. So the sums are in two parts as well, and the sums of the other part are
//! joined with nothing.

use super::kit_joined_keys::{first_of_pair_has_a_key, projected_row_has_all_columns};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    all_customers, all_returns, answers_of_sums, averaged_stores, customer_and_store,
    day_customer_store_and_amount, days_of_year, first_four, first_three, id_store_and_sum,
    is_customer_of_sum, is_day_of_return, is_in_state, is_in_year, is_store_of_sum, key_and_id,
    key_and_state, key_and_year, only_first, only_second, return_after_day, returns_on_days,
    store_sum_and_store, stores_in_state, sum_of_amounts, sums_of, sums_of_stores, sums_of_year,
    sums_to_average, sums_with_ids,
};
use crate::accepts_row;
use sql_semantics::facts::group_bags::{separate_groups_add_up, share_no_group};
use sql_semantics::facts::joined_rows::{have_a_match, join, join_both_left, nothing_matches};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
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

/// Whether a value is a key, or NULL.
pub open spec fn is_key(value: Value) -> bool {
    value == Value::Null || value is Integer
}

/// The chains of keys that the scan of the returns is given: the stores of the state, and the
/// days of the year.
pub open spec fn keys_of_wanted(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    seq![stores_in_state(tables, constants), days_of_year(tables, constants)]
}

/// Whether a return is not wanted: its store is none of the state, or its day is none of the
/// year.
pub open spec fn is_not_wanted(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(keys_of_wanted(tables, constants), seq![0usize, 0usize], seq![2usize, 0usize])
}

/// The returns to a store of the state on a day of the year.
pub open spec fn wanted_returns(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_keys(
        all_returns(tables),
        keys_of_wanted(tables, constants),
        seq![0usize, 0usize],
        seq![2usize, 0usize],
    )
}

/// The sums of the wanted returns.
pub open spec fn sums_of_wanted(tables: Seq<Rows>, constants: Row) -> Rows {
    sums_of(returns_on_days(wanted_returns(tables, constants), days_of_year(tables, constants)))
}

/// A pair of a row with each of some others is that row followed by one of them.
proof fn find_other_of_pair(row: Row, others: Rows, pair: Row) -> (other: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(other) > 0,
        pair == row + other,
    decreases others.len(),
{
    let other = others.choose();
    assert(others.count(other) > 0);
    if pair != row + other {
        let found = find_other_of_pair(row, others.remove(other), pair);
        assert(others.count(found) > 0);
        found
    } else {
        other
    }
}

/// The two rows that a row of a product was made from.
proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        pair == rows.0 + rows.1,
    decreases left.len(),
{
    let row = left.choose();
    assert(left.count(row) > 0);
    if pair_with_each(row, right).count(pair) > 0 {
        (row, find_other_of_pair(row, right, pair))
    } else {
        let rest = left.remove(row);
        let found = find_rows_of_pair(rest, right, pair);
        assert(left.count(found.0) > 0);
        found
    }
}

/// The two rows that a row of a join was made from.
proof fn find_rows_of_joined(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined: Row,
) -> (rows: (Row, Row))
    requires
        project(filter(product(left, right), conditions), outputs).count(joined) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        passes_all(conditions, rows.0 + rows.1),
        joined == evaluate_each(outputs, rows.0 + rows.1),
{
    let pairs = filter(product(left, right), conditions);
    projected_row_has_a_source(pairs, outputs, joined);
    let pair = choose|pair: Row| #[trigger]
        pairs.count(pair) > 0 && evaluate_each(outputs, pair) == joined;
    assert(product(left, right).count(pair) > 0);
    find_rows_of_pair(left, right, pair)
}

/// A row that `GROUP BY` returns is the key of one of the rows, and what its group has.
proof fn find_row_of_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Row,
) -> (row: Row)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).count(output) > 0,
    ensures
        input.count(row) > 0,
        output == evaluate_group_key(groups, row) + evaluate_aggregates(
            functions,
            select_group(input, groups, evaluate_group_key(groups, row)),
        ),
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    let keys = input.dom().map(key_of);
    let outputs = keys.map(output_row);
    assert(aggregate(input, groups, functions) == Multiset::from_set(outputs));
    assert(outputs.contains(output));
    let key = choose|key: Row| keys.contains(key) && output_row(key) == output;
    let row = choose|row: Row| input.dom().contains(row) && key_of(row) == key;
    row
}

/// Whether every row has at least two columns, and `holds` for its second one.
pub open spec fn holds_for_second(rows: Rows, holds: spec_fn(Value) -> bool) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() >= 2 && holds(row[1])
}

/// The store of a return on a day is the store of a return.
proof fn find_return_of_returned(some_returns: Rows, days: Rows, returned: Row) -> (rows: (Row, Row))
    requires
        returns_on_days(some_returns, days).count(returned) > 0,
        forall|row: Row| #[trigger] some_returns.count(row) > 0 ==> row.len() == 4,
    ensures
        some_returns.count(rows.0) > 0,
        days.count(rows.1) > 0,
        passes_all(is_day_of_return(), rows.0 + rows.1),
        returned.len() == 4,
        returned[1] == rows.0[2],
{
    let rows = find_rows_of_joined(
        some_returns,
        days,
        is_day_of_return(),
        return_after_day(),
        returned,
    );
    let pair = rows.0 + rows.1;
    assert(pair[2] == rows.0[2]);
    assert(evaluate_each(return_after_day(), pair)[1] == pair[2]);
    rows
}

/// The store of a sum is the store of one of the returns.
proof fn find_returned_of_sum(returned: Rows, sum: Row) -> (row: Row)
    requires
        sums_of(returned).count(sum) > 0,
    ensures
        returned.count(row) > 0,
        sum.len() == 3,
        sum[1] == row[1],
{
    let groups = aggregate(returned, customer_and_store(), sum_of_amounts());
    projected_row_has_a_source(groups, first_three(), sum);
    let group = choose|group: Row| #[trigger]
        groups.count(group) > 0 && evaluate_each(first_three(), group) == sum;
    let row = find_row_of_group(returned, customer_and_store(), sum_of_amounts(), group);
    let key = evaluate_group_key(customer_and_store(), row);
    assert(key.len() == 2 && key[1] == row[1]);
    assert(group[1] == key[1]);
    assert(evaluate_each(first_three(), group)[1] == group[1]);
    row
}

/// If something holds for the store of every return, it holds for the store of every sum.
proof fn sums_have_stores_of_returns(returned: Rows, holds: spec_fn(Value) -> bool)
    requires
        holds_for_second(returned, holds),
    ensures
        holds_for_second(sums_of(returned), holds),
        forall|sum: Row| #[trigger] sums_of(returned).count(sum) > 0 ==> sum.len() == 3,
{
    assert forall|sum: Row| #[trigger] sums_of(returned).count(sum) > 0 implies sum.len() == 3
        && holds(sum[1]) by {
        let row = find_returned_of_sum(returned, sum);
    }
}

/// The sums of returns in two parts are those of each part, if a store has returns in one part
/// only: the stores of the first part are those for which `is_wanted` is true.
proof fn sums_of_parts_add_up(first: Rows, second: Rows, is_wanted: spec_fn(Value) -> bool)
    requires
        holds_for_second(first, is_wanted),
        holds_for_second(second, |store: Value| !is_wanted(store)),
    ensures
        sums_of(first.add(second)) == sums_of(first).add(sums_of(second)),
{
    let keys = customer_and_store();
    assert(share_no_group(first, second, keys)) by {
        assert forall|a: Row, b: Row| #[trigger]
            first.count(a) > 0 && #[trigger] second.count(b) > 0 implies evaluate_group_key(keys, a)
            != evaluate_group_key(keys, b) by {
            assert(evaluate_group_key(keys, a)[1] == a[1]);
            assert(evaluate_group_key(keys, b)[1] == b[1]);
        }
    }
    separate_groups_add_up(first, second, keys, sum_of_amounts());
    project_both(
        aggregate(first, keys, sum_of_amounts()),
        aggregate(second, keys, sum_of_amounts()),
        first_three(),
    );
}

/// Sums that match none of `others` add nothing to a join with them.
proof fn unmatched_sums_are_not_joined(
    wanted: Rows,
    unwanted: Rows,
    others: Rows,
    outputs: Seq<Expression>,
)
    requires
        !have_a_match(unwanted, others, is_store_of_sum()),
    ensures
        project(filter(product(wanted.add(unwanted), others), is_store_of_sum()), outputs)
            == project(filter(product(wanted, others), is_store_of_sum()), outputs),
{
    let conditions = is_store_of_sum();
    join_both_left(wanted, unwanted, others, conditions);
    nothing_matches(unwanted, others, conditions);
    assert(join(wanted.add(unwanted), others, conditions) =~= join(wanted, others, conditions));
}

/// A store whose sums the plan averages is the store of a sum, and a store of the state.
proof fn find_sum_of_averaged_store(sums: Rows, tables: Seq<Rows>, constants: Row, store: Row) -> (sum:
    Row)
    requires
        averaged_stores(sums, tables, constants).count(store) > 0,
        forall|row: Row| #[trigger] sums.count(row) > 0 ==> row.len() == 3,
    ensures
        sums.count(sum) > 0,
        store.len() == 1,
        store[0] == sum[1],
        is_equal_to_a_key(sum[1], stores_in_state(tables, constants), 0),
{
    let stores = stores_in_state(tables, constants);
    let of_stores = sums_of_stores(sums, stores);
    let with_ids = sums_with_ids(tables, of_stores);
    let all_stores = project(with_ids, only_second());
    assert(all_stores.dom().contains(store));
    assert(all_stores.count(store) > 0);
    projected_row_has_a_source(with_ids, only_second(), store);
    let with_id = choose|with_id: Row| #[trigger]
        with_ids.count(with_id) > 0 && evaluate_each(only_second(), with_id) == store;
    assert(store[0] == with_id[1]);
    let (customer, of_store) = find_rows_of_joined(
        all_customers(tables),
        of_stores,
        is_customer_of_sum(),
        id_store_and_sum(),
        with_id,
    );
    projected_row_has_all_columns(tables[2], key_and_id(), customer);
    let pair = customer + of_store;
    let (sum, key) = find_rows_of_joined(sums, stores, is_store_of_sum(), first_four(), of_store);
    let sum_and_key = sum + key;
    assert(of_store.len() == 4);
    assert(of_store[1] == sum_and_key[1]);
    assert(sum_and_key[1] == sum[1]);
    assert(pair[3] == of_store[1]);
    assert(with_id[1] == pair[3]);
    projected_row_has_all_columns(
        filter(project(tables[3], key_and_state()), is_in_state(constants)),
        only_first(),
        key,
    );
    first_of_pair_has_a_key(sum, key, is_store_of_sum(), 1, 0, stores);
    sum
}

/// Every return has four columns, and its store is a key or NULL.
proof fn returns_have_stores(tables: Seq<Rows>)
    requires
        forall|row: Row| #[trigger] tables[0].count(row) > 0 ==> accepts_row(0, row),
    ensures
        forall|row: Row| #[trigger]
            all_returns(tables).count(row) > 0 ==> row.len() == 4 && is_key(row[2]),
{
    assert forall|row: Row| #[trigger] all_returns(tables).count(row) > 0 implies row.len() == 4
        && is_key(row[2]) by {
        projected_row_has_a_source(tables[0], day_customer_store_and_amount(), row);
        let source = choose|source: Row| #[trigger]
            tables[0].count(source) > 0 && evaluate_each(day_customer_store_and_amount(), source)
                == row;
        assert(accepts_row(0, source));
        assert(row[2] == source[7]);
    }
}

/// The plan makes the same of the sums of the wanted returns as of the sums of all returns in
/// the year.
pub proof fn other_returns_do_not_matter(tables: Seq<Rows>, constants: Row)
    requires
        forall|row: Row| #[trigger] tables[0].count(row) > 0 ==> accepts_row(0, row),
    ensures
        answers_of_sums(sums_of_wanted(tables, constants), tables, constants) == answers_of_sums(
            sums_of_year(tables, constants),
            tables,
            constants,
        ),
{
    let some_returns = all_returns(tables);
    let days = days_of_year(tables, constants);
    let stores = stores_in_state(tables, constants);
    let key_rows = keys_of_wanted(tables, constants);
    let is_not_wanted = is_not_wanted(tables, constants);
    let wanted = wanted_returns(tables, constants);
    let others = some_returns.filter(is_not_wanted);
    let is_of_state = |store: Value| is_equal_to_a_key(store, stores, 0);
    let is_of_other_state = |store: Value| !is_of_state(store);
    let is_key = |store: Value| is_key(store);
    returns_have_stores(tables);
    assert(key_rows[0] == stores && key_rows[1] == days);

    // The returns on the days of the year are in two parts.
    assert(wanted.add(others) =~= some_returns);
    let returned = returns_on_days(wanted, days);
    let returned_others = returns_on_days(others, days);
    let all_returned = returns_on_days(some_returns, days);
    assert(all_returned == returned.add(returned_others)) by {
        join_both_left(wanted, others, days, is_day_of_return());
        project_both(
            filter(product(wanted, days), is_day_of_return()),
            filter(product(others, days), is_day_of_return()),
            return_after_day(),
        );
    }
    assert(holds_for_second(returned, is_of_state)) by {
        assert forall|row: Row| #[trigger] returned.count(row) > 0 implies row.len() >= 2
            && is_of_state(row[1]) by {
            let (source, day) = find_return_of_returned(wanted, days, row);
            assert(!is_not_wanted(source));
            assert(is_equal_to_a_key(source[2], key_rows[0], 0));
        }
    }
    assert(holds_for_second(returned_others, is_of_other_state)) by {
        assert forall|row: Row| #[trigger] returned_others.count(row) > 0 implies row.len() >= 2
            && is_of_other_state(row[1]) by {
            let (source, day) = find_return_of_returned(others, days, row);
            assert(is_not_wanted(source));
            projected_row_has_all_columns(
                filter(project(tables[1], key_and_year()), is_in_year(constants)),
                only_first(),
                day,
            );
            first_of_pair_has_a_key(source, day, is_day_of_return(), 0, 0, days);
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    source[seq![2usize, 0usize][f] as int],
                    #[trigger] key_rows[f],
                    seq![0usize, 0usize][f] as int,
                );
            assert(f == 0 || f == 1);
        }
    }
    assert(holds_for_second(all_returned, is_key)) by {
        assert forall|row: Row| #[trigger] all_returned.count(row) > 0 implies row.len() >= 2
            && is_key(row[1]) by {
            let (source, day) = find_return_of_returned(some_returns, days, row);
        }
    }

    // So are the sums.
    let sums = sums_of(returned);
    let other_sums = sums_of(returned_others);
    let all_sums = sums_of(all_returned);
    sums_of_parts_add_up(returned, returned_others, is_of_state);
    assert(all_sums == sums.add(other_sums));
    sums_have_stores_of_returns(returned, is_of_state);
    sums_have_stores_of_returns(returned_others, is_of_other_state);
    sums_have_stores_of_returns(all_returned, is_key);

    // The other sums are of no store of the state.
    assert(!have_a_match(other_sums, stores, is_store_of_sum())) by {
        assert forall|sum: Row, store: Row|
            #![trigger other_sums.count(sum), stores.count(store)]
            other_sums.count(sum) > 0 && stores.count(store) > 0 implies !passes_all(
            is_store_of_sum(),
            sum + store,
        ) by {
            if passes_all(is_store_of_sum(), sum + store) {
                projected_row_has_all_columns(
                    filter(project(tables[3], key_and_state()), is_in_state(constants)),
                    only_first(),
                    store,
                );
                first_of_pair_has_a_key(sum, store, is_store_of_sum(), 1, 0, stores);
                assert(is_of_other_state(sum[1]));
            }
        }
    }
    unmatched_sums_are_not_joined(sums, other_sums, stores, first_four());
    assert(sums_of_stores(all_sums, stores) == sums_of_stores(sums, stores));

    // So the plan averages the sums of the same stores, and none of the other sums is of one
    // of them.
    let averaged = averaged_stores(sums, tables, constants);
    assert(averaged_stores(all_sums, tables, constants) == averaged);
    assert(!have_a_match(other_sums, averaged, is_store_of_sum())) by {
        assert forall|sum: Row, store: Row|
            #![trigger other_sums.count(sum), averaged.count(store)]
            other_sums.count(sum) > 0 && averaged.count(store) > 0 implies !passes_all(
            is_store_of_sum(),
            sum + store,
        ) by {
            if passes_all(is_store_of_sum(), sum + store) {
                reveal_with_fuel(evaluate, 2);
                let of_state = find_sum_of_averaged_store(sums, tables, constants, store);
                let pair = sum + store;
                assert(pair[1] == sum[1] && pair[3] == store[0]);
                assert(evaluate(is_store_of_sum()[0], pair) == compare(
                    pair[1],
                    CompareType::Equal,
                    pair[3],
                ));
                assert(all_sums.count(sum) > 0 && all_sums.count(of_state) > 0);
                assert(is_key(sum[1]) && is_key(of_state[1]));
                assert(sum[1] == of_state[1]);
                assert(is_of_other_state(sum[1]));
            }
        }
    }
    unmatched_sums_are_not_joined(sums, other_sums, averaged, store_sum_and_store());
    assert(sums_to_average(all_sums, averaged) == sums_to_average(sums, averaged));
}

} // verus!
