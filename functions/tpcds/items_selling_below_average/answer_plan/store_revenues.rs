//! What the plan has for the sales of one store, from the sums of the slots of its items: the
//! revenue of each item, the average of the revenues, and the revenues that are low.

use super::plan_parts::{
    average, averages, by_store, by_store_and_item, is_low, item_revenue_and_store, low_revenues,
    revenue_sums, revenues, store_and_average, store_and_revenue, sum_and_count, sum_of_prices,
};
use super::price_sums::{
    HAS_PRICES, NO_SALES, PriceSums, a_slot_has_the_revenue, are_keys_of_slots, group_of_slot,
    is_slot_of, item_of_slot, key_of_slot, revenue_of, the_next_slot_has_a_new_key,
};
use super::row_lists::{
    filter_maps_each_row, listed_rows_are_rows_of_items, mapping_each_item_maps_all,
    maps_each_row, product_maps_each_row, project_maps_each_row, project_one_row,
};
use sql_semantics::calculations::convert_decimal;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::facts::joined_rows::{join_two_rows, product_with_nothing};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::aggregate::{
    aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key, find_summand,
    has_values, select_group, sum,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::float::{
    divide_floats, float_product, float_quotient, multiply_floats, nearest_float, round_to_float,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::decimal_as_float;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value, find_place_of_float};
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The row that the plan has for the group with this key: the key, and the sum of the prices.
pub open spec fn revenue_row(sold: Rows, key: Row) -> Row {
    key + evaluate_aggregates(sum_of_prices(), select_group(sold, by_store_and_item(), key))
}

/// The row of the group of a slot: the store, the item and the revenue.
pub proof fn revenue_row_of_a_slot(sold: Rows, store: int, i: int, state: u8, total: i64)
    requires
        is_slot_of(state, total, group_of_slot(sold, store, i)),
    ensures
        revenue_row(sold, key_of_slot(store, i)) == seq![
            Value::Integer(store),
            item_of_slot(i),
            revenue_of(state, total),
        ],
{
    a_slot_has_the_revenue(state, total, group_of_slot(sold, store, i));
    assert(revenue_row(sold, key_of_slot(store, i)) =~= seq![
        Value::Integer(store),
        item_of_slot(i),
        revenue_of(state, total),
    ]);
}

/// The row of the group of a key, as the only one.
pub open spec fn revenue_rows(sold: Rows) -> spec_fn(Row) -> Rows {
    |key: Row| Multiset::singleton(revenue_row(sold, key))
}

/// The revenues are one row for each key.
pub proof fn revenues_are_rows_of_keys(sold: Rows, keys: Seq<Row>)
    requires
        are_group_keys(keys, sold, by_store_and_item()),
    ensures
        revenues(sold) == rows_of_items(keys, revenue_rows(sold)),
{
    let row_of = |key: Row| revenue_row(sold, key);
    a_row_for_each_key_is_the_aggregate(keys, sold, by_store_and_item(), sum_of_prices());
    assert(aggregate_each(keys, sold, by_store_and_item(), sum_of_prices()) =~= keys.map_values(
        row_of,
    ));
    listed_rows_are_rows_of_items(keys, row_of, revenue_rows(sold));
}

/// The store and the revenue of the group of a key, as the only row.
pub open spec fn priced_rows(sold: Rows) -> spec_fn(Row) -> Rows {
    |key: Row| Multiset::singleton(evaluate_each(store_and_revenue(), revenue_row(sold, key)))
}

/// The stores and the revenues that the averages are computed of are one row for each key.
pub proof fn priced_rows_are_rows_of_keys(sold: Rows, keys: Seq<Row>)
    requires
        are_group_keys(keys, sold, by_store_and_item()),
    ensures
        project(revenues(sold), store_and_revenue()) == rows_of_items(keys, priced_rows(sold)),
{
    let map = |rows: Rows| project(rows, store_and_revenue());
    revenues_are_rows_of_keys(sold, keys);
    project_maps_each_row(store_and_revenue());
    assert forall|i: int| 0 <= i < keys.len() implies priced_rows(sold)(#[trigger] keys[i]) == map(
        revenue_rows(sold)(keys[i]),
    ) by {
        project_one_row(revenue_row(sold, keys[i]), store_and_revenue());
    }
    mapping_each_item_maps_all(keys, revenue_rows(sold), priced_rows(sold), map);
}

/// The store and the revenue of the group of a slot.
pub proof fn priced_row_of_a_slot(sold: Rows, store: int, i: int, state: u8, total: i64)
    requires
        is_slot_of(state, total, group_of_slot(sold, store, i)),
    ensures
        priced_rows(sold)(key_of_slot(store, i)) == Multiset::singleton(
            seq![Value::Integer(store), revenue_of(state, total)],
        ),
{
    revenue_row_of_a_slot(sold, store, i, state, total);
    let row = revenue_row(sold, key_of_slot(store, i));
    assert(evaluate_each(store_and_revenue(), row) =~= seq![
        Value::Integer(store),
        revenue_of(state, total),
    ]) by {
        reveal_with_fuel(evaluate, 1);
    }
}

/// What is known of the revenues of one store.
#[derive(Clone, Copy)]
pub struct RevenueCounts {
    /// How many revenues there are.
    pub rows: u64,
    /// How many of them are not NULL.
    pub count: u64,
    /// The digits of the sum of those.
    pub total: i64,
}

/// Whether a row with a store and a revenue has a revenue that is not NULL.
pub open spec fn has_revenue() -> spec_fn(Row) -> bool {
    |row: Row| row[1] != Value::Null
}

/// Whether these are the counts and the sum of rows with the store and a revenue.
pub open spec fn are_counts_of(counts: RevenueCounts, priced: Rows, store: int) -> bool {
    &&& counts.rows == priced.len()
    &&& counts.count == priced.filter(has_revenue()).len()
    &&& counts.total == sum(Expression::Column(1), priced)
    &&& forall|row: Row| #[trigger]
        priced.count(row) > 0 ==> row.len() == 2 && row[0] == Value::Integer(store)
}

/// The counts once there is one more revenue.
proof fn counts_take_a_row(
    counts: RevenueCounts,
    priced: Rows,
    store: int,
    row: Row,
    after: RevenueCounts,
)
    requires
        are_counts_of(counts, priced, store),
        row.len() == 2,
        row[0] == Value::Integer(store),
        after.rows == counts.rows + 1,
        after.count == counts.count + if row[1] == Value::Null {
            0int
        } else {
            1
        },
        after.total == counts.total + find_summand(row[1]),
    ensures
        are_counts_of(after, priced.add(Multiset::singleton(row)), store),
{
    let more = priced.add(Multiset::singleton(row));
    assert(more =~= priced.insert(row));
    if row[1] == Value::Null {
        assert(more.filter(has_revenue()) =~= priced.filter(has_revenue()));
    } else {
        assert(more.filter(has_revenue()) =~= priced.filter(has_revenue()).insert(row));
    }
    sum_adds_a_row(Expression::Column(1), priced, row);
    assert forall|other: Row| #[trigger] more.count(other) > 0 implies other.len() == 2 && other[0]
        == Value::Integer(store) by {
        if other != row {
            assert(priced.count(other) > 0);
        }
    }
}

/// What `sum` returns for the revenues.
pub open spec fn sum_value(counts: RevenueCounts) -> Value {
    if counts.count > 0 {
        Value::Decimal { digits: counts.total as int, scale: 2 }
    } else {
        Value::Null
    }
}

/// The average of the revenues, which is NULL if all of them are.
pub open spec fn average_value(counts: RevenueCounts) -> Value {
    if counts.count > 0 {
        Value::Float(
            float_quotient(
                decimal_as_float(counts.total as int, 2),
                nearest_float(counts.count as int),
            ),
        )
    } else {
        Value::Null
    }
}

/// The sum and the count that SQL has for the revenues.
proof fn counts_have_the_aggregates(counts: RevenueCounts, priced: Rows, store: int)
    requires
        are_counts_of(counts, priced, store),
    ensures
        evaluate_aggregates(sum_and_count(), priced) == seq![
            sum_value(counts),
            Value::Integer(counts.count as int),
        ],
{
    let argument = Expression::Column(1);
    let with_values = priced.filter(has_revenue());
    assert(priced.filter(|row: Row| evaluate(argument, row) != Value::Null) =~= with_values);
    if has_values(argument, priced) {
        let row = choose|row: Row| #[trigger]
            priced.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(with_values.count(row) > 0);
        assert(with_values.len() > 0);
    }
    if with_values.len() > 0 {
        let row = with_values.choose();
        assert(with_values.count(row) > 0);
        assert(priced.count(row) > 0 && evaluate(argument, row) != Value::Null);
        assert(has_values(argument, priced));
    }
    let functions = sum_and_count();
    assert(evaluate_aggregate(functions[0], priced) == sum_value(counts));
    assert(evaluate_aggregate(functions[1], priced) == Value::Integer(counts.count as int));
    assert(evaluate_aggregates(functions, priced) =~= seq![
        sum_value(counts),
        Value::Integer(counts.count as int),
    ]);
}

/// The average of a row with the store, the sum and the count.
proof fn average_of_counts(row: Row, counts: RevenueCounts)
    requires
        row.len() == 3,
        row[1] == sum_value(counts),
        row[2] == Value::Integer(counts.count as int),
    ensures
        evaluate_each(store_and_average(), row) == seq![row[0], average_value(counts)],
{
    reveal_with_fuel(evaluate, 3);
    assert(evaluate(average(), row) == average_value(counts));
    assert(evaluate_each(store_and_average(), row) =~= seq![row[0], average_value(counts)]);
}

/// The averages of the sales of one store: one, if the store has a sale, and otherwise none.
pub proof fn the_store_has_one_average(sold: Rows, store: int, counts: RevenueCounts)
    requires
        are_counts_of(counts, project(revenues(sold), store_and_revenue()), store),
    ensures
        averages(sold) == if counts.rows > 0 {
            Multiset::singleton(seq![Value::Integer(store), average_value(counts)])
        } else {
            Multiset::<Row>::empty()
        },
{
    let priced = project(revenues(sold), store_and_revenue());
    let groups = by_store();
    let functions = sum_and_count();
    if counts.rows == 0 {
        let keys = Seq::<Row>::empty();
        assert(are_group_keys(keys, priced, groups));
        a_row_for_each_key_is_the_aggregate(keys, priced, groups, functions);
        assert(aggregate_each(keys, priced, groups, functions) =~= Seq::<Row>::empty());
        assert(aggregate(priced, groups, functions) =~= Multiset::<Row>::empty());
        project_one_row(seq![], store_and_average());
    } else {
        let key = seq![Value::Integer(store)];
        let keys = seq![key];
        assert forall|row: Row| #[trigger] priced.count(row) > 0 implies evaluate_group_key(
            groups,
            row,
        ) == key by {
            reveal_with_fuel(evaluate, 1);
            assert(evaluate_group_key(groups, row) =~= key);
        }
        assert(select_group(priced, groups, key) =~= priced);
        assert(keys[0] == key);
        assert(are_group_keys(keys, priced, groups));
        a_row_for_each_key_is_the_aggregate(keys, priced, groups, functions);
        counts_have_the_aggregates(counts, priced, store);
        let grouped = seq![
            Value::Integer(store),
            sum_value(counts),
            Value::Integer(counts.count as int),
        ];
        assert(key + evaluate_aggregates(functions, priced) =~= grouped);
        assert(aggregate_each(keys, priced, groups, functions) =~= seq![grouped]);
        assert(seq![grouped].to_multiset() =~= Multiset::singleton(grouped));
        average_of_counts(grouped, counts);
        project_one_row(grouped, store_and_average());
    }
}

/// Whether a revenue is at most `factor` times an average, as the plan compares them. A
/// revenue or an average that is NULL is not.
pub open spec fn is_low_value(revenue: Value, factor: Value, average: Value) -> bool {
    &&& revenue matches Value::Decimal { digits, scale }
    &&& factor matches Value::Float(factor)
    &&& average matches Value::Float(average)
    &&& find_place_of_float(decimal_as_float(digits, scale)) <= find_place_of_float(
        float_product(factor, average),
    )
}

/// What the plan keeps of one revenue and the average of its store: the item, the revenue and
/// the store, if the revenue is low.
proof fn low_revenue_of_one_row(revenue: Row, average: Row, factor: Value)
    requires
        revenue.len() == 3,
        revenue[0] is Integer,
        revenue[0] == average[0],
        revenue[2] is Null || revenue[2] is Decimal,
        average.len() == 2,
        average[1] is Null || average[1] is Float,
        factor is Float,
    ensures
        low_revenues(Multiset::singleton(revenue), Multiset::singleton(average), factor)
            == if is_low_value(revenue[2], factor, average[1]) {
            Multiset::singleton(seq![revenue[1], revenue[2], average[0]])
        } else {
            Multiset::<Row>::empty()
        },
{
    let conditions = is_low(factor);
    let pair = revenue + average;
    join_two_rows(revenue, average, conditions);
    assert(pair[0] == revenue[0] && pair[1] == revenue[1] && pair[2] == revenue[2] && pair[3]
        == average[0] && pair[4] == average[1]);
    assert(evaluate(conditions[0], pair) == Value::Boolean(true)) by {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(conditions[0], pair) == compare(pair[0], CompareType::Equal, pair[3]));
    }
    assert((evaluate(conditions[1], pair) == Value::Boolean(true)) == is_low_value(
        revenue[2],
        factor,
        average[1],
    )) by {
        reveal_with_fuel(evaluate, 3);
    }
    if passes_all(conditions, pair) {
        assert(evaluate(conditions[1], pair) == Value::Boolean(true));
    }
    assert(evaluate_each(item_revenue_and_store(), pair) =~= seq![
        revenue[1],
        revenue[2],
        average[0],
    ]) by {
        reveal_with_fuel(evaluate, 1);
    }
    project_one_row(pair, item_revenue_and_store());
}

/// The low revenues of some revenues are those of each of them.
proof fn low_revenues_are_of_each_row(averages: Rows, factor: Value)
    ensures
        maps_each_row(|rows: Rows| low_revenues(rows, averages, factor)),
{
    let map = |rows: Rows| low_revenues(rows, averages, factor);
    let pairs = |rows: Rows| product(rows, averages);
    let low = |rows: Rows| filter(rows, is_low(factor));
    let kept = |rows: Rows| project(rows, item_revenue_and_store());
    product_maps_each_row(averages);
    filter_maps_each_row(is_low(factor));
    project_maps_each_row(item_revenue_and_store());
    let nothing = Multiset::<Row>::empty();
    assert(map(nothing) == kept(low(pairs(nothing))));
    assert forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second)) by {
        let (a, b) = (pairs(first), pairs(second));
        assert(pairs(first.add(second)) == a.add(b));
        let (c, d) = (low(a), low(b));
        assert(low(a.add(b)) == c.add(d));
        assert(kept(c.add(d)) == kept(c).add(kept(d)));
        assert(map(first.add(second)) == kept(low(pairs(first.add(second)))));
        assert(map(first) == kept(c));
        assert(map(second) == kept(d));
    }
}

/// What the plan keeps of the group of a key, for the average of the store.
pub open spec fn low_rows(sold: Rows, average: Row, factor: Value) -> spec_fn(Row) -> Rows {
    |key: Row|
        low_revenues(
            Multiset::singleton(revenue_row(sold, key)),
            Multiset::singleton(average),
            factor,
        )
}

/// The low revenues for one average are those of the groups of all keys.
pub proof fn low_revenues_are_rows_of_keys(sold: Rows, keys: Seq<Row>, average: Row, factor: Value)
    requires
        are_group_keys(keys, sold, by_store_and_item()),
    ensures
        low_revenues(revenues(sold), Multiset::singleton(average), factor) == rows_of_items(
            keys,
            low_rows(sold, average, factor),
        ),
{
    let averages = Multiset::singleton(average);
    let map = |rows: Rows| low_revenues(rows, averages, factor);
    revenues_are_rows_of_keys(sold, keys);
    low_revenues_are_of_each_row(averages, factor);
    mapping_each_item_maps_all(keys, revenue_rows(sold), low_rows(sold, average, factor), map);
}

/// What the plan keeps of the group of a slot: the item, the revenue and the store, if the
/// revenue is low for the average.
pub proof fn low_row_of_a_slot(
    sold: Rows,
    store: int,
    i: int,
    state: u8,
    total: i64,
    average: Value,
    factor: Value,
)
    requires
        is_slot_of(state, total, group_of_slot(sold, store, i)),
        average is Null || average is Float,
        factor is Float,
    ensures
        low_rows(sold, seq![Value::Integer(store), average], factor)(key_of_slot(store, i))
            == if is_low_value(revenue_of(state, total), factor, average) {
            Multiset::singleton(
                seq![item_of_slot(i), revenue_of(state, total), Value::Integer(store)],
            )
        } else {
            Multiset::<Row>::empty()
        },
{
    revenue_row_of_a_slot(sold, store, i, state, total);
    low_revenue_of_one_row(
        revenue_row(sold, key_of_slot(store, i)),
        seq![Value::Integer(store), average],
        factor,
    );
}

/// Without an average, no revenue is low.
pub proof fn no_average_has_no_low_revenues(revenues: Rows, factor: Value)
    ensures
        low_revenues(revenues, Multiset::empty(), factor) == Multiset::<Row>::empty(),
{
    product_with_nothing(revenues);
    assert(filter(Multiset::<Row>::empty(), is_low(factor)) =~= Multiset::<Row>::empty());
    project_one_row(seq![], item_revenue_and_store());
}

/// The rows of one more key.
pub proof fn rows_of_one_more_key(keys: Seq<Row>, key: Row, rows_of: spec_fn(Row) -> Rows)
    ensures
        rows_of_items(keys.push(key), rows_of) == rows_of_items(keys, rows_of).add(rows_of(key)),
{
    assert(keys.push(key).drop_last() =~= keys);
}

/// Counts the revenues of the sales of one store, and adds up those that are not NULL. Fails
/// if the sum gets too large.
pub fn count_revenues(sums: &PriceSums, Ghost(store): Ghost<int>) -> (result: Result<
    RevenueCounts,
    &'static str,
>)
    requires
        sums.is_right(store),
    ensures
        result matches Ok(counts) ==> are_counts_of(
            counts,
            project(revenues(sums.rows@), store_and_revenue()),
            store,
        ),
{
    let ghost sold = sums.rows@;
    let ghost priced_of = priced_rows(sold);
    let slot_count = sums.states.len();
    let mut counts = RevenueCounts { rows: 0, count: 0, total: 0 };
    let ghost mut keys = Seq::<Row>::empty();
    proof {
        assert(Multiset::<Row>::empty().filter(has_revenue()) =~= Multiset::<Row>::empty());
        assert(sum(Expression::Column(1), Multiset::<Row>::empty()) == 0);
    }
    for i in 0..slot_count
        invariant
            slot_count == sums.states@.len(),
            sums.is_right(store),
            sold == sums.rows@,
            priced_of == priced_rows(sold),
            are_keys_of_slots(keys, sums.states@, store, i as int),
            are_counts_of(counts, rows_of_items(keys, priced_of), store),
            counts.rows <= i,
            counts.count <= i,
    {
        let state = sums.states[i];
        proof {
            the_next_slot_has_a_new_key(keys, sums.states@, store, i as int);
        }
        if state != NO_SALES {
            let total = sums.totals[i];
            let ghost key = key_of_slot(store, i as int);
            let ghost row = seq![Value::Integer(store), revenue_of(state, total)];
            let ghost before = counts;
            counts.rows = counts.rows + 1;
            if state == HAS_PRICES {
                counts.count = counts.count + 1;
                counts.total = match counts.total.checked_add(total) {
                    Some(total) => total,
                    None => {
                        return Err("the sum of the revenues of a store is too large");
                    },
                };
            }
            proof {
                assert(is_slot_of(state, total, group_of_slot(sold, store, i as int)));
                priced_row_of_a_slot(sold, store, i as int, state, total);
                rows_of_one_more_key(keys, key, priced_of);
                counts_take_a_row(before, rows_of_items(keys, priced_of), store, row, counts);
                keys = keys.push(key);
            }
        }
    }
    proof {
        sums.slots_with_sales_are_the_groups(store, keys);
        priced_rows_are_rows_of_keys(sold, keys);
    }
    Ok(counts)
}

/// The average of the revenues, where `None` is NULL.
pub fn compute_average(counts: RevenueCounts) -> (average: Option<f64>)
    ensures
        average is Some == average_value(counts) is Float,
        average matches Some(average) ==> average_value(counts) == Value::Float(average),
        average is None ==> average_value(counts) == Value::Null,
{
    if counts.count == 0 {
        None
    } else {
        Some(
            divide_floats(
                convert_decimal(counts.total as i128, 2),
                round_to_float(counts.count as i128),
            ),
        )
    }
}

/// Where SQL has a float among all of them.
pub fn find_place(value: f64) -> (place: i128)
    ensures
        place == find_place_of_float(value),
{
    let bits = value.to_bits();
    if bits >= 0x8000_0000_0000_0000 {
        -1 - ((bits - 0x8000_0000_0000_0000) as i128)
    } else {
        bits as i128
    }
}

/// Whether a revenue with these digits is at most the threshold, as SQL compares them.
#[inline(always)]
pub fn is_revenue_low(total: i64, threshold_place: i128) -> (is_low: bool)
    ensures
        is_low == (find_place_of_float(decimal_as_float(total as int, 2)) <= threshold_place),
{
    find_place(convert_decimal(total as i128, 2)) <= threshold_place
}

} // verus!
