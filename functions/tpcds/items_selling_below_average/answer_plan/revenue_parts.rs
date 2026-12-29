//! The low revenues of sales that are in parts by their store: no revenue of one part is compared
//! with the average of another, so the low revenues of each part can be found on their own.

use super::plan_parts::{
    averages, by_store, by_store_and_item, is_low, item_revenue_and_store, low_revenues,
    low_revenues_of, revenue_sums, revenues, store_and_average, store_and_revenue, sum_and_count,
    sum_of_prices,
};
use super::row_lists::project_one_row;
use super::sold_rows::{are_sold_rows, is_key};
use sql_semantics::facts::group_bags::groups_of_workers_add_up;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, joins_of_parts_add_up, nothing_matches, projections_of_parts_add_up,
};
use sql_semantics::facts::projected_rows::{
    projected_row_has_a_source, projecting_each_item_projects_all,
};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item, same_rows_of_each};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{evaluate_each, passes_all, project};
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

/// A row that `GROUP BY` returns is the key of one of the rows, and what its group has.
pub proof fn find_row_of_group(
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

/// A revenue is of the store of one of the sales.
pub proof fn find_sale_of_revenue(sold: Rows, revenue: Row) -> (sale: Row)
    requires
        revenues(sold).count(revenue) > 0,
    ensures
        sold.count(sale) > 0,
        revenue.len() == 3,
        revenue[0] == sale[0],
{
    let sale = find_row_of_group(sold, by_store_and_item(), sum_of_prices(), revenue);
    let key = evaluate_group_key(by_store_and_item(), sale);
    assert(key.len() == 2 && key[0] == sale[0]);
    sale
}

/// An average is of the store of one of the sales.
pub proof fn find_sale_of_average(sold: Rows, average: Row) -> (sale: Row)
    requires
        averages(sold).count(average) > 0,
    ensures
        sold.count(sale) > 0,
        average.len() == 2,
        average[0] == sale[0],
{
    let sums = revenue_sums(sold);
    projected_row_has_a_source(sums, store_and_average(), average);
    let summed = choose|summed: Row| #[trigger]
        sums.count(summed) > 0 && evaluate_each(store_and_average(), summed) == average;
    let priced_rows = project(revenues(sold), store_and_revenue());
    let priced = find_row_of_group(priced_rows, by_store(), sum_and_count(), summed);
    let key = evaluate_group_key(by_store(), priced);
    assert(key.len() == 1 && key[0] == priced[0]);
    assert(summed[0] == priced[0]);
    projected_row_has_a_source(revenues(sold), store_and_revenue(), priced);
    let revenue = choose|revenue: Row| #[trigger]
        revenues(sold).count(revenue) > 0 && evaluate_each(store_and_revenue(), revenue) == priced;
    assert(priced[0] == revenue[0]);
    find_sale_of_revenue(sold, revenue)
}

/// A revenue is only low for the average of its own store.
pub proof fn low_revenue_is_of_the_store(revenue: Row, average: Row, factor: Value)
    requires
        revenue.len() == 3,
        is_key(revenue[0]),
        is_key(average[0]),
        average.len() == 2,
    ensures
        passes_all(is_low(factor), revenue + average) ==> revenue[0] is Integer && revenue[0]
            == average[0],
{
    reveal_with_fuel(evaluate, 2);
    let pair = revenue + average;
    let conditions = is_low(factor);
    assert(pair[0] == revenue[0] && pair[3] == average[0]);
    assert(evaluate(conditions[0], pair) == compare(pair[0], CompareType::Equal, pair[3]));
}

/// Whether every one of `rows` has a store of this class, where the store is a key or NULL.
pub open spec fn are_of_class(rows: Rows, class_of: spec_fn(Value) -> int, class: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_key(row[0]) && class_of(row[0]) == class
}

/// The revenues of sales of one class have no low revenue for the averages of another.
proof fn other_classes_do_not_match(
    sold: Rows,
    sold_again: Rows,
    class_of: spec_fn(Value) -> int,
    class: int,
    other: int,
    factor: Value,
)
    requires
        are_of_class(sold, class_of, class),
        are_of_class(sold_again, class_of, other),
        class != other,
    ensures
        !have_a_match(revenues(sold), averages(sold_again), is_low(factor)),
{
    let (left, right) = (revenues(sold), averages(sold_again));
    assert forall|revenue: Row, average: Row|
        #![trigger left.count(revenue), right.count(average)]
        left.count(revenue) > 0 && right.count(average) > 0 implies !passes_all(
        is_low(factor),
        revenue + average,
    ) by {
        let sale = find_sale_of_revenue(sold, revenue);
        let other_sale = find_sale_of_average(sold_again, average);
        low_revenue_is_of_the_store(revenue, average, factor);
    }
}

/// The low revenues of all parts are those of each part, if `class_of` tells from the store of
/// a sale which part has it.
pub proof fn low_revenues_of_parts<T>(
    parts: Seq<T>,
    first_of: spec_fn(T) -> Rows,
    second_of: spec_fn(T) -> Rows,
    class_of: spec_fn(Value) -> int,
    factor: Value,
)
    requires
        forall|p: int|
            #![trigger parts[p]]
            0 <= p < parts.len() ==> are_of_class(first_of(parts[p]), class_of, p) && are_of_class(
                second_of(parts[p]),
                class_of,
                p,
            ),
    ensures
        low_revenues_of(rows_of_items(parts, first_of), rows_of_items(parts, second_of), factor)
            == rows_of_items(
            parts,
            |part: T| low_revenues_of(first_of(part), second_of(part), factor),
        ),
{
    let class_of_key = |key: Row| class_of(key[0]);
    let (first, second) = (rows_of_items(parts, first_of), rows_of_items(parts, second_of));

    // The revenues of all parts are those of each part.
    let grouped_first = |item: T| aggregate(first_of(item), by_store_and_item(), sum_of_prices());
    let revenues_of_first = |part: T| revenues(first_of(part));
    assert forall|w: int, row: Row|
        0 <= w < parts.len() && #[trigger] first_of(parts[w]).count(row) > 0 implies class_of_key(
        evaluate_group_key(by_store_and_item(), row),
    ) == w by {
        assert(evaluate_group_key(by_store_and_item(), row)[0] == row[0]);
    }
    groups_of_workers_add_up(parts, first_of, class_of_key, by_store_and_item(), sum_of_prices());
    assert(rows_of_items(parts, grouped_first) == revenues(first));
    same_rows_of_each(parts, revenues_of_first, parts, grouped_first);

    // So are the averages.
    let grouped_second = |item: T| aggregate(second_of(item), by_store_and_item(), sum_of_prices());
    assert forall|w: int, row: Row|
        0 <= w < parts.len() && #[trigger] second_of(parts[w]).count(row) > 0 implies class_of_key(
        evaluate_group_key(by_store_and_item(), row),
    ) == w by {
        assert(evaluate_group_key(by_store_and_item(), row)[0] == row[0]);
    }
    groups_of_workers_add_up(parts, second_of, class_of_key, by_store_and_item(), sum_of_prices());
    assert(rows_of_items(parts, grouped_second) == revenues(second));
    let priced = |item: T| project(grouped_second(item), store_and_revenue());
    projecting_each_item_projects_all(parts, grouped_second, store_and_revenue());
    assert(rows_of_items(parts, priced) == project(revenues(second), store_and_revenue()));
    assert forall|w: int, row: Row|
        0 <= w < parts.len() && #[trigger] priced(parts[w]).count(row) > 0 implies class_of_key(
        evaluate_group_key(by_store(), row),
    ) == w by {
        let sold_again = second_of(parts[w]);
        projected_row_has_a_source(revenues(sold_again), store_and_revenue(), row);
        let revenue = choose|revenue: Row| #[trigger]
            revenues(sold_again).count(revenue) > 0 && evaluate_each(store_and_revenue(), revenue)
                == row;
        let sale = find_sale_of_revenue(sold_again, revenue);
        assert(row[0] == revenue[0]);
        assert(evaluate_group_key(by_store(), row)[0] == row[0]);
    }
    groups_of_workers_add_up(parts, priced, class_of_key, by_store(), sum_and_count());
    let summed = |item: T| aggregate(priced(item), by_store(), sum_and_count());
    assert(rows_of_items(parts, summed) == revenue_sums(second));
    projecting_each_item_projects_all(parts, summed, store_and_average());
    let averaged = |item: T| project(summed(item), store_and_average());
    assert(rows_of_items(parts, averaged) == averages(second));
    let averages_of_second = |part: T| averages(second_of(part));
    same_rows_of_each(parts, averages_of_second, parts, averaged);

    // A revenue of one part is not low for an average of another.
    let conditions = is_low(factor);
    assert forall|i: int, j: int|
        0 <= i < parts.len() && 0 <= j < parts.len() && i != j implies !#[trigger] have_a_match(
        revenues_of_first(parts[i]),
        averages_of_second(parts[j]),
        conditions,
    ) by {
        other_classes_do_not_match(first_of(parts[i]), second_of(parts[j]), class_of, i, j, factor);
    }
    joins_of_parts_add_up(parts, revenues_of_first, averages_of_second, conditions);
    let joined = |part: T| join(revenues_of_first(part), averages_of_second(part), conditions);
    projections_of_parts_add_up(parts, joined, item_revenue_and_store());
    let low = |part: T| project(joined(part), item_revenue_and_store());
    same_rows_of_each(
        parts,
        low,
        parts,
        |part: T| low_revenues_of(first_of(part), second_of(part), factor),
    );
}

/// Whether a sale has a store.
pub open spec fn has_store() -> spec_fn(Row) -> bool {
    |row: Row| row[0] is Integer
}

/// The rows of two items are those of the first and those of the second.
proof fn rows_of_two_items<T>(first: T, second: T, rows_of: spec_fn(T) -> Rows)
    ensures
        rows_of_items(seq![first, second], rows_of) == rows_of(first).add(rows_of(second)),
{
    let both = seq![first, second];
    assert(both.drop_last() =~= seq![first]);
    assert(both.last() == second);
    rows_of_one_item(first, rows_of);
}

/// Sales without a store have no low revenues.
proof fn sales_without_a_store_have_no_low_revenues(sold: Rows, sold_again: Rows, factor: Value)
    requires
        forall|row: Row| #[trigger] sold.count(row) > 0 ==> row[0] == Value::Null,
        forall|row: Row| #[trigger] sold_again.count(row) > 0 ==> row[0] == Value::Null,
    ensures
        low_revenues_of(sold, sold_again, factor) == Multiset::<Row>::empty(),
{
    let (left, right) = (revenues(sold), averages(sold_again));
    assert(!have_a_match(left, right, is_low(factor))) by {
        assert forall|revenue: Row, average: Row|
            #![trigger left.count(revenue), right.count(average)]
            left.count(revenue) > 0 && right.count(average) > 0 implies !passes_all(
            is_low(factor),
            revenue + average,
        ) by {
            let sale = find_sale_of_revenue(sold, revenue);
            let other_sale = find_sale_of_average(sold_again, average);
            low_revenue_is_of_the_store(revenue, average, factor);
        }
    }
    nothing_matches(left, right, is_low(factor));
    project_one_row(seq![], item_revenue_and_store());
}

/// Sales without a store can be left out.
pub proof fn sales_without_a_store_do_not_matter(sold: Rows, sold_again: Rows, factor: Value)
    requires
        are_sold_rows(sold),
        are_sold_rows(sold_again),
    ensures
        low_revenues_of(sold.filter(has_store()), sold_again.filter(has_store()), factor)
            == low_revenues_of(sold, sold_again, factor),
{
    let has_none = |row: Row| !(row[0] is Integer);
    let with_store = (sold.filter(has_store()), sold_again.filter(has_store()));
    let without_store = (sold.filter(has_none), sold_again.filter(has_none));
    let parts = seq![with_store, without_store];
    let first_of = |part: (Rows, Rows)| part.0;
    let second_of = |part: (Rows, Rows)| part.1;
    let class_of = |store: Value|
        if store is Integer {
            0int
        } else {
            1int
        };
    assert forall|p: int|
        #![trigger parts[p]]
        0 <= p < parts.len() implies are_of_class(first_of(parts[p]), class_of, p) && are_of_class(
        second_of(parts[p]),
        class_of,
        p,
    ) by {
        assert forall|row: Row| #[trigger] first_of(parts[p]).count(row) > 0 implies is_key(row[0])
            && class_of(row[0]) == p by {
            assert(sold.count(row) > 0);
        }
        assert forall|row: Row| #[trigger] second_of(parts[p]).count(row) > 0 implies is_key(row[0])
            && class_of(row[0]) == p by {
            assert(sold_again.count(row) > 0);
        }
    }
    low_revenues_of_parts(parts, first_of, second_of, class_of, factor);
    rows_of_two_items(with_store, without_store, first_of);
    rows_of_two_items(with_store, without_store, second_of);
    assert(with_store.0.add(without_store.0) =~= sold);
    assert(with_store.1.add(without_store.1) =~= sold_again);
    let low_of = |part: (Rows, Rows)| low_revenues_of(first_of(part), second_of(part), factor);
    rows_of_two_items(with_store, without_store, low_of);
    assert forall|row: Row| #[trigger] without_store.0.count(row) > 0 implies row[0]
        == Value::Null by {
        assert(sold.count(row) > 0);
    }
    assert forall|row: Row| #[trigger] without_store.1.count(row) > 0 implies row[0]
        == Value::Null by {
        assert(sold_again.count(row) > 0);
    }
    sales_without_a_store_have_no_low_revenues(without_store.0, without_store.1, factor);
    let low = low_revenues_of(with_store.0, with_store.1, factor);
    assert(low.add(Multiset::empty()) =~= low);
}

} // verus!
