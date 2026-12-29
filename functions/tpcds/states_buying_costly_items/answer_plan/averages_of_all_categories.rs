//! The plan compares each sold item with the average price of its category, and it only finds
//! the averages of the categories that have a sold item. The chain finds the average of every
//! category before it reads a sale. `plan_compares_with_all_averages` says that this makes no
//! difference to the states of the costly sales: the plan's averages are those of all
//! categories but for the categories without a sold item, which no sold item is compared
//! with, and a sold item without an average is not costly.

use super::distinct_rows::{
    distinct_row_is_there_once, distinct_values, find_source_of_distinct_row,
    values_of_row_are_distinct_row,
};
use super::group_lost_rows::{
    aggregate_has_all_but, aggregate_returns_row_of_each_group, find_source_of_projected_row,
    is_row_of_a_group, row_of_group, selection_has_all_but,
};
use super::kit_join::values_match;
use super::kit_join_order::{project_both, projected_rows_have_all_columns};
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_rows_of_both::{
    find_pair_of_joined_row, join_with_lost_has_all_but, rows_never_lost_are_all,
};
use super::plan_parts::{
    same_values_are_compared,
    address_columns, averages_of, categories_of, category_and_average, category_and_price,
    compared_by_plan, customer_columns, days_of_month, first_three, is_address_of_sale,
    is_average_of_category, is_costly, is_customer_of_sale, is_day_of_sale, is_item_of_sale,
    is_of_listed_category, item_columns, only_first, only_second, price_category_and_address,
    price_category_and_sale, price_category_and_state, price_state_and_average, priced_items,
    sale_and_day, sales_in_states, second_and_first, sold_in_states, sold_items, sold_on_days,
    sold_to_customers, states_of_costly, sum_and_count,
};
use sql_semantics::facts::projected_rows::fewer_rows_have_fewer_projected;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::{anti_join, left_join, product};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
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

/// Whether a value is a text or NULL.
pub open spec fn is_text_or_null(value: Value) -> bool {
    value is Null || value is Text
}

/// Whether every row has `width` columns, and a text or NULL in `column`.
pub open spec fn has_texts_in(rows: Rows, width: nat, column: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> row.len() == width && is_text_or_null(row[column])
}

/// Whether every row of `sold` has three columns, and in the second one the category of one of
/// `items`.
pub open spec fn has_categories_of(sold: Rows, items: Rows) -> bool {
    forall|row: Row| #[trigger]
        sold.count(row) > 0 ==> row.len() == 3 && exists|item: Row| #[trigger]
            items.count(item) > 0 && item[0] == row[1]
}

/// Every category that an item has, once.
pub open spec fn all_categories(items: Rows) -> Rows {
    distinct_values(items, only_first())
}

/// The average price of the items of every category, and then the category.
pub open spec fn all_averages(items: Rows) -> Rows {
    averages_of(priced_items(items, all_categories(items)))
}

/// The price and the state of each sold item with each of `averages` that is of its category.
pub open spec fn compared_with(sold: Rows, averages: Rows) -> Rows {
    project(filter(product(sold, averages), is_average_of_category()), price_state_and_average())
}

/// True for a row that is none of the categories of the sold items.
pub open spec fn is_no_category_of(sold: Rows) -> spec_fn(Row) -> bool {
    |row: Row| categories_of(sold).count(row) == 0
}

/// True for a row that has in `column` a category that no sold item has.
pub open spec fn has_category_not_of(sold: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| categories_of(sold).count(seq![row[column]]) == 0
}

/// Two texts that a join takes as equal are the same value.
pub proof fn matching_texts_are_the_same(value: Value, other: Value)
    requires
        is_text_or_null(value),
        is_text_or_null(other),
        values_match(value, other),
    ensures
        value == other,
{
    assert(compare(value, CompareType::Equal, other) == Value::Boolean(true));
    assert(value is Text && other is Text);
    assert(value->Text_0 == other->Text_0);
}

/// A row of an input is among the projected rows.
pub proof fn row_is_projected(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    let nothing = Multiset::<Row>::empty();
    let one = nothing.insert(row);
    assert(one.subset_of(rows));
    fewer_rows_have_fewer_projected(one, rows, expressions);
    project_adds_a_row(nothing, expressions, row);
    assert(project(one, expressions).count(evaluate_each(expressions, row)) > 0);
}

/// A row that was created for the rows of an input was created for one of them.
proof fn find_source_of_created(input: Rows, create: spec_fn(Row) -> Rows, created: Row) -> (source:
    Row)
    requires
        for_each_row(input, create).count(created) > 0,
    ensures
        input.count(source) > 0,
        create(source).count(created) > 0,
    decreases input.len(),
{
    let row = input.choose();
    let rest = input.remove(row);
    if create(row).count(created) > 0 {
        assert(input.count(row) > 0);
        row
    } else {
        let source = find_source_of_created(rest, create, created);
        assert(input.count(source) > 0);
        source
    }
}

/// A projection of rows of which some are lost has all rows of the projection of all of them,
/// but for those made of a lost row.
proof fn projection_has_all_but(
    kept: Rows,
    all: Rows,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_lost_after(evaluate_each(outputs, row)),
    ensures
        has_all_but(project(kept, outputs), project(all, outputs), is_lost_after),
{
    let none = Seq::<Expression>::empty();
    assert(filter(kept, none) =~= kept);
    assert(filter(all, none) =~= all);
    selection_has_all_but(kept, all, none, outputs, is_lost, is_lost_after);
}

/// The category and the price of each item: two columns, and the category is a text or NULL.
pub proof fn items_have_texts(item_table: Rows)
    requires
        forall|row: Row| #[trigger] item_table.count(row) > 0 ==> is_text_or_null(row[12]),
    ensures
        has_texts_in(project(item_table, category_and_price()), 2, 0),
{
    let items = project(item_table, category_and_price());
    assert forall|row: Row| #[trigger] items.count(row) > 0 implies row.len() == 2
        && is_text_or_null(row[0]) by {
        let source = find_source_of_projected_row(item_table, category_and_price(), row);
        assert(row[0] == source[12]);
    }
}

/// Every sold item has the category of an item of the table, whichever sales are read.
pub proof fn sold_items_have_categories(
    tables: Seq<Rows>,
    sales: Rows,
    month: Rows,
    constants: Row,
)
    requires
        tables[6] == tables[0],
    ensures
        has_categories_of(
            sales_in_states(tables, sales, month, constants),
            project(tables[6], category_and_price()),
        ),
{
    let listed = project(tables[0], item_columns());
    let sold = sold_items(listed, sales);
    let days = days_of_month(tables[2], month, constants);
    let on_days = sold_on_days(sold, days);
    let customers = project(tables[4], customer_columns());
    let of_customers = sold_to_customers(on_days, customers);
    let addresses = project(tables[5], address_columns());
    let in_states = sold_in_states(of_customers, addresses);
    let items = project(tables[6], category_and_price());
    projected_rows_have_all_columns(tables[0], item_columns());
    projected_rows_have_all_columns(
        filter(product(listed, sales), is_item_of_sale()),
        price_category_and_sale(),
    );
    projected_rows_have_all_columns(filter(product(sold, days), is_day_of_sale()), sale_and_day());
    projected_rows_have_all_columns(
        filter(product(on_days, customers), is_customer_of_sale()),
        price_category_and_address(),
    );
    projected_rows_have_all_columns(
        filter(product(of_customers, addresses), is_address_of_sale()),
        price_category_and_state(),
    );
    assert forall|row: Row| #[trigger] in_states.count(row) > 0 implies row.len() == 3 && exists|
        item: Row,
    | #[trigger] items.count(item) > 0 && item[0] == row[1] by {
        let last = find_pair_of_joined_row(
            of_customers,
            addresses,
            is_address_of_sale(),
            price_category_and_state(),
            row,
        );
        assert(row[1] == last.0[1]);
        let third = find_pair_of_joined_row(
            on_days,
            customers,
            is_customer_of_sale(),
            price_category_and_address(),
            last.0,
        );
        assert(last.0[1] == third.0[1]);
        let second = find_pair_of_joined_row(sold, days, is_day_of_sale(), sale_and_day(), third.0);
        assert(third.0[1] == second.0[1]);
        let first = find_pair_of_joined_row(
            listed,
            sales,
            is_item_of_sale(),
            price_category_and_sale(),
            second.0,
        );
        assert(second.0[1] == first.0[2]);
        let of_table = find_source_of_projected_row(tables[0], item_columns(), first.0);
        assert(first.0[2] == of_table[12]);
        row_is_projected(tables[6], category_and_price(), of_table);
        let item = evaluate_each(category_and_price(), of_table);
        assert(item[0] == of_table[12]);
        assert(items.count(item) > 0 && item[0] == row[1]);
    }
}

/// The category of a sold item is one of the categories of the sold items.
proof fn category_of_sold_is_listed(sold: Rows, row: Row)
    requires
        sold.count(row) > 0,
    ensures
        categories_of(sold).count(seq![row[1]]) == 1,
{
    row_is_projected(sold, only_second(), row);
    assert(evaluate_each(only_second(), row) =~= seq![row[1]]);
    assert(project(sold, only_second()).dom().contains(seq![row[1]]));
}

/// A category of the sold items has one column, with the category of an item.
proof fn find_item_of_category(sold: Rows, items: Rows, category: Row) -> (item: Row)
    requires
        has_categories_of(sold, items),
        categories_of(sold).count(category) > 0,
    ensures
        items.count(item) > 0,
        category =~= seq![item[0]],
{
    assert(project(sold, only_second()).dom().contains(category));
    let source = find_source_of_projected_row(sold, only_second(), category);
    assert(category =~= seq![source[1]]);
    choose|item: Row| #[trigger] items.count(item) > 0 && item[0] == source[1]
}

/// The categories of the sold items are categories of items.
proof fn categories_have_all_but(sold: Rows, items: Rows)
    requires
        has_categories_of(sold, items),
    ensures
        has_all_but(categories_of(sold), all_categories(items), is_no_category_of(sold)),
{
    let some = categories_of(sold);
    let all = all_categories(items);
    assert forall|row: Row| some.count(row) <= all.count(row) by {
        if some.count(row) > 0 {
            let item = find_item_of_category(sold, items, row);
            values_of_row_are_distinct_row(items, only_first(), item);
            assert(evaluate_group_key(only_first(), item) =~= row);
        }
    }
    assert(some.subset_of(all));
    assert forall|row: Row|
        #![trigger all.count(row)]
        #![trigger is_no_category_of(sold)(row)]
        all.count(row) > some.count(row) implies is_no_category_of(sold)(row) by {
        distinct_row_is_there_once(items, only_first(), row);
    }
}

/// An item and a category that the join of the two takes as the same have the same category.
proof fn item_has_its_category(item: Row, category: Row)
    requires
        item.len() == 2,
        category.len() == 1,
        is_text_or_null(item[0]),
        is_text_or_null(category[0]),
        passes_all(is_of_listed_category(), item + category),
    ensures
        item[0] == category[0],
{
    same_values_are_compared(item, category, 0, 2);
    matching_texts_are_the_same(item[0], category[0]);
}

/// A priced item has three columns: its category, its price, and its category once more.
proof fn priced_item_has_its_category_twice(items: Rows, categories: Rows, row: Row)
    requires
        has_texts_in(items, 2, 0),
        has_texts_in(categories, 1, 0),
        priced_items(items, categories).count(row) > 0,
    ensures
        row.len() == 3,
        row[0] == row[2],
        is_text_or_null(row[0]),
        categories.count(seq![row[2]]) > 0,
        exists|item: Row| #[trigger] items.count(item) > 0 && item[0] == row[0],
{
    let pair = find_pair_of_joined_row(items, categories, is_of_listed_category(), first_three(), row);
    item_has_its_category(pair.0, pair.1);
    assert(row =~= seq![pair.0[0], pair.0[1], pair.1[0]]);
    assert(pair.1 =~= seq![row[2]]);
}

/// Every category of the items is one column with a text or NULL.
proof fn all_categories_are_texts(items: Rows)
    requires
        has_texts_in(items, 2, 0),
    ensures
        has_texts_in(all_categories(items), 1, 0),
{
    let all = all_categories(items);
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies row.len() == 1 && is_text_or_null(
        row[0],
    ) by {
        let source = find_source_of_distinct_row(items, only_first(), row);
        assert(row =~= seq![source[0]]);
    }
}

/// The categories of the sold items are one column with a text or NULL.
proof fn categories_of_sold_are_texts(sold: Rows, items: Rows)
    requires
        has_categories_of(sold, items),
        has_texts_in(items, 2, 0),
    ensures
        has_texts_in(categories_of(sold), 1, 0),
{
    let some = categories_of(sold);
    assert forall|row: Row| #[trigger] some.count(row) > 0 implies row.len() == 1 && is_text_or_null(
        row[0],
    ) by {
        let item = find_item_of_category(sold, items, row);
    }
}

/// The priced items of the plan are those of all categories, but for the items of a category
/// that no sold item has.
proof fn priced_items_have_all_but(sold: Rows, items: Rows)
    requires
        has_categories_of(sold, items),
        has_texts_in(items, 2, 0),
    ensures
        has_all_but(
            priced_items(items, categories_of(sold)),
            priced_items(items, all_categories(items)),
            has_category_not_of(sold, 2),
        ),
{
    categories_have_all_but(sold, items);
    all_categories_are_texts(items);
    let all = all_categories(items);
    assert forall|item: Row, category: Row|
        #![trigger items.count(item), all.count(category)]
        all.count(category) > 0 && is_no_category_of(sold)(category) && items.count(item) > 0
            && passes_all(is_of_listed_category(), item + category) implies has_category_not_of(
        sold,
        2,
    )(evaluate_each(first_three(), item + category)) by {
        let priced = evaluate_each(first_three(), item + category);
        assert(priced[2] == category[0]);
        assert(seq![priced[2]] =~= category);
    }
    join_with_lost_has_all_but(
        items,
        categories_of(sold),
        all,
        is_of_listed_category(),
        first_three(),
        is_no_category_of(sold),
        has_category_not_of(sold, 2),
    );
}

/// The sums of the plan are those of all categories, but for the categories that no sold item
/// has.
proof fn sums_have_all_but(sold: Rows, items: Rows)
    requires
        has_categories_of(sold, items),
        has_texts_in(items, 2, 0),
    ensures
        has_all_but(
            aggregate(priced_items(items, categories_of(sold)), only_first(), sum_and_count()),
            aggregate(priced_items(items, all_categories(items)), only_first(), sum_and_count()),
            has_category_not_of(sold, 0),
        ),
{
    priced_items_have_all_but(sold, items);
    all_categories_are_texts(items);
    categories_of_sold_are_texts(sold, items);
    let kept = priced_items(items, categories_of(sold));
    let all = priced_items(items, all_categories(items));
    let is_lost = has_category_not_of(sold, 2);
    let is_lost_group = has_category_not_of(sold, 0);
    assert forall|row: Row, values: Row| all.count(row) > 0 && is_lost(row) implies #[trigger]
        is_lost_group(evaluate_group_key(only_first(), row) + values) by {
        priced_item_has_its_category_twice(items, all_categories(items), row);
        let group = evaluate_group_key(only_first(), row) + values;
        assert(group[0] == row[0]);
    }
    assert forall|row: Row, values: Row| kept.count(row) > 0 implies !#[trigger] is_lost_group(
        evaluate_group_key(only_first(), row) + values,
    ) by {
        priced_item_has_its_category_twice(items, categories_of(sold), row);
        let group = evaluate_group_key(only_first(), row) + values;
        assert(group[0] == row[0]);
        assert(seq![group[0]] =~= seq![row[2]]);
    }
    aggregate_has_all_but(kept, all, only_first(), sum_and_count(), is_lost, is_lost_group);
}

/// The averages of the plan are those of all categories, but for the categories that no sold
/// item has.
proof fn averages_have_all_but(sold: Rows, items: Rows)
    requires
        has_categories_of(sold, items),
        has_texts_in(items, 2, 0),
    ensures
        has_all_but(
            averages_of(priced_items(items, categories_of(sold))),
            all_averages(items),
            has_category_not_of(sold, 1),
        ),
{
    sums_have_all_but(sold, items);
    let kept = aggregate(priced_items(items, categories_of(sold)), only_first(), sum_and_count());
    let all = aggregate(priced_items(items, all_categories(items)), only_first(), sum_and_count());
    assert forall|row: Row|
        #![trigger all.count(row)]
        all.count(row) > 0 && has_category_not_of(sold, 0)(row) implies has_category_not_of(
        sold,
        0,
    )(evaluate_each(category_and_average(), row)) by {
        assert(evaluate_each(category_and_average(), row)[0] == row[0]);
    }
    projection_has_all_but(
        kept,
        all,
        category_and_average(),
        has_category_not_of(sold, 0),
        has_category_not_of(sold, 0),
    );
    let rated = project(all, category_and_average());
    assert forall|row: Row|
        #![trigger rated.count(row)]
        rated.count(row) > 0 && has_category_not_of(sold, 0)(row) implies has_category_not_of(
        sold,
        1,
    )(evaluate_each(second_and_first(), row)) by {
        assert(evaluate_each(second_and_first(), row)[1] == row[0]);
    }
    projection_has_all_but(
        project(kept, category_and_average()),
        rated,
        second_and_first(),
        has_category_not_of(sold, 0),
        has_category_not_of(sold, 1),
    );
}

/// An average of all categories has two columns, and its category is a text or NULL.
pub proof fn averages_have_texts(items: Rows)
    requires
        has_texts_in(items, 2, 0),
    ensures
        has_texts_in(all_averages(items), 2, 1),
{
    all_categories_are_texts(items);
    let priced = priced_items(items, all_categories(items));
    let sums = aggregate(priced, only_first(), sum_and_count());
    let rated = project(sums, category_and_average());
    let averages = all_averages(items);
    assert forall|row: Row| #[trigger] averages.count(row) > 0 implies row.len() == 2
        && is_text_or_null(row[1]) by {
        let second = find_source_of_projected_row(rated, second_and_first(), row);
        let sum = find_source_of_projected_row(sums, category_and_average(), second);
        aggregate_returns_row_of_each_group(priced, only_first(), sum_and_count(), sum);
        assert(is_row_of_a_group(priced, only_first(), sum_and_count(), sum));
        let source = choose|source: Row|
            #![trigger priced.count(source)]
            priced.count(source) > 0 && sum == row_of_group(
                priced,
                only_first(),
                sum_and_count(),
                evaluate_group_key(only_first(), source),
            );
        priced_item_has_its_category_twice(items, all_categories(items), source);
        assert(evaluate_group_key(only_first(), source) =~= seq![source[0]]);
        assert(sum[0] == source[0]);
        assert(second[0] == sum[0]);
        assert(row[1] == second[0]);
    }
}

/// A sold item and an average that the plan compares have the same category.
pub proof fn compared_rows_have_the_same_category(row: Row, average: Row)
    requires
        row.len() == 3,
        average.len() == 2,
        passes_all(is_average_of_category(), row + average),
    ensures
        values_match(row[1], average[1]),
{
    same_values_are_compared(row, average, 1, 4);
}

/// The states of the costly sales of the plan are those that the comparison with the average
/// of every category finds.
pub proof fn plan_compares_with_all_averages(sold: Rows, items: Rows, constants: Row)
    requires
        has_categories_of(sold, items),
        has_texts_in(items, 2, 0),
    ensures
        states_of_costly(compared_by_plan(sold, items), constants) == states_of_costly(
            compared_with(sold, all_averages(items)),
            constants,
        ),
{
    let averages = averages_of(priced_items(items, categories_of(sold)));
    let all = all_averages(items);
    let conditions = is_average_of_category();
    let outputs = price_state_and_average();
    averages_have_all_but(sold, items);
    averages_have_texts(items);
    // An average that the plan does not have is the average of no sold item.
    assert forall|row: Row, average: Row|
        #![trigger sold.count(row), all.count(average)]
        all.count(average) > 0 && has_category_not_of(sold, 1)(average) && sold.count(row) > 0
            && passes_all(conditions, row + average) implies is_never_lost()(
        evaluate_each(outputs, row + average),
    ) by {
        compared_rows_have_the_same_category(row, average);
        let item = choose|item: Row| #[trigger] items.count(item) > 0 && item[0] == row[1];
        matching_texts_are_the_same(row[1], average[1]);
        category_of_sold_is_listed(sold, row);
        assert(seq![average[1]] =~= seq![row[1]]);
    }
    join_with_lost_has_all_but(
        sold,
        averages,
        all,
        conditions,
        outputs,
        has_category_not_of(sold, 1),
        is_never_lost(),
    );
    rows_never_lost_are_all(compared_with(sold, averages), compared_with(sold, all));
    // A sold item without an average is not costly.
    let matched = filter(product(sold, averages), conditions);
    let nulls = Seq::new(2, |i: int| Value::Null);
    let add_nulls = |row: Row| Multiset::singleton(row + nulls);
    let unmatched = for_each_row(anti_join(sold, averages, conditions), add_nulls);
    assert(left_join(sold, averages, conditions, 2) == matched.add(unmatched));
    project_both(matched, unmatched, outputs);
    let of_matched = project(matched, outputs);
    let of_unmatched = project(unmatched, outputs);
    assert forall|row: Row| #[trigger] of_unmatched.count(row) > 0 implies !passes_all(
        is_costly(constants),
        row,
    ) by {
        let with_nulls = find_source_of_projected_row(unmatched, outputs, row);
        let source = find_source_of_created(
            anti_join(sold, averages, conditions),
            add_nulls,
            with_nulls,
        );
        assert(sold.count(source) > 0);
        assert(with_nulls == source + nulls);
        assert(with_nulls[3] == Value::Null);
        assert(row[2] == Value::Null);
        assert(evaluate(is_costly(constants)[0], row) == Value::Null) by {
            reveal_with_fuel(evaluate, 3);
        }
    }
    assert(filter(of_matched.add(of_unmatched), is_costly(constants)) =~= filter(
        of_matched,
        is_costly(constants),
    ));
}

} // verus!
