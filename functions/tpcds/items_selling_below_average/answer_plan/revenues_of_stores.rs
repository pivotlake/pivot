//! The plan for some of the stores: the same steps, over the sales of those stores alone. The
//! revenues and their averages are both of one store, so they are the same as when all sales are
//! read, and the rows that are missing in the end are the rows of the other stores.

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, joined_have,
    joined_have_of_second, projected_are_wide, projected_have,
};
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_by_column::{aggregated_lose, is_lost_at, joined_lose, projected_lose};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    are_equal, averages, by_store, by_store_and_item, is_item_of_revenue, is_low, is_sold_on_date,
    is_store_of_revenue, item_columns, item_revenue_and_store, item_with_revenue, low_revenues_of,
    revenue_sums, revenues, revenues_of_items, sales_on_dates, shown_columns, sold_columns,
    store_and_average, store_and_revenue, store_with_revenue, sum_and_count, sum_of_prices,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a number and for NULL.
pub open spec fn is_number_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Integer
}

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// What the plan reads whatever the stores are: all items, the columns of the sales, the keys of
/// the dates in the months, and the part of the average that a low revenue is at most.
pub ghost struct Read {
    pub items: Rows,
    pub sales: Rows,
    pub dates: Rows,
    pub factor: Value,
}

/// The sales in one of `stores` on one of the dates.
pub open spec fn sales_of_stores(read: Read, stores: Rows) -> Rows {
    rows_with_keys(
        read.sales,
        seq![stores, read.dates],
        seq![0usize, 0usize],
        seq![1usize, 0usize],
    )
}

/// The same sales, as the plan joins them with their dates.
pub open spec fn sold_in_stores(read: Read, stores: Rows) -> Rows {
    sales_on_dates(sales_of_stores(read, stores), read.dates)
}

/// The low revenues with the name of their store, which is one of `stores`.
pub open spec fn low_with_store(stores: Rows, low: Rows) -> Rows {
    project(filter(product(stores, low), is_store_of_revenue()), store_with_revenue())
}

/// The rows to sort of the low revenues of `stores`.
pub open spec fn shown_of_low(items: Rows, stores: Rows, low: Rows) -> Rows {
    project(revenues_of_items(items, low_with_store(stores, low)), shown_columns())
}

/// The rows to sort if only `stores` are looked at.
pub open spec fn shown_of_stores(read: Read, stores: Rows) -> Rows {
    let sold = sold_in_stores(read, stores);
    shown_of_low(read.items, stores, low_revenues_of(sold, sold, read.factor))
}

/// The rows to sort of the plan, which reads all sales on the dates.
pub open spec fn shown_of_plan(read: Read, stores: Rows) -> Rows {
    let sold = sales_on_dates(read.sales, read.dates);
    shown_of_low(read.items, stores, low_revenues_of(sold, sold, read.factor))
}

/// What the tables say about the values that are read.
pub open spec fn has_values_of_tables(read: Read, stores: Rows) -> bool {
    &&& all_are_wide(read.sales, 4)
    &&& all_have(read.sales, 1, is_number_or_null())
    &&& all_have(read.sales, 2, is_number_or_null())
    &&& all_are_wide(read.dates, 1)
    &&& all_have(project(read.items, item_columns()), 1, is_text_or_null())
    &&& all_are_wide(stores, 2)
    &&& all_have(stores, 0, is_number_or_null())
    &&& all_have(stores, 1, is_text_or_null())
}

/// Whether a value is the key of one of `stores`.
pub open spec fn is_key_of(stores: Rows) -> spec_fn(Value) -> bool {
    |value: Value| value is Integer && is_equal_to_a_key(value, stores, 0)
}

/// The first condition of a join says that two columns are equal.
proof fn first_columns_are_equal(conditions: Seq<Expression>, left: int, right: int, pair: Row)
    requires
        conditions.len() > 0,
        conditions[0] == are_equal(left, right),
        passes_all(conditions, pair),
    ensures
        compare(pair[left], CompareType::Equal, pair[right]) == Value::Boolean(true),
{
    assert(evaluate(conditions[0], pair) == Value::Boolean(true));
    reveal_with_fuel(evaluate, 2);
}

/// Equal numbers are the same value, and not NULL.
proof fn equal_numbers_are_the_same(value: Value, other: Value)
    requires
        is_number_or_null()(value),
        is_number_or_null()(other),
        compare(value, CompareType::Equal, other) == Value::Boolean(true),
    ensures
        value == other,
        value is Integer,
{
}

/// The scan leaves out sales of other stores, and else only sales that are on no date.
proof fn sold_loses_other_stores(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
    ensures
        has_all_but(
            sold_in_stores(read, stores),
            sales_on_dates(read.sales, read.dates),
            is_lost_at(0, is_key_of(stores)),
        ),
        all_have(sold_in_stores(read, stores), 0, is_key_of(stores)),
{
    let key_rows = seq![stores, read.dates];
    let key_columns = seq![0usize, 0usize];
    let filter_columns = seq![1usize, 0usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let kept = sales_of_stores(read, stores);
    let is_kept = is_key_of(stores);
    assert(key_rows[0] == stores && key_rows[1] == read.dates);
    assert(has_all_but(kept, read.sales, is_lost)) by {
        assert forall|row: Row| #[trigger] kept.count(row) <= read.sales.count(row) by {}
        assert forall|row: Row| #[trigger]
            read.sales.count(row) > kept.count(row) implies is_lost(row) by {}
    }
    assert(has_all_but(read.dates, read.dates, is_never_lost()));
    assert forall|row: Row, other: Row|
        #![trigger read.sales.count(row), read.dates.count(other)]
        read.sales.count(row) > 0 && read.dates.count(other) > 0 && (is_lost(row)
            || is_never_lost()(other)) && passes_all(
            is_sold_on_date(),
            row + other,
        ) implies is_lost_at(0, is_kept)(evaluate_each(sold_columns(), row + other)) by {
        let pair = row + other;
        first_columns_are_equal(is_sold_on_date(), 0, 4, pair);
        assert(pair[0] == row[0] && pair[4] == other[0] && pair[1] == row[1]);
        equal_values_have_a_key(read.dates, 0, other, row[0]);
        assert(evaluate_each(sold_columns(), pair)[0] == evaluate(sold_columns()[0], pair));
        let filter = choose|filter: int|
            0 <= filter < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[filter] as int],
                #[trigger] key_rows[filter],
                key_columns[filter] as int,
            );
        assert(filter == 0 || filter == 1);
    }
    joined_lose(
        (kept, read.sales, is_lost),
        (read.dates, read.dates, is_never_lost()),
        is_sold_on_date(),
        sold_columns(),
        is_lost_at(0, is_kept),
    );
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 1 < row.len() && is_kept(
        row[1],
    ) by {
        assert(read.sales.count(row) > 0);
        assert(!is_lost(row));
        assert(is_equal_to_a_key(
            row[filter_columns[0] as int],
            key_rows[0],
            key_columns[0] as int,
        ));
        let store = choose|store: Row| #[trigger]
            stores.count(store) > 0 && super::page_key_chains::are_equal(store[0], row[1]);
        assert(is_number_or_null()(store[0]) && is_number_or_null()(row[1]));
    }
    joined_have(kept, read.dates, is_sold_on_date(), 1, is_kept);
    projected_have(
        filter(product(kept, read.dates), is_sold_on_date()),
        sold_columns(),
        1,
        0,
        is_kept,
    );
}

/// The stores and the items of the sales are numbers, and so are those of the revenues and of
/// the averages.
proof fn revenues_have_numbers(sales: Rows, dates: Rows)
    requires
        all_have(sales, 1, is_number_or_null()),
        all_have(sales, 2, is_number_or_null()),
    ensures
        ({
            let sold = sales_on_dates(sales, dates);
            &&& all_have(revenues(sold), 0, is_number_or_null())
            &&& all_have(revenues(sold), 1, is_number_or_null())
            &&& all_are_wide(revenues(sold), 3)
            &&& all_have(averages(sold), 0, is_number_or_null())
            &&& all_are_wide(averages(sold), 2)
        }),
{
    let is_good = is_number_or_null();
    let sold = sales_on_dates(sales, dates);
    let pairs = filter(product(sales, dates), is_sold_on_date());
    joined_have(sales, dates, is_sold_on_date(), 1, is_good);
    joined_have(sales, dates, is_sold_on_date(), 2, is_good);
    projected_have(pairs, sold_columns(), 1, 0, is_good);
    projected_have(pairs, sold_columns(), 2, 1, is_good);
    aggregated_have(sold, by_store_and_item(), sum_of_prices(), 0, 0, is_good);
    aggregated_have(sold, by_store_and_item(), sum_of_prices(), 1, 1, is_good);
    aggregated_are_wide(sold, by_store_and_item(), sum_of_prices());
    let of_stores = project(revenues(sold), store_and_revenue());
    projected_have(revenues(sold), store_and_revenue(), 0, 0, is_good);
    aggregated_have(of_stores, by_store(), sum_and_count(), 0, 0, is_good);
    projected_have(revenue_sums(sold), store_and_average(), 0, 0, is_good);
    projected_are_wide(revenue_sums(sold), store_and_average());
}

/// The low revenues that are missing are of other stores.
proof fn low_revenues_lose_other_stores(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
    ensures
        ({
            let sold = sold_in_stores(read, stores);
            let all_sold = sales_on_dates(read.sales, read.dates);
            has_all_but(
                low_revenues_of(sold, sold, read.factor),
                low_revenues_of(all_sold, all_sold, read.factor),
                is_lost_at(2, is_key_of(stores)),
            )
        }),
{
    let is_kept = is_key_of(stores);
    let sold = sold_in_stores(read, stores);
    let all_sold = sales_on_dates(read.sales, read.dates);
    let (kept, all) = (revenues(sold), revenues(all_sold));
    let (kept_averages, all_averages) = (averages(sold), averages(all_sold));
    let is_lost = is_lost_at(0, is_kept);
    sold_loses_other_stores(read, stores);
    revenues_have_numbers(read.sales, read.dates);
    aggregated_lose(sold, all_sold, by_store_and_item(), sum_of_prices(), 0, 0, is_kept);
    aggregated_have(sold, by_store_and_item(), sum_of_prices(), 0, 0, is_kept);
    projected_lose(kept, all, store_and_revenue(), 0, 0, is_kept);
    projected_have(kept, store_and_revenue(), 0, 0, is_kept);
    aggregated_lose(
        project(kept, store_and_revenue()),
        project(all, store_and_revenue()),
        by_store(),
        sum_and_count(),
        0,
        0,
        is_kept,
    );
    projected_lose(
        revenue_sums(sold),
        revenue_sums(all_sold),
        store_and_average(),
        0,
        0,
        is_kept,
    );
    let conditions = is_low(read.factor);
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), all_averages.count(other)]
        all.count(row) > 0 && all_averages.count(other) > 0 && (is_lost(row) || is_lost(other))
            && passes_all(conditions, row + other) implies is_lost_at(2, is_kept)(
        evaluate_each(item_revenue_and_store(), row + other),
    ) by {
        let pair = row + other;
        first_columns_are_equal(conditions, 0, 3, pair);
        assert(pair[0] == row[0] && pair[3] == other[0]);
        equal_numbers_are_the_same(row[0], other[0]);
        assert(evaluate_each(item_revenue_and_store(), pair)[2] == evaluate(
            item_revenue_and_store()[2],
            pair,
        ));
    }
    joined_lose(
        (kept, all, is_lost),
        (kept_averages, all_averages, is_lost),
        conditions,
        item_revenue_and_store(),
        is_lost_at(2, is_kept),
    );
}

/// The items and the stores of the low revenues are numbers.
proof fn low_revenues_have_numbers(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
    ensures
        ({
            let sold = sales_on_dates(read.sales, read.dates);
            let low = low_revenues_of(sold, sold, read.factor);
            &&& all_have(low, 0, is_number_or_null())
            &&& all_have(low, 2, is_number_or_null())
        }),
{
    let is_good = is_number_or_null();
    let sold = sales_on_dates(read.sales, read.dates);
    let conditions = is_low(read.factor);
    let pairs = filter(product(revenues(sold), averages(sold)), conditions);
    revenues_have_numbers(read.sales, read.dates);
    joined_have(revenues(sold), averages(sold), conditions, 1, is_good);
    joined_have_of_second(revenues(sold), averages(sold), conditions, 3, 0, is_good);
    projected_have(pairs, item_revenue_and_store(), 1, 0, is_good);
    projected_have(pairs, item_revenue_and_store(), 3, 2, is_good);
}

/// The first column of the rows to sort is the name of a store that was looked at.
pub proof fn shown_have_names(
    items: Rows,
    stores: Rows,
    low: Rows,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(stores, 1, is_good),
    ensures
        all_have(shown_of_low(items, stores, low), 0, is_good),
{
    let of_stores = low_with_store(stores, low);
    joined_have(stores, low, is_store_of_revenue(), 1, is_good);
    projected_have(
        filter(product(stores, low), is_store_of_revenue()),
        store_with_revenue(),
        1,
        1,
        is_good,
    );
    let read_items = project(items, item_columns());
    projected_are_wide(items, item_columns());
    joined_have_of_second(read_items, of_stores, is_item_of_revenue(), 5, 1, is_good);
    projected_have(
        filter(product(read_items, of_stores), is_item_of_revenue()),
        item_with_revenue(),
        6,
        5,
        is_good,
    );
    projected_have(revenues_of_items(items, of_stores), shown_columns(), 5, 0, is_good);
}

/// The columns that the rows of the plan are sorted by are texts and numbers.
pub proof fn shown_of_plan_have_values_to_sort(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
    ensures
        all_have(shown_of_plan(read, stores), 0, is_text_or_null()),
        all_have(shown_of_plan(read, stores), 1, is_text_or_null()),
        all_have(shown_of_plan(read, stores), 6, is_number_or_null()),
        all_have(shown_of_plan(read, stores), 7, is_number_or_null()),
{
    let is_good = is_number_or_null();
    let sold = sales_on_dates(read.sales, read.dates);
    let low = low_revenues_of(sold, sold, read.factor);
    let of_stores = low_with_store(stores, low);
    let store_pairs = filter(product(stores, low), is_store_of_revenue());
    let read_items = project(read.items, item_columns());
    let item_pairs = filter(product(read_items, of_stores), is_item_of_revenue());
    let of_items = revenues_of_items(read.items, of_stores);
    shown_have_names(read.items, stores, low, is_text_or_null());
    low_revenues_have_numbers(read, stores);
    projected_are_wide(read.items, item_columns());

    // The store.
    joined_have(stores, low, is_store_of_revenue(), 0, is_good);
    projected_have(store_pairs, store_with_revenue(), 0, 0, is_good);
    joined_have_of_second(read_items, of_stores, is_item_of_revenue(), 5, 0, is_good);
    projected_have(item_pairs, item_with_revenue(), 5, 4, is_good);
    projected_have(of_items, shown_columns(), 4, 6, is_good);

    // The item.
    joined_have_of_second(stores, low, is_store_of_revenue(), 2, 0, is_good);
    projected_have(store_pairs, store_with_revenue(), 2, 2, is_good);
    joined_have_of_second(read_items, of_stores, is_item_of_revenue(), 5, 2, is_good);
    projected_have(item_pairs, item_with_revenue(), 7, 6, is_good);
    projected_have(of_items, shown_columns(), 6, 7, is_good);

    // The description.
    joined_have(read_items, of_stores, is_item_of_revenue(), 1, is_text_or_null());
    projected_have(item_pairs, item_with_revenue(), 1, 0, is_text_or_null());
    projected_have(of_items, shown_columns(), 0, 1, is_text_or_null());
}

/// If `stores` are all stores but for some with a name that is not kept, their low revenues are
/// those of the plan but for some of stores with such a name.
proof fn low_with_store_lose_other_stores(
    stores: Rows,
    all_stores: Rows,
    (low, all_low): (Rows, Rows),
    is_kept: spec_fn(Value) -> bool,
)
    requires
        all_are_wide(all_stores, 2),
        all_have(all_stores, 0, is_number_or_null()),
        all_have(all_low, 2, is_number_or_null()),
        has_all_but(stores, all_stores, is_lost_at(1, is_kept)),
        has_all_but(low, all_low, is_lost_at(2, is_key_of(stores))),
    ensures
        has_all_but(
            low_with_store(stores, low),
            low_with_store(all_stores, all_low),
            is_lost_at(1, is_kept),
        ),
{
    let conditions = is_store_of_revenue();
    let is_lost = is_lost_at(1, is_kept);
    let is_low_lost = is_lost_at(2, is_key_of(stores));
    assert forall|row: Row, other: Row|
        #![trigger all_stores.count(row), all_low.count(other)]
        all_stores.count(row) > 0 && all_low.count(other) > 0 && (is_lost(row) || is_low_lost(
            other,
        )) && passes_all(conditions, row + other) implies is_lost(
        evaluate_each(store_with_revenue(), row + other),
    ) by {
        let pair = row + other;
        assert(evaluate_each(store_with_revenue(), pair)[1] == evaluate(
            store_with_revenue()[1],
            pair,
        ));
        assert(pair[1] == row[1]);
        if !is_lost(row) {
            first_columns_are_equal(conditions, 0, 4, pair);
            assert(pair[0] == row[0] && pair[4] == other[2]);
            equal_numbers_are_the_same(row[0], other[2]);
            assert(stores.count(row) > 0);
            equal_values_have_a_key(stores, 0, row, other[2]);
        }
    }
    joined_lose(
        (stores, all_stores, is_lost),
        (low, all_low, is_low_lost),
        conditions,
        store_with_revenue(),
        is_lost,
    );
}

/// The rows to sort of fewer low revenues are missing rows of the same stores only.
proof fn shown_of_items_lose_other_stores(
    items: Rows,
    of_stores: Rows,
    of_all_stores: Rows,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        all_are_wide(of_all_stores, 4),
        has_all_but(of_stores, of_all_stores, is_lost_at(1, is_kept)),
    ensures
        has_all_but(
            project(revenues_of_items(items, of_stores), shown_columns()),
            project(revenues_of_items(items, of_all_stores), shown_columns()),
            is_lost_at(0, is_kept),
        ),
{
    let is_lost = is_lost_at(1, is_kept);
    let read_items = project(items, item_columns());
    projected_are_wide(items, item_columns());
    assert(has_all_but(read_items, read_items, is_never_lost()));
    assert forall|row: Row, other: Row|
        #![trigger read_items.count(row), of_all_stores.count(other)]
        read_items.count(row) > 0 && of_all_stores.count(other) > 0 && (is_never_lost()(row)
            || is_lost(other)) && passes_all(is_item_of_revenue(), row + other) implies is_lost_at(
        5,
        is_kept,
    )(evaluate_each(item_with_revenue(), row + other)) by {
        let pair = row + other;
        assert(pair[6] == other[1]);
        assert(evaluate_each(item_with_revenue(), pair)[5] == evaluate(
            item_with_revenue()[5],
            pair,
        ));
    }
    joined_lose(
        (read_items, read_items, is_never_lost()),
        (of_stores, of_all_stores, is_lost),
        is_item_of_revenue(),
        item_with_revenue(),
        is_lost_at(5, is_kept),
    );
    projected_lose(
        revenues_of_items(items, of_stores),
        revenues_of_items(items, of_all_stores),
        shown_columns(),
        5,
        0,
        is_kept,
    );
}

/// If `stores` are all stores but for some with a name that is not kept, the rows to sort of
/// `stores` are all rows of the plan but for some with such a name.
pub proof fn shown_lose_other_stores(
    read: Read,
    stores: Rows,
    all_stores: Rows,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_values_of_tables(read, all_stores),
        has_all_but(stores, all_stores, is_lost_at(1, is_kept)),
    ensures
        has_all_but(
            shown_of_stores(read, stores),
            shown_of_plan(read, all_stores),
            is_lost_at(0, is_kept),
        ),
{
    let sold = sold_in_stores(read, stores);
    let all_sold = sales_on_dates(read.sales, read.dates);
    let low = low_revenues_of(sold, sold, read.factor);
    let all_low = low_revenues_of(all_sold, all_sold, read.factor);
    assert(has_values_of_tables(read, stores)) by {
        assert forall|row: Row| #[trigger] stores.count(row) > 0 implies all_stores.count(row)
            > 0 by {
            assert(stores.count(row) <= all_stores.count(row));
        }
    }
    low_revenues_lose_other_stores(read, stores);
    low_revenues_have_numbers(read, all_stores);
    low_with_store_lose_other_stores(stores, all_stores, (low, all_low), is_kept);
    projected_are_wide(
        filter(product(all_stores, all_low), is_store_of_revenue()),
        store_with_revenue(),
    );
    shown_of_items_lose_other_stores(
        read.items,
        low_with_store(stores, low),
        low_with_store(all_stores, all_low),
        is_kept,
    );
}

/// Without stores there is nothing to sort.
pub proof fn no_store_shows_nothing(read: Read)
    ensures
        shown_of_stores(read, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let none = Multiset::<Row>::empty();
    let sold = sold_in_stores(read, none);
    let low = low_revenues_of(sold, sold, read.factor);
    assert(product(none, low) == none);
    assert(filter(none, is_store_of_revenue()) =~= none);
    assert(project(none, store_with_revenue()) == none);
    sql_semantics::facts::joined_rows::product_with_nothing(project(read.items, item_columns()));
    assert(filter(none, is_item_of_revenue()) =~= none);
    assert(project(none, item_with_revenue()) == none);
    assert(project(none, shown_columns()) == none);
}

} // verus!
