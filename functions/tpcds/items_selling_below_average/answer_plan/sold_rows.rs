//! The sales on the dates of some months, as the plan joins them: what one sale becomes, that
//! the sales of parts add up, and which sales can be left out.
//!
//! A sale is read as the key of its date, its store, its item and its price. A date is read as
//! its key and its month. A sale on a date becomes its store, its item, its price and the key of
//! the date.

use super::plan_parts::{
    dates_in_months, first_column, in_months, is_sold_on_date, sales_on_dates, sold_columns,
};
use super::row_lists::project_one_row;
use planner::types::Type;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::expression::{CompareType, compare, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// Whether a value is a key, or NULL.
pub open spec fn is_key(value: Value) -> bool {
    value == Value::Null || value is Integer
}

/// Whether a value is a price with two digits after the point, or NULL.
pub open spec fn is_price(value: Value) -> bool {
    value == Value::Null || (value matches Value::Decimal { scale, .. } && scale == 2)
}

/// Whether a row has what is read of a sale.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 4
    &&& is_key(row[0])
    &&& is_key(row[1])
    &&& is_key(row[2])
    &&& is_price(row[3])
}

pub open spec fn are_sale_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_sale_row(row)
}

/// Whether a row has what is read of a date.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_key(row[0])
    &&& is_key(row[1])
}

pub open spec fn are_date_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_date_row(row)
}

/// Whether each of the dates is a key, which can be NULL.
pub open spec fn are_date_keys(dates: Rows) -> bool {
    forall|date: Row| #[trigger] dates.count(date) > 0 ==> date.len() == 1 && is_key(date[0])
}

/// The row of a date with this key.
pub open spec fn key_row(key: int) -> Row {
    seq![Value::Integer(key)]
}

/// Whether a row has the store, the item and the price of a sale, and one more column.
pub open spec fn is_sold_row(row: Row) -> bool {
    &&& row.len() == 4
    &&& is_key(row[0])
    &&& is_key(row[1])
    &&& is_price(row[2])
}

pub open spec fn are_sold_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_sold_row(row)
}

/// What a sale on a date becomes.
pub open spec fn sold_row(sale: Row) -> Row {
    seq![sale[1], sale[2], sale[3], sale[0]]
}

/// The last of the months: the first one, and as many months more as `months_after` says. It is
/// NULL if the first month is.
pub open spec fn last_month_of(first_month: Value, months_after: Value) -> Value {
    calculate(
        first_month,
        ArithmeticOperator::Add,
        months_after,
        NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    )
}

/// Whether a month is one of those from the first to the last. No month is, if one of the two is
/// NULL.
pub open spec fn is_in_months(month: Value, first_month: Value, last_month: Value) -> bool {
    &&& month is Integer
    &&& first_month is Integer
    &&& last_month is Integer
    &&& first_month->Integer_0 <= month->Integer_0 <= last_month->Integer_0
}

/// With one more date, there is one more key if its month is one of the months.
pub proof fn one_more_date(dates: Rows, date: Row, first_month: Value, months_after: Value)
    requires
        is_date_row(date),
        is_key(first_month),
        months_after is Integer,
    ensures
        dates_in_months(dates.insert(date), first_month, months_after) == if is_in_months(
            date[1],
            first_month,
            last_month_of(first_month, months_after),
        ) {
            dates_in_months(dates, first_month, months_after).insert(seq![date[0]])
        } else {
            dates_in_months(dates, first_month, months_after)
        },
{
    reveal_with_fuel(evaluate, 3);
    let conditions = in_months(first_month, months_after);
    assert(evaluate(conditions[0], date) == compare(
        date[1],
        CompareType::GreaterEqual,
        first_month,
    ));
    let last_month = last_month_of(first_month, months_after);
    assert(last_month is Integer || last_month == Value::Null);
    assert(evaluate(conditions[1], date) == compare(date[1], CompareType::LessEqual, last_month));
    assert(passes_all(conditions, date) == is_in_months(date[1], first_month, last_month));
    if is_in_months(date[1], first_month, last_month) {
        assert(filter(dates.insert(date), conditions) =~= filter(dates, conditions).insert(date));
        project_adds_a_row(filter(dates, conditions), first_column(), date);
        assert(evaluate_each(first_column(), date) =~= seq![date[0]]);
    } else {
        assert(filter(dates.insert(date), conditions) =~= filter(dates, conditions));
    }
}

/// No dates have no keys.
pub proof fn no_dates_are_in_months(first_month: Value, months_after: Value)
    ensures
        dates_in_months(Multiset::empty(), first_month, months_after) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    assert(filter(nothing, in_months(first_month, months_after)) =~= nothing);
    project_one_row(seq![], first_column());
}

/// A sale and a date are joined if the sale has the key of the date.
proof fn sale_and_date_are_compared(sale: Row, date: Row)
    requires
        is_sale_row(sale),
        date.len() == 1,
        is_key(date[0]),
    ensures
        passes_all(is_sold_on_date(), sale + date) == (sale[0] is Integer && sale[0] == date[0]),
        evaluate_each(sold_columns(), sale + date) == seq![sale[1], sale[2], sale[3], date[0]],
{
    reveal_with_fuel(evaluate, 2);
    let pair = sale + date;
    let conditions = is_sold_on_date();
    assert(pair[0] == sale[0] && pair[1] == sale[1] && pair[2] == sale[2] && pair[3] == sale[3]
        && pair[4] == date[0]);
    assert(evaluate(conditions[0], pair) == compare(pair[0], CompareType::Equal, pair[4]));
    assert(evaluate_each(sold_columns(), pair) =~= seq![sale[1], sale[2], sale[3], date[0]]);
}

/// Nothing comes of no sales.
pub proof fn no_sales_are_sold(dates: Rows)
    ensures
        sales_on_dates(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    assert(product(nothing, dates) =~= nothing);
    assert(filter(nothing, is_sold_on_date()) =~= nothing);
    project_one_row(seq![], sold_columns());
}

/// More sales add what comes of them.
pub proof fn more_sales_add_theirs(sales: Rows, more: Rows, dates: Rows)
    ensures
        sales_on_dates(sales.add(more), dates) == sales_on_dates(sales, dates).add(
            sales_on_dates(more, dates),
        ),
{
    join_both_left(sales, more, dates, is_sold_on_date());
    project_both(
        join(sales, dates, is_sold_on_date()),
        join(more, dates, is_sold_on_date()),
        sold_columns(),
    );
}

/// What comes of the sales of each item is what comes of all sales.
pub proof fn sales_of_items_add_up<T>(items: Seq<T>, sales_of: spec_fn(T) -> Rows, dates: Rows)
    ensures
        rows_of_items(items, |item: T| sales_on_dates(sales_of(item), dates)) == sales_on_dates(
            rows_of_items(items, sales_of),
            dates,
        ),
    decreases items.len(),
{
    if items.len() == 0 {
        no_sales_are_sold(dates);
    } else {
        sales_of_items_add_up(items.drop_last(), sales_of, dates);
        more_sales_add_theirs(
            rows_of_items(items.drop_last(), sales_of),
            sales_of(items.last()),
            dates,
        );
    }
}

/// What comes of the first rows with one more is what comes of them and of that one.
pub proof fn one_more_sale_is_read(dates: Rows, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
    ensures
        sales_on_dates(rows.take(i + 1).to_multiset(), dates) == sales_on_dates(
            rows.take(i).to_multiset(),
            dates,
        ).add(sales_on_dates(Multiset::singleton(rows[i]), dates)),
{
    let earlier = rows.take(i).to_multiset();
    let only_sale = Multiset::singleton(rows[i]);
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    assert(rows.take(i + 1).to_multiset() =~= earlier.add(only_sale));
    more_sales_add_theirs(earlier, only_sale, dates);
}

/// A sale without a date is left out, like one whose date is none of `dates`.
pub proof fn sale_on_no_date_is_left_out(sale: Row, dates: Rows)
    requires
        is_sale_row(sale),
        are_date_keys(dates),
        sale[0] matches Value::Integer(key) ==> dates.count(key_row(key)) == 0,
    ensures
        sales_on_dates(Multiset::singleton(sale), dates) == Multiset::<Row>::empty(),
{
    let sales = Multiset::singleton(sale);
    let conditions = is_sold_on_date();
    assert(!have_a_match(sales, dates, conditions)) by {
        assert forall|row: Row, date: Row|
            #![trigger sales.count(row), dates.count(date)]
            sales.count(row) > 0 && dates.count(date) > 0 implies !passes_all(
            conditions,
            row + date,
        ) by {
            assert(row == sale);
            sale_and_date_are_compared(sale, date);
            if sale[0] is Integer && sale[0] == date[0] {
                assert(date =~= key_row(sale[0]->Integer_0));
            }
        }
    }
    nothing_matches(sales, dates, conditions);
    project_one_row(seq![], sold_columns());
}

/// A sale on the only date with its key gives one row.
pub proof fn sale_on_one_date_is_sold(sale: Row, dates: Rows)
    requires
        is_sale_row(sale),
        are_date_keys(dates),
        sale[0] is Integer,
        dates.count(key_row(sale[0]->Integer_0)) == 1,
    ensures
        sales_on_dates(Multiset::singleton(sale), dates) == Multiset::singleton(sold_row(sale)),
{
    let date = key_row(sale[0]->Integer_0);
    let sales = Multiset::singleton(sale);
    let others = dates.remove(date);
    let one = Multiset::singleton(date);
    let conditions = is_sold_on_date();
    assert(dates =~= others.add(one));
    assert(!have_a_match(sales, others, conditions)) by {
        assert forall|row: Row, other: Row|
            #![trigger sales.count(row), others.count(other)]
            sales.count(row) > 0 && others.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(row == sale);
            assert(dates.count(other) > 0);
            sale_and_date_are_compared(sale, other);
            if sale[0] == other[0] {
                assert(other =~= date);
            }
        }
    }
    nothing_matches(sales, others, conditions);
    join_both_right(sales, others, one, conditions);
    join_two_rows(sale, date, conditions);
    sale_and_date_are_compared(sale, date);
    let pair = Multiset::singleton(sale + date);
    assert(join(sales, dates, conditions) =~= pair);
    project_one_row(sale + date, sold_columns());
    assert(sold_row(sale) =~= seq![sale[1], sale[2], sale[3], date[0]]);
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
pub proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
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

/// What comes of sales and dates has a store, an item and a price.
pub proof fn sold_rows_have_keys(sales: Rows, dates: Rows)
    requires
        are_sale_rows(sales),
        are_date_keys(dates),
    ensures
        are_sold_rows(sales_on_dates(sales, dates)),
{
    let joined = filter(product(sales, dates), is_sold_on_date());
    assert forall|row: Row| #[trigger] sales_on_dates(sales, dates).count(row) > 0 implies is_sold_row(
        row,
    ) by {
        projected_row_has_a_source(joined, sold_columns(), row);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sold_columns(), pair) == row;
        assert(product(sales, dates).count(pair) > 0);
        let (sale, date) = find_rows_of_pair(sales, dates, pair);
        sale_and_date_are_compared(sale, date);
    }
}

/// Whether a sale was on one of the dates.
pub open spec fn is_on_one_of(dates: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| sale[0] is Integer && dates.count(key_row(sale[0]->Integer_0)) > 0
}

/// Sales on none of the dates can be left out.
pub proof fn sales_on_other_dates_do_not_matter(read: Rows, all: Rows, dates: Rows)
    requires
        are_sale_rows(all),
        are_date_keys(dates),
        read.subset_of(all),
        all.filter(is_on_one_of(dates)).subset_of(read),
    ensures
        sales_on_dates(read, dates) == sales_on_dates(all, dates),
{
    let others = all.sub(read);
    let conditions = is_sold_on_date();
    assert(all =~= read.add(others));
    more_sales_add_theirs(read, others, dates);
    assert(!have_a_match(others, dates, conditions)) by {
        assert forall|sale: Row, date: Row|
            #![trigger others.count(sale), dates.count(date)]
            others.count(sale) > 0 && dates.count(date) > 0 implies !passes_all(
            conditions,
            sale + date,
        ) by {
            assert(all.count(sale) > 0);
            sale_and_date_are_compared(sale, date);
            if sale[0] is Integer && sale[0] == date[0] {
                assert(date =~= key_row(sale[0]->Integer_0));
                assert(is_on_one_of(dates)(sale));
                assert(all.filter(is_on_one_of(dates)).count(sale) == all.count(sale));
            }
        }
    }
    nothing_matches(others, dates, conditions);
    project_one_row(seq![], sold_columns());
    let found = sales_on_dates(read, dates);
    assert(found.add(Multiset::empty()) =~= found);
}

} // verus!
