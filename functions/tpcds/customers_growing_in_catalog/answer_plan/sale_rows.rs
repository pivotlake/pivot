//! The sales of one kind, each with the year of its date: the key of the customer, the list
//! price, the wholesale cost, the discount, the sales price, and the year. The plan has the sales
//! of every year, of which only those of the two years of the query matter. This has what
//! depends on the columns of a sale.
//!
//! A sale is read as the key of its customer, the key of its date and the four amounts. A date
//! is read as its key and its year.

use super::conditions::{
    column_is_compared_with_constant, column_is_compared_with_next_year, columns_are_compared,
    equals, is_true, next_year, operands_are_evaluated, or_of_conditions, year_after,
};
use super::date_bounds::is_on_one_of;
use super::row_facts::find_rows_of_pair;
use super::half_amounts::is_money;
use super::year_totals::{are_other_sales, are_sales, is_sale};
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_two_rows, nothing_matches, product_with_nothing,
};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, compare, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

pub open spec fn sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// Whether the row has the key and the year of a date, each of which can be NULL.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
}

/// Whether a column of the row has an amount of money or NULL.
pub open spec fn has_amount(row: Row, column: int) -> bool {
    is_null_or_value(row, column, Type::Decimal { precision: 7, scale: 2 })
}

/// Whether the row has the customer, the date and the four amounts of a sale, each of which can
/// be NULL.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 6
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& has_amount(row, 2)
    &&& has_amount(row, 3)
    &&& has_amount(row, 4)
    &&& has_amount(row, 5)
}

pub open spec fn are_date_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_date_row(row)
}

pub open spec fn are_sale_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_sale_row(row)
}

/// `d_year IN (first_year, first_year + step)`, on a date.
pub open spec fn in_years(first_year: Value, step: Value) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                equals(Expression::Column(1), Expression::Constant(first_year)),
                equals(Expression::Column(1), next_year(first_year, step)),
            ],
        ),
    ]
}

/// The dates of the two years.
pub open spec fn dates_in_years(dates: Rows, first_year: Value, step: Value) -> Rows {
    filter(dates, in_years(first_year, step))
}

/// The dates of the two years are dates.
pub proof fn dates_in_years_are_date_rows(dates: Rows, first_year: Value, step: Value)
    requires
        are_date_rows(dates),
    ensures
        are_date_rows(dates_in_years(dates, first_year, step)),
{
    let kept = dates_in_years(dates, first_year, step);
    assert forall|date: Row| #[trigger] kept.count(date) > 0 implies is_date_row(date) by {
        assert(dates.count(date) > 0);
    }
}

/// `ss_sold_date_sk = d_date_sk`, on a sale followed by a date.
pub open spec fn has_same_date() -> Seq<Expression> {
    seq![equals(Expression::Column(1), Expression::Column(6))]
}

/// The customer, the four amounts and the year of a sale followed by a date.
pub open spec fn sale_in_year_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

/// Each sale on one of `dates`, with the year of that date.
pub open spec fn sales_in_years(sales: Rows, dates: Rows) -> Rows {
    project(join(sales, dates, has_same_date()), sale_in_year_columns())
}

/// What a sale on a date becomes.
pub open spec fn sale_in_year(sale: Row, date: Row) -> Row {
    seq![sale[0], sale[2], sale[3], sale[4], sale[5], date[1]]
}

/// A date is of one of the two years if its year is one of them, which are not NULL then.
pub proof fn date_is_in_years(date: Row, first_year: Value, step: Value)
    requires
        is_date_row(date),
        first_year == Value::Null || first_year is Integer,
        step is Integer,
    ensures
        passes_all(in_years(first_year, step), date) == (date[1] != Value::Null && first_year
            != Value::Null && (date[1] == first_year || date[1] == year_after(first_year, step))),
        first_year is Integer ==> year_after(first_year, step) is Integer,
{
    let operands = seq![
        equals(Expression::Column(1), Expression::Constant(first_year)),
        equals(Expression::Column(1), next_year(first_year, step)),
    ];
    let values = evaluate_operands(operands, date);
    operands_are_evaluated(operands, date);
    column_is_compared_with_constant(1, CompareType::Equal, first_year, date);
    column_is_compared_with_next_year(1, first_year, step, date);
    assert(values[0] == compare(date[1], CompareType::Equal, first_year));
    assert(values[1] == compare(date[1], CompareType::Equal, year_after(first_year, step)));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1);
        }
    }
    or_of_conditions(values);
    assert(in_years(first_year, step)[0] == Expression::Or(operands));
    assert(passes_all(in_years(first_year, step), date) == is_true(or(values)));
    let holds = date[1] != Value::Null && first_year != Value::Null && (date[1] == first_year
        || date[1] == year_after(first_year, step));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1);
    }
}

/// A sale and a date are joined if the sale has the key of the date, and what is read of the two
/// is a sale with its year.
pub proof fn same_date_is_the_same_key(sale: Row, date: Row)
    requires
        is_sale_row(sale),
        is_date_row(date),
    ensures
        passes_all(has_same_date(), sale + date) == (sale[1] != Value::Null && sale[1] == date[0]),
        evaluate_each(sale_in_year_columns(), sale + date) == sale_in_year(sale, date),
        is_sale(sale_in_year(sale, date)),
{
    let pair = sale + date;
    assert(pair[0] == sale[0] && pair[1] == sale[1] && pair[2] == sale[2] && pair[3] == sale[3]
        && pair[4] == sale[4] && pair[5] == sale[5] && pair[6] == date[0] && pair[7] == date[1]);
    columns_are_compared(1, 6, pair);
    assert(has_same_date()[0] == equals(Expression::Column(1), Expression::Column(6)));
    assert(evaluate_each(sale_in_year_columns(), pair) =~= sale_in_year(sale, date));
    assert(is_money(sale[2]) && is_money(sale[3]) && is_money(sale[4]) && is_money(sale[5]));
}

/// What is read of a sale and a date is a sale with its year.
pub proof fn sales_with_dates_are_sales(sale: Row, date: Row)
    requires
        is_sale_row(sale),
        is_date_row(date),
    ensures
        is_sale(sale_in_year(sale, date)),
{
    same_date_is_the_same_key(sale, date);
}

/// Nothing comes of no sales.
pub proof fn no_sales_are_in_no_years(dates: Rows)
    ensures
        sales_in_years(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    assert(product(nothing, dates) =~= nothing);
    assert(join(nothing, dates, has_same_date()) =~= nothing);
    assert(project(nothing, sale_in_year_columns()) =~= nothing);
}

/// More sales add what comes of them.
pub proof fn more_sales_add_theirs(sales: Rows, more: Rows, dates: Rows)
    ensures
        sales_in_years(sales.add(more), dates) == sales_in_years(sales, dates).add(
            sales_in_years(more, dates),
        ),
{
    join_both_left(sales, more, dates, has_same_date());
    project_both(
        join(sales, dates, has_same_date()),
        join(more, dates, has_same_date()),
        sale_in_year_columns(),
    );
}

/// What comes of the sales of each item is what comes of all sales.
pub proof fn sales_of_items_add_up<T>(items: Seq<T>, sales_of: spec_fn(T) -> Rows, dates: Rows)
    ensures
        rows_of_items(items, |item: T| sales_in_years(sales_of(item), dates)) == sales_in_years(
            rows_of_items(items, sales_of),
            dates,
        ),
    decreases items.len(),
{
    if items.len() == 0 {
        no_sales_are_in_no_years(dates);
    } else {
        sales_of_items_add_up(items.drop_last(), sales_of, dates);
        more_sales_add_theirs(
            rows_of_items(items.drop_last(), sales_of),
            sales_of(items.last()),
            dates,
        );
    }
}

/// A sale without a date is left out, like one whose date none of `dates` has.
pub proof fn sale_without_date_is_left_out(sale: Row, dates: Rows)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        sale[1] == Value::Null || forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> date[0] != sale[1],
    ensures
        sales_in_years(Multiset::singleton(sale), dates) == Multiset::<Row>::empty(),
{
    let sales = Multiset::singleton(sale);
    let nothing = Multiset::<Row>::empty();
    assert(!have_a_match(sales, dates, has_same_date())) by {
        assert forall|row: Row, date: Row|
            #![trigger sales.count(row), dates.count(date)]
            sales.count(row) > 0 && dates.count(date) > 0 implies !passes_all(
            has_same_date(),
            row + date,
        ) by {
            assert(row == sale);
            same_date_is_the_same_key(sale, date);
        }
    }
    nothing_matches(sales, dates, has_same_date());
    assert(project(nothing, sale_in_year_columns()) =~= nothing);
}

/// Whether `date` is the only one of `dates` with the key `key`, which is not NULL.
pub open spec fn is_only_date_with(dates: Rows, date: Row, key: Value) -> bool {
    &&& key != Value::Null
    &&& dates.count(date) == 1
    &&& date[0] == key
    &&& forall|other: Row| #[trigger] dates.count(other) > 0 && other[0] == key ==> other == date
}

/// A sale on the only date with its key gives one row.
pub proof fn sale_is_on_its_date(sale: Row, dates: Rows, date: Row)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        is_only_date_with(dates, date, sale[1]),
    ensures
        sales_in_years(Multiset::singleton(sale), dates) == Multiset::singleton(
            sale_in_year(sale, date),
        ),
{
    let sales = Multiset::singleton(sale);
    let others = dates.remove(date);
    let one = Multiset::singleton(date);
    let nothing = Multiset::<Row>::empty();
    let conditions = has_same_date();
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
            same_date_is_the_same_key(sale, other);
        }
    }
    nothing_matches(sales, others, conditions);
    sql_semantics::facts::joined_rows::join_both_right(sales, others, one, conditions);
    join_two_rows(sale, date, conditions);
    same_date_is_the_same_key(sale, date);
    let pair = Multiset::singleton(sale + date);
    assert(join(sales, dates, conditions) =~= pair);
    project_adds_a_row(nothing, sale_in_year_columns(), sale + date);
    assert(nothing.insert(sale + date) =~= pair);
    assert(project(nothing, sale_in_year_columns()) =~= nothing);
    assert(sales_in_years(sales, dates) =~= Multiset::singleton(sale_in_year(sale, date)));
}

/// Whether each of `dates` is of one of two years.
pub open spec fn are_dates_of_years(dates: Rows, first_year: Value, second_year: Value) -> bool {
    &&& forall|date: Row| #[trigger]
        dates.count(date) > 0 ==> {
            &&& is_date_row(date)
            &&& date[1] is Integer
            &&& date[1] == first_year || date[1] == second_year
        }
    &&& first_year == Value::Null ==> dates.len() == 0
}

/// The dates of the two years are of those years, and there are none if the first year is NULL.
pub proof fn dates_in_years_are_known(dates: Rows, first_year: Value, step: Value)
    requires
        are_date_rows(dates),
        first_year == Value::Null || first_year is Integer,
        step is Integer,
    ensures
        are_dates_of_years(
            dates_in_years(dates, first_year, step),
            first_year,
            year_after(first_year, step),
        ),
{
    let kept = dates_in_years(dates, first_year, step);
    assert forall|date: Row| #[trigger] kept.count(date) > 0 implies {
        &&& is_date_row(date)
        &&& date[1] is Integer
        &&& date[1] == first_year || date[1] == year_after(first_year, step)
    } by {
        assert(dates.count(date) > 0);
        date_is_in_years(date, first_year, step);
    }
    if first_year == Value::Null {
        assert forall|date: Row| kept.count(date) == 0 by {
            if dates.count(date) > 0 {
                date_is_in_years(date, first_year, step);
            }
        }
        assert(kept =~= Multiset::<Row>::empty());
    }
}

/// What comes of sales and dates of two years are sales in those years.
pub proof fn sales_in_years_are_sales(
    sales: Rows,
    dates: Rows,
    first_year: Value,
    second_year: Value,
)
    requires
        are_sale_rows(sales),
        are_dates_of_years(dates, first_year, second_year),
        first_year == second_year ==> first_year == Value::Null,
    ensures
        are_sales(sales_in_years(sales, dates), first_year, second_year),
{
    let nothing = Multiset::<Row>::empty();
    let found = sales_in_years(sales, dates);
    let joined = join(sales, dates, has_same_date());
    assert forall|row: Row| #[trigger] found.count(row) > 0 implies {
        &&& is_sale(row)
        &&& row[5] is Integer
        &&& row[5] == first_year || row[5] == second_year
    } by {
        projected_row_has_a_source(joined, sale_in_year_columns(), row);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_in_year_columns(), pair) == row;
        assert(product(sales, dates).count(pair) > 0);
        let (sale, date) = find_rows_of_pair(sales, dates, pair);
        same_date_is_the_same_key(sale, date);
    }
    if first_year == second_year {
        assert(dates =~= nothing);
        product_with_nothing(sales);
        assert(joined =~= nothing);
        assert(found =~= nothing);
    }
}

/// What comes of the first rows with one more is what comes of them and of that one.
pub proof fn one_more_sale_is_read(dates: Rows, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
    ensures
        sales_in_years(rows.take(i + 1).to_multiset(), dates) == sales_in_years(
            rows.take(i).to_multiset(),
            dates,
        ).add(sales_in_years(Multiset::singleton(rows[i]), dates)),
{
    let earlier = rows.take(i).to_multiset();
    let only_sale = Multiset::singleton(rows[i]);
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    assert(rows.take(i + 1).to_multiset() =~= earlier.add(only_sale));
    more_sales_add_theirs(earlier, only_sale, dates);
}

/// What comes of sales and the dates of a year and the one after it are sales in those years.
pub proof fn sales_of_two_years_are_sales(sales: Rows, dates: Rows, first_year: Value)
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
        first_year == Value::Null || (first_year matches Value::Integer(year) && i32::MIN <= year
            <= i32::MAX),
    ensures
        are_sales(
            sales_in_years(sales, dates_in_years(dates, first_year, Value::Integer(1))),
            first_year,
            year_after(first_year, Value::Integer(1)),
        ),
{
    let one = Value::Integer(1);
    dates_in_years_are_known(dates, first_year, one);
    if let Value::Integer(year) = first_year {
        super::conditions::year_after_is_the_following(year as i32);
    }
    sales_in_years_are_sales(
        sales,
        dates_in_years(dates, first_year, one),
        first_year,
        year_after(first_year, one),
    );
}

/// Sales on none of the dates can be left out.
pub proof fn sales_on_other_dates_do_not_matter(read: Rows, all: Rows, dates: Rows)
    requires
        are_sale_rows(all),
        are_date_rows(dates),
        read.subset_of(all),
        all.filter(is_on_one_of(dates, 1)).subset_of(read),
    ensures
        sales_in_years(read, dates) == sales_in_years(all, dates),
{
    let others = all.sub(read);
    let nothing = Multiset::<Row>::empty();
    assert(all =~= read.add(others));
    more_sales_add_theirs(read, others, dates);
    assert(!have_a_match(others, dates, has_same_date())) by {
        assert forall|sale: Row, date: Row|
            #![trigger others.count(sale), dates.count(date)]
            others.count(sale) > 0 && dates.count(date) > 0 implies !passes_all(
            has_same_date(),
            sale + date,
        ) by {
            assert(all.count(sale) > 0);
            same_date_is_the_same_key(sale, date);
            if sale[1] != Value::Null && sale[1] == date[0] {
                assert(is_on_one_of(dates, 1)(sale));
                assert(all.filter(is_on_one_of(dates, 1)).count(sale) == all.count(sale));
            }
        }
    }
    nothing_matches(others, dates, has_same_date());
    assert(project(nothing, sale_in_year_columns()) =~= nothing);
    let found = sales_in_years(read, dates);
    assert(found.add(nothing) =~= found);
}

/// The dates of other years than the two.
pub open spec fn dates_of_other_years(dates: Rows, first_year: Value, step: Value) -> Rows {
    dates.sub(dates_in_years(dates, first_year, step))
}

/// The sales on all dates are those on dates of the two years and those on dates of other years.
pub proof fn sales_are_in_the_years_or_not(sales: Rows, dates: Rows, first_year: Value, step: Value)
    ensures
        sales_in_years(sales, dates) == sales_in_years(
            sales,
            dates_in_years(dates, first_year, step),
        ).add(sales_in_years(sales, dates_of_other_years(dates, first_year, step))),
{
    let wanted = dates_in_years(dates, first_year, step);
    let others = dates_of_other_years(dates, first_year, step);
    assert(dates =~= wanted.add(others));
    sql_semantics::facts::joined_rows::join_both_right(sales, wanted, others, has_same_date());
    project_both(
        join(sales, wanted, has_same_date()),
        join(sales, others, has_same_date()),
        sale_in_year_columns(),
    );
}

/// What comes of sales and the dates of other years are sales in other years.
pub proof fn sales_of_other_years_are_other_sales(sales: Rows, dates: Rows, first_year: Value)
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
        first_year == Value::Null || (first_year matches Value::Integer(year) && i32::MIN <= year
            <= i32::MAX),
    ensures
        are_other_sales(
            sales_in_years(sales, dates_of_other_years(dates, first_year, Value::Integer(1))),
            first_year,
            year_after(first_year, Value::Integer(1)),
        ),
{
    let one = Value::Integer(1);
    let others = dates_of_other_years(dates, first_year, one);
    let found = sales_in_years(sales, others);
    let joined = join(sales, others, has_same_date());
    if let Value::Integer(year) = first_year {
        super::conditions::year_after_is_the_following(year as i32);
    }
    assert forall|row: Row| #[trigger] found.count(row) > 0 implies is_sale(row)
        && !super::year_totals::is_wanted_year(row[5], first_year, year_after(first_year, one)) by {
        projected_row_has_a_source(joined, sale_in_year_columns(), row);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_in_year_columns(), pair) == row;
        assert(product(sales, others).count(pair) > 0);
        let (sale, date) = find_rows_of_pair(sales, others, pair);
        assert(dates.count(date) > 0);
        same_date_is_the_same_key(sale, date);
        date_is_in_years(date, first_year, one);
        assert(dates_in_years(dates, first_year, one).count(date) < dates.count(date));
        assert(!passes_all(in_years(first_year, one), date));
    }
}

} // verus!
