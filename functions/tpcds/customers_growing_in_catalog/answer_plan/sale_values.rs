//! What the plan adds up of the sales on some dates: for each sale, the key of its customer, its
//! half amount and its year.

use super::date_bounds::is_on_one_of;
use super::half_amounts::half_amount_of;
use super::sale_rows::{
    are_date_rows, are_sale_rows, is_date_row, is_only_date_with, is_sale_row,
    more_sales_add_theirs, no_sales_are_in_no_years, one_more_sale_is_read, sale_in_year,
    sale_is_on_its_date, sale_without_date_is_left_out, sales_in_years, sales_of_items_add_up,
    sales_on_other_dates_do_not_matter, sales_with_dates_are_sales,
};
use super::year_totals::{value_columns, value_columns_are_read, value_rows};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// For each sale on one of `dates`, the key of its customer, its half amount and its year.
pub open spec fn values_in_years(sales: Rows, dates: Rows, divisor: Value) -> Rows {
    value_rows(sales_in_years(sales, dates), divisor)
}

/// What a sale on a date becomes.
pub open spec fn value_of_sale(sale: Row, date: Row, divisor: f64) -> Row {
    seq![sale[0], half_amount_of(sale_in_year(sale, date), 1, divisor), date[1]]
}

/// Nothing comes of no sales.
pub proof fn no_sales_have_no_values(dates: Rows, divisor: Value)
    ensures
        values_in_years(Multiset::empty(), dates, divisor) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    no_sales_are_in_no_years(dates);
    assert(project(nothing, value_columns(divisor)) =~= nothing);
}

/// More sales add what comes of them.
pub proof fn more_sales_add_their_values(sales: Rows, more: Rows, dates: Rows, divisor: Value)
    ensures
        values_in_years(sales.add(more), dates, divisor) == values_in_years(
            sales,
            dates,
            divisor,
        ).add(values_in_years(more, dates, divisor)),
{
    more_sales_add_theirs(sales, more, dates);
    project_both(
        sales_in_years(sales, dates),
        sales_in_years(more, dates),
        value_columns(divisor),
    );
}

/// What comes of the sales of each item is what comes of all sales.
pub proof fn values_of_items_add_up<T>(
    items: Seq<T>,
    sales_of: spec_fn(T) -> Rows,
    dates: Rows,
    divisor: Value,
)
    ensures
        rows_of_items(items, |item: T| values_in_years(sales_of(item), dates, divisor))
            == values_in_years(rows_of_items(items, sales_of), dates, divisor),
    decreases items.len(),
{
    if items.len() == 0 {
        no_sales_have_no_values(dates, divisor);
    } else {
        values_of_items_add_up(items.drop_last(), sales_of, dates, divisor);
        more_sales_add_their_values(
            rows_of_items(items.drop_last(), sales_of),
            sales_of(items.last()),
            dates,
            divisor,
        );
    }
}

/// What comes of the first rows with one more is what comes of them and of that one.
pub proof fn one_more_value_is_read(dates: Rows, divisor: Value, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
    ensures
        values_in_years(rows.take(i + 1).to_multiset(), dates, divisor) == values_in_years(
            rows.take(i).to_multiset(),
            dates,
            divisor,
        ).add(values_in_years(Multiset::singleton(rows[i]), dates, divisor)),
{
    one_more_sale_is_read(dates, rows, i);
    project_both(
        sales_in_years(rows.take(i).to_multiset(), dates),
        sales_in_years(Multiset::singleton(rows[i]), dates),
        value_columns(divisor),
    );
}

/// A sale without a date is left out, like one whose date none of `dates` has.
pub proof fn sale_without_date_has_no_value(sale: Row, dates: Rows, divisor: Value)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        sale[1] == Value::Null || forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> date[0] != sale[1],
    ensures
        values_in_years(Multiset::singleton(sale), dates, divisor) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    sale_without_date_is_left_out(sale, dates);
    assert(project(nothing, value_columns(divisor)) =~= nothing);
}

/// A sale on the only date with its key gives one row.
pub proof fn sale_on_its_date_has_a_value(sale: Row, dates: Rows, date: Row, divisor: f64)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        is_only_date_with(dates, date, sale[1]),
    ensures
        values_in_years(Multiset::singleton(sale), dates, Value::Float(divisor))
            == Multiset::singleton(value_of_sale(sale, date, divisor)),
{
    let nothing = Multiset::<Row>::empty();
    let columns = value_columns(Value::Float(divisor));
    let found = sale_in_year(sale, date);
    sale_is_on_its_date(sale, dates, date);
    assert(is_date_row(date));
    sales_with_dates_are_sales(sale, date);
    value_columns_are_read(found, Value::Float(divisor));
    project_adds_a_row(nothing, columns, found);
    assert(nothing.insert(found) =~= Multiset::singleton(found));
    assert(project(nothing, columns) =~= nothing);
    assert(values_in_years(Multiset::singleton(sale), dates, Value::Float(divisor))
        =~= Multiset::singleton(value_of_sale(sale, date, divisor)));
}

/// Sales on none of the dates can be left out.
pub proof fn values_on_other_dates_do_not_matter(read: Rows, all: Rows, dates: Rows, divisor: Value)
    requires
        are_sale_rows(all),
        are_date_rows(dates),
        read.subset_of(all),
        all.filter(is_on_one_of(dates, 1)).subset_of(read),
    ensures
        values_in_years(read, dates, divisor) == values_in_years(all, dates, divisor),
{
    sales_on_other_dates_do_not_matter(read, all, dates);
}

} // verus!
