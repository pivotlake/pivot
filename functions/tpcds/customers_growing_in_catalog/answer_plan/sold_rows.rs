//! The rows that the chain reads, and what a sale with its customer is made of: a customer, a
//! sale and the date of the sale.

use super::column_values::{all_are_wide, all_have, find_sides_of_pair};
use super::group_lost_rows::find_source_of_projected_row;
use super::half_amounts::half_amount;
use super::later_ids::is_text_or_null;
use super::plan_shape::{customer_columns, date_columns, sale_columns};
use super::possible_totals::has_only_floats;
use super::sale_rows::{
    are_date_rows, are_sale_rows, dates_in_years, has_same_date, sale_in_year,
    sale_in_year_columns, sales_in_years, same_date_is_the_same_key,
};
use super::year_totals::{
    customer_sales, find_customer_and_sale_of_row, half_amount_is_read, is_sale,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// What the plan reads of the customers.
pub open spec fn read_customers(tables: Seq<Rows>) -> Rows {
    project(tables[0], read_columns(customer_columns()))
}

/// What the plan reads of the dates.
pub open spec fn read_dates(tables: Seq<Rows>) -> Rows {
    project(tables[2], read_columns(date_columns()))
}

/// What the plan reads of the sales of a kind.
pub open spec fn read_sales(tables: Seq<Rows>, kind: int) -> Rows {
    project(tables[3 * kind + 1], read_columns(sale_columns(kind)))
}

/// The dates of the two years that the query asks for.
pub open spec fn dates_of_two_years(tables: Seq<Rows>, constants: Row) -> Rows {
    dates_in_years(read_dates(tables), constants[0], Value::Integer(1))
}

/// The sales of a kind in the two years to some customers, each with what is read of its
/// customer.
pub open spec fn sold_in_two_years(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    kind: int,
) -> Rows {
    customer_sales(
        customers,
        sales_in_years(read_sales(tables, kind), dates_of_two_years(tables, constants)),
    )
}

/// The sales of a kind in all years to all customers, each with what is read of its customer:
/// what the plan adds up.
pub open spec fn sold_in_all_years(tables: Seq<Rows>, kind: int) -> Rows {
    customer_sales(
        read_customers(tables),
        sales_in_years(read_sales(tables, kind), read_dates(tables)),
    )
}

/// Whether the id, the names and the flag of each of `customers` are texts or NULL.
pub open spec fn have_text_names(customers: Rows) -> bool {
    forall|column: int|
        0 <= column < 4 ==> #[trigger] all_have(customers, column + 1, is_text_or_null())
}

/// Whether the rows that are read have the columns and the values that pivot says they have.
pub open spec fn are_read_rows_typed(tables: Seq<Rows>) -> bool {
    &&& all_are_wide(read_customers(tables), 8)
    &&& have_text_names(read_customers(tables))
    &&& are_date_rows(read_dates(tables))
    &&& forall|kind: int| 0 <= kind < 3 ==> are_sale_rows(#[trigger] read_sales(tables, kind))
}

/// A sale with its year is made of a sale and a date.
pub proof fn find_sale_and_date_of_row(sales: Rows, dates: Rows, row: Row) -> (found: (Row, Row))
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
        sales_in_years(sales, dates).count(row) > 0,
    ensures
        sales.count(found.0) > 0,
        dates.count(found.1) > 0,
        row == sale_in_year(found.0, found.1),
        is_sale(row),
{
    let pairs = filter(product(sales, dates), has_same_date());
    let pair = find_source_of_projected_row(pairs, sale_in_year_columns(), row);
    assert(product(sales, dates).count(pair) > 0);
    let (sale, date) = find_sides_of_pair(sales, dates, pair);
    same_date_is_the_same_key(sale, date);
    (sale, date)
}

/// Sales with their years are sales.
pub proof fn sales_with_years_are_sales(sales: Rows, dates: Rows)
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
    ensures
        forall|row: Row| #[trigger] sales_in_years(sales, dates).count(row) > 0 ==> is_sale(row),
{
    assert forall|row: Row| #[trigger] sales_in_years(sales, dates).count(row) > 0 implies is_sale(
        row,
    ) by {
        find_sale_and_date_of_row(sales, dates, row);
    }
}

/// The half amount of a sale with its customer is a float or NULL.
pub proof fn sold_rows_have_floats(customers: Rows, sales: Rows, divisor: Value)
    requires
        all_are_wide(customers, 8),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale),
        divisor is Float,
    ensures
        has_only_floats(half_amount(7, divisor), customer_sales(customers, sales)),
{
    let sold = customer_sales(customers, sales);
    assert forall|row: Row| #[trigger] sold.count(row) > 0 implies {
        let value = sql_semantics::sql::expression::evaluate(half_amount(7, divisor), row);
        value == Value::Null || value is Float
    } by {
        let (customer, sale) = find_customer_and_sale_of_row(customers, sales, row);
        half_amount_is_read(customer, sale, divisor);
    }
}

} // verus!
