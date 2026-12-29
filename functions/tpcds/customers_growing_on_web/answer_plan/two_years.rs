//! The plan adds up the sales of every year and then reads the totals of two years. The chain
//! reads only the sales of those two years: the year totals that the plan keeps are the same
//! then. The proof of that is the one of `other_years.rs`, which is written in its own words
//! for the same steps of the plan; this file says that the two say the same.

use super::customer_totals::{Sources, are_plan_constants, constants_fit, year_rows};
use super::other_years::year_rows_need_two_years;
use super::plan_parts::{
    days_with_years, key_and_year, store_kind, web_kind, year_totals, year_totals_of_two_years,
};
use super::sale_rows::{are_date_rows, are_sale_rows, dates_in_years, sales_in_years};
use crate::accepts_constant_types;
use arrow_array::RecordBatch;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the sales and the days that the plan reads have the values of their types.
pub open spec fn are_read_rows_typed(tables: Seq<Rows>, constants: Row) -> bool {
    &&& are_sale_rows(project(tables[1], store_kind(constants).sale_columns))
    &&& are_date_rows(project(tables[2], key_and_year()))
    &&& are_sale_rows(project(tables[4], web_kind(constants).sale_columns))
    &&& are_date_rows(project(tables[5], key_and_year()))
}

/// The year totals by the sales of the two years are those by all sales.
pub proof fn two_years_are_enough(
    store_customers: Rows,
    web_customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        are_read_rows_typed(tables, constants),
        forall|customer: Row| #[trigger] store_customers.count(customer) > 0 ==> customer.len() == 8,
        forall|customer: Row| #[trigger] web_customers.count(customer) > 0 ==> customer.len() == 8,
    ensures
        year_totals_of_two_years(store_customers, web_customers, tables, constants) == year_totals(
            store_customers,
            web_customers,
            tables,
            constants,
        ),
{
    let (store, web) = (store_kind(constants), web_kind(constants));
    let (store_sales, web_sales) = (
        project(tables[1], store.sale_columns),
        project(tables[4], web.sale_columns),
    );
    let (store_dates, web_dates) = (days_with_years(tables, store), days_with_years(tables, web));
    let one = Value::Integer(1);
    let all = Sources {
        store_customers,
        store_sales: sales_in_years(store_sales, store_dates),
        web_customers,
        web_sales: sales_in_years(web_sales, web_dates),
    };
    let wanted = Sources {
        store_customers,
        store_sales: sales_in_years(store_sales, dates_in_years(store_dates, constants[0], one)),
        web_customers,
        web_sales: sales_in_years(web_sales, dates_in_years(web_dates, constants[0], one)),
    };
    year_rows_need_two_years(
        all,
        wanted,
        constants,
        store_sales,
        store_dates,
        web_sales,
        web_dates,
    );
    assert(year_totals(store_customers, web_customers, tables, constants) == year_rows(
        all,
        constants,
    ));
    assert(year_totals_of_two_years(store_customers, web_customers, tables, constants)
        == year_rows(wanted, constants));
}

/// Whether a whole number among the constants is one.
fn is_one(constants: &RecordBatch, column: usize) -> (is_one: bool)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
    ensures
        is_one == (constants.rows()[0][column as int] == Value::Integer(1)),
{
    match constants.read_column::<i32>(column).read(0) {
        Some(value) => value == 1,
        None => false,
    }
}

/// Whether two constants are the same text.
fn has_same_text(constants: &RecordBatch, column: usize, other: usize) -> (is_same: bool)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        other < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Utf8,
        constants.column_types()[other as int] == Type::Utf8,
    ensures
        is_same == (constants.rows()[0][column as int] == constants.rows()[0][other as int]),
{
    let texts = constants.read_column::<&[u8]>(column);
    let others = constants.read_column::<&[u8]>(other);
    match (texts.read(0), others.read(0)) {
        (Some(text), Some(other_text)) => are_same_bytes(text, other_text),
        (None, None) => true,
        _ => false,
    }
}

fn are_same_bytes(first: &[u8], second: &[u8]) -> (are_same: bool)
    ensures
        are_same == (first@ == second@),
{
    if first.len() != second.len() {
        return false;
    }
    for i in 0..first.len()
        invariant
            first.len() == second.len(),
            forall|j: int| 0 <= j < i ==> first[j] == second[j],
    {
        if first[i] != second[i] {
            return false;
        }
    }
    assert(first@ =~= second@);
    true
}

/// Whether the constants that the query writes are where the plan has to have them: it adds one
/// to the first year wherever it adds to it, and the two kinds of sale are named where the
/// query names them. They always are for the query that this function is declared for.
pub fn check_constants_fit(constants: &RecordBatch) -> (fit: bool)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        fit ==> constants_fit(constants.rows()[0]),
{
    let steps_fit = is_one(constants, 5) && is_one(constants, 9) && is_one(constants, 13)
        && is_one(constants, 17) && is_one(constants, 19) && is_one(constants, 25);
    let is_store = has_same_text(constants, 2, 1) && has_same_text(constants, 20, 1)
        && has_same_text(constants, 22, 1);
    let is_web = has_same_text(constants, 12, 11) && has_same_text(constants, 24, 11)
        && has_same_text(constants, 26, 11);
    let kinds_differ = !has_same_text(constants, 1, 11);
    steps_fit && is_store && is_web && kinds_differ
}

} // verus!
