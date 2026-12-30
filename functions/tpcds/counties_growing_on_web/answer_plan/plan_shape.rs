//! The plan, written with the parts that the proofs are about.

use super::county_groups::sums_by_county;
use super::county_tail::growing_counties;
use super::sale_rows::{in_year_and_quarters, sales_in_quarters};
use crate::plan_answers;
use arrow_array::RecordBatch;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::query::{arrive_in_order, is_an_answer, table_rows};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, filter, read_columns};
use sql_semantics::sql::order::{Answers, SortKey, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The key and the county of an address.
pub open spec fn address_columns() -> Seq<usize> {
    seq![0, 7]
}

/// The key, the quarter and the year of a date.
pub open spec fn date_columns() -> Seq<usize> {
    seq![0, 10, 6]
}

/// The date, the address and the price of a sale in a store.
pub open spec fn store_sale_columns() -> Seq<usize> {
    seq![0, 6, 15]
}

/// The date, the address and the price of a sale on the web.
pub open spec fn web_sale_columns() -> Seq<usize> {
    seq![0, 7, 23]
}

/// `ORDER BY 1 NULLS LAST`
pub open spec fn by_county() -> Seq<SortKey> {
    seq![SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false }]
}

/// All six columns of a row that the plan returns.
pub open spec fn answer_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The sales of one kind that the plan adds up: those on a date of the year in one of three
/// quarters.
pub open spec fn sales_of_plan(sales: Rows, dates: Rows, year: Value, quarters: Seq<Value>) -> Rows {
    sales_in_quarters(sales, filter(dates, in_year_and_quarters(year, quarters)))
}

/// The rows that the plan sorts.
pub open spec fn counties_of_tables(tables: Seq<Seq<Seq<Row>>>, constants: Row) -> Rows {
    growing_counties(
        sums_by_county(
            rows_with_columns(tables[0], address_columns()),
            sales_of_plan(
                rows_with_columns(tables[1], store_sale_columns()),
                rows_with_columns(tables[2], date_columns()),
                constants[0],
                seq![constants[1], constants[2], constants[3]],
            ),
        ),
        sums_by_county(
            rows_with_columns(tables[3], address_columns()),
            sales_of_plan(
                rows_with_columns(tables[4], web_sale_columns()),
                rows_with_columns(tables[5], date_columns()),
                constants[0],
                seq![constants[4], constants[5], constants[6]],
            ),
        ),
        constants,
    )
}

/// The counties in the order of their names, as the plan returns them.
pub open spec fn sorted_counties(counties: Rows) -> Answers {
    project_in_order(
        project_in_order(sort(counties, by_county()), answer_columns()),
        answer_columns(),
    )
}

/// The plan returns the growing counties in the order of their names.
pub proof fn plan_returns_the_growing_counties(
    row_groups: Seq<Seq<Seq<Row>>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    requires
        row_groups.len() == 6,
        tables.len() == 6,
        forall|table: int| 0 <= table < 6 ==> #[trigger] tables[table] == table_rows(row_groups[table]),
    ensures
        plan_answers(tables, constants, functions) == sorted_counties(
            counties_of_tables(row_groups, constants),
        ),
{
    a_scan_is_a_projection(row_groups[0], address_columns());
    a_scan_is_a_projection(row_groups[1], store_sale_columns());
    a_scan_is_a_projection(row_groups[2], date_columns());
    a_scan_is_a_projection(row_groups[3], address_columns());
    a_scan_is_a_projection(row_groups[4], web_sale_columns());
    a_scan_is_a_projection(row_groups[5], date_columns());
    assert(tables[0] == table_rows(row_groups[0]));
    assert(tables[1] == table_rows(row_groups[1]));
    assert(tables[2] == table_rows(row_groups[2]));
    assert(tables[3] == table_rows(row_groups[3]));
    assert(tables[4] == table_rows(row_groups[4]));
    assert(tables[5] == table_rows(row_groups[5]));
    assert(read_columns(address_columns()) =~= seq![Expression::Column(0), Expression::Column(7)]);
    assert(read_columns(date_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(10),
        Expression::Column(6),
    ]);
    assert(read_columns(store_sale_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(6),
        Expression::Column(15),
    ]);
    assert(read_columns(web_sale_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(23),
    ]);
    let store_quarters = seq![constants[1], constants[2], constants[3]];
    let web_quarters = seq![constants[4], constants[5], constants[6]];
    assert(store_quarters[0] == constants[1] && store_quarters[1] == constants[2]
        && store_quarters[2] == constants[3]);
    assert(web_quarters[0] == constants[4] && web_quarters[1] == constants[5] && web_quarters[2]
        == constants[6]);
}

/// The rows in the order of their counties, sent by one worker, are an answer of the plan.
pub proof fn sorted_rows_are_an_answer(counties: Rows, sent: Seq<Seq<RecordBatch>>, output: Seq<Row>)
    requires
        forall|row: Row| #[trigger] counties.count(row) > 0 ==> row.len() == 6,
        sort(counties, by_county())(output),
        arrive_in_order(sent, output),
    ensures
        is_an_answer(sent, sorted_counties(counties)),
{
    assert forall|i: int| 0 <= i < output.len() implies evaluate_each(
        answer_columns(),
        #[trigger] output[i],
    ) == output[i] by {
        assert(output.to_multiset().count(output[i]) > 0);
        assert(output[i].len() == 6);
        assert(evaluate_each(answer_columns(), output[i]) =~= output[i]);
    }
    assert(output.map_values(|row: Row| evaluate_each(answer_columns(), row)) =~= output);
    assert(project_in_order(sort(counties, by_county()), answer_columns())(output));
    assert(sorted_counties(counties)(output));
}

} // verus!
