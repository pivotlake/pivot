//! The plan, written with the parts that the proofs are about.

use super::growing_customers::{Sources, growing_customers, name_columns, year_rows};
use super::sale_rows::{dates_in_years, sales_in_years};
use crate::plan_answers;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::query::{arrive_in_order, is_an_answer, table_rows};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, read_columns};
use sql_semantics::sql::order::{
    Answers, SortKey, limit, project_in_order, smaller_of, sort, take_rows,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The key, the code, the names and the flag of a customer, and three more values that the plan
/// groups by.
pub open spec fn customer_columns() -> Seq<usize> {
    seq![0, 1, 8, 9, 10, 14, 15, 16]
}

/// The key and the code of a customer.
pub open spec fn code_columns() -> Seq<usize> {
    seq![0, 1]
}

/// The key and the year of a date.
pub open spec fn date_columns() -> Seq<usize> {
    seq![0, 6]
}

/// The customer, the date, the list price and the discount of a sale in a store.
pub open spec fn store_sale_columns() -> Seq<usize> {
    seq![3, 0, 17, 14]
}

/// The customer, the date, the list price and the discount of a sale on the web.
pub open spec fn web_sale_columns() -> Seq<usize> {
    seq![4, 0, 25, 22]
}

/// `ORDER BY` the four columns, each `NULLS FIRST`.
pub open spec fn by_names() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(3), is_descending: false, has_nulls_first: true },
    ]
}

/// What the plan reads of the tables: the customers and the sales of each kind, each sale with
/// the year of its date.
pub open spec fn plan_sources(tables: Seq<Seq<Seq<Row>>>) -> Sources {
    Sources {
        store_customers: rows_with_columns(tables[0], customer_columns()),
        store_sales: sales_in_years(
            rows_with_columns(tables[1], store_sale_columns()),
            rows_with_columns(tables[2], date_columns()),
        ),
        web_customers: rows_with_columns(tables[3], customer_columns()),
        web_sales: sales_in_years(
            rows_with_columns(tables[4], web_sale_columns()),
            rows_with_columns(tables[5], date_columns()),
        ),
    }
}

/// The same with the sales on the dates of the two years only.
pub open spec fn sources_of_tables(tables: Seq<Seq<Seq<Row>>>, constants: Row) -> Sources {
    let one = Value::Integer(1);
    Sources {
        store_customers: rows_with_columns(tables[0], customer_columns()),
        store_sales: sales_in_years(
            rows_with_columns(tables[1], store_sale_columns()),
            dates_in_years(rows_with_columns(tables[2], date_columns()), constants[0], one),
        ),
        web_customers: rows_with_columns(tables[3], customer_columns()),
        web_sales: sales_in_years(
            rows_with_columns(tables[4], web_sale_columns()),
            dates_in_years(rows_with_columns(tables[5], date_columns()), constants[0], one),
        ),
    }
}

/// The customers that the plan sorts.
pub open spec fn customers_of_tables(tables: Seq<Seq<Seq<Row>>>, constants: Row) -> Rows {
    growing_customers(year_rows(plan_sources(tables), constants), constants)
}

/// The first rows of the customers that the plan returns, in the order of the plan.
pub open spec fn first_customers(customers: Rows, constants: Row) -> Answers {
    project_in_order(
        limit(sort(customers, by_names()), constants[33], constants[34]),
        name_columns(),
    )
}

/// The plan returns the first of the growing customers.
pub proof fn plan_returns_the_growing_customers(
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
        plan_answers(tables, constants, functions) == first_customers(
            customers_of_tables(row_groups, constants),
            constants,
        ),
{
    a_scan_is_a_projection(row_groups[0], customer_columns());
    a_scan_is_a_projection(row_groups[1], store_sale_columns());
    a_scan_is_a_projection(row_groups[2], date_columns());
    a_scan_is_a_projection(row_groups[3], customer_columns());
    a_scan_is_a_projection(row_groups[4], web_sale_columns());
    a_scan_is_a_projection(row_groups[5], date_columns());
    assert(tables[0] == table_rows(row_groups[0]));
    assert(tables[1] == table_rows(row_groups[1]));
    assert(tables[2] == table_rows(row_groups[2]));
    assert(tables[3] == table_rows(row_groups[3]));
    assert(tables[4] == table_rows(row_groups[4]));
    assert(tables[5] == table_rows(row_groups[5]));
    assert(read_columns(customer_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
    ]);
    assert(read_columns(date_columns()) =~= seq![Expression::Column(0), Expression::Column(6)]);
    assert(read_columns(store_sale_columns()) =~= seq![
        Expression::Column(3),
        Expression::Column(0),
        Expression::Column(17),
        Expression::Column(14),
    ]);
    assert(read_columns(web_sale_columns()) =~= seq![
        Expression::Column(4),
        Expression::Column(0),
        Expression::Column(25),
        Expression::Column(22),
    ]);
}

/// The first rows in the order of the plan, sent by one worker, are an answer of the plan.
pub proof fn first_rows_are_an_answer(
    customers: Rows,
    constants: Row,
    row_count: int,
    offset: int,
    sent: Seq<Seq<RecordBatch>>,
    output: Seq<Row>,
)
    requires
        forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() == 4,
        constants[33] == Value::Integer(row_count),
        constants[34] == Value::Integer(offset),
        0 <= row_count,
        0 <= offset,
        limit(sort(customers, by_names()), Value::Integer(row_count), Value::Integer(offset))(output),
        arrive_in_order(sent, output),
    ensures
        is_an_answer(sent, first_customers(customers, constants)),
{
    let rows = choose|rows: Seq<Row>| #[trigger]
        sort(customers, by_names())(rows) && output == take_rows(rows, row_count, offset);
    let skipped = smaller_of(offset, rows.len() as int);
    assert forall|i: int| 0 <= i < output.len() implies evaluate_each(
        name_columns(),
        #[trigger] output[i],
    ) == output[i] by {
        assert(output[i] == rows[skipped + i]);
        assert(rows.to_multiset().count(rows[skipped + i]) > 0);
        assert(output[i].len() == 4);
        assert(evaluate_each(name_columns(), output[i]) =~= output[i]);
    }
    assert(output.map_values(|row: Row| evaluate_each(name_columns(), row)) =~= output);
    assert(limit(sort(customers, by_names()), constants[33], constants[34])(output));
    assert(first_customers(customers, constants)(output));
}

} // verus!
