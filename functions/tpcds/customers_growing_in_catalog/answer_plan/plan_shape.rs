//! The plan, written with the parts that the proofs are about.

use super::growing_customers::{growing_customers, name_columns};
use super::possible_totals::is_right_output;
use super::sale_rows::sales_in_years;
use super::six_families::{divisor_of, year_rows};
use super::year_totals::{by_customer_and_year, customer_sales, half_sums};
use crate::plan_answers;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::query::table_rows;
use sql_semantics::sql::aggregate::aggregate_to_any;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, holds_for_one_of, read_columns};
use sql_semantics::sql::order::{
    Answers, SortKey, limit, project_in_order, smaller_of, sort, take_rows,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The key, the code, the names, the flag, the country, the login and the email address of a
/// customer.
pub open spec fn customer_columns() -> Seq<usize> {
    seq![0, 1, 8, 9, 10, 14, 15, 16]
}

/// The key and the year of a date.
pub open spec fn date_columns() -> Seq<usize> {
    seq![0, 6]
}

/// The customer, the date, the list price, the wholesale cost, the discount and the sales price
/// of a sale in a store.
pub open spec fn store_sale_columns() -> Seq<usize> {
    seq![3, 0, 17, 16, 14, 15]
}

/// The same of a sale by catalog.
pub open spec fn catalog_sale_columns() -> Seq<usize> {
    seq![3, 0, 25, 24, 22, 23]
}

/// The same of a sale on the web.
pub open spec fn web_sale_columns() -> Seq<usize> {
    seq![4, 0, 25, 24, 22, 23]
}

/// The columns that are read of a sale of a kind.
pub open spec fn sale_columns(kind: int) -> Seq<usize> {
    if kind == 0 {
        store_sale_columns()
    } else if kind == 1 {
        catalog_sale_columns()
    } else {
        web_sale_columns()
    }
}

/// `ORDER BY 1 NULLS FIRST, 2 NULLS FIRST, 3 NULLS FIRST, 4 NULLS FIRST`
pub open spec fn by_names() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(3), is_descending: false, has_nulls_first: true },
    ]
}

/// The customers that the plan reads for a kind of sale.
pub open spec fn customers_of_tables(tables: Seq<Seq<Seq<Row>>>, kind: int) -> Rows {
    rows_with_columns(tables[3 * kind], customer_columns())
}

/// The sales of a kind that the plan reads, each with the year of its date.
pub open spec fn sales_of_tables(tables: Seq<Seq<Seq<Row>>>, kind: int) -> Rows {
    sales_in_years(
        rows_with_columns(tables[3 * kind + 1], sale_columns(kind)),
        rows_with_columns(tables[3 * kind + 2], date_columns()),
    )
}

/// What the plan adds up for a kind of sale: the sales with what is read of their customers.
pub open spec fn customer_sales_of_tables(tables: Seq<Seq<Seq<Row>>>, kind: int) -> Rows {
    customer_sales(customers_of_tables(tables, kind), sales_of_tables(tables, kind))
}

/// The first rows of the customers that the plan returns, in the order of their codes, names
/// and flags.
pub open spec fn first_customers(customers: Rows, constants: Row) -> Answers {
    project_in_order(
        limit(sort(customers, by_names()), constants[58], constants[59]),
        name_columns(),
    )
}

/// The plan returns the first of the customers that grow with any right totals of the three
/// kinds of sale.
pub proof fn plan_returns_the_growing_customers(
    row_groups: Seq<Seq<Seq<Row>>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    totals: Seq<Rows>,
    output: Seq<Row>,
)
    requires
        row_groups.len() == 9,
        tables.len() == 9,
        forall|table: int|
            0 <= table < 9 ==> #[trigger] tables[table] == table_rows(row_groups[table]),
        totals.len() == 3,
        forall|kind: int|
            0 <= kind < 3 ==> is_right_output(
                customer_sales_of_tables(row_groups, kind),
                by_customer_and_year(),
                half_sums(divisor_of(constants, kind)),
                #[trigger] totals[kind],
            ),
        first_customers(growing_customers(year_rows(totals, constants), constants), constants)(
            output,
        ),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    reveal(is_right_output);
    a_scan_is_a_projection(row_groups[0], customer_columns());
    a_scan_is_a_projection(row_groups[1], store_sale_columns());
    a_scan_is_a_projection(row_groups[2], date_columns());
    a_scan_is_a_projection(row_groups[3], customer_columns());
    a_scan_is_a_projection(row_groups[4], catalog_sale_columns());
    a_scan_is_a_projection(row_groups[5], date_columns());
    a_scan_is_a_projection(row_groups[6], customer_columns());
    a_scan_is_a_projection(row_groups[7], web_sale_columns());
    a_scan_is_a_projection(row_groups[8], date_columns());
    assert(tables[0] == table_rows(row_groups[0]));
    assert(tables[1] == table_rows(row_groups[1]));
    assert(tables[2] == table_rows(row_groups[2]));
    assert(tables[3] == table_rows(row_groups[3]));
    assert(tables[4] == table_rows(row_groups[4]));
    assert(tables[5] == table_rows(row_groups[5]));
    assert(tables[6] == table_rows(row_groups[6]));
    assert(tables[7] == table_rows(row_groups[7]));
    assert(tables[8] == table_rows(row_groups[8]));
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
        Expression::Column(16),
        Expression::Column(14),
        Expression::Column(15),
    ]);
    assert(read_columns(catalog_sale_columns()) =~= seq![
        Expression::Column(3),
        Expression::Column(0),
        Expression::Column(25),
        Expression::Column(24),
        Expression::Column(22),
        Expression::Column(23),
    ]);
    assert(read_columns(web_sale_columns()) =~= seq![
        Expression::Column(4),
        Expression::Column(0),
        Expression::Column(25),
        Expression::Column(24),
        Expression::Column(22),
        Expression::Column(23),
    ]);
    let store_outputs = aggregate_to_any(
        customer_sales_of_tables(row_groups, 0),
        by_customer_and_year(),
        half_sums(constants[1]),
    );
    let catalog_outputs = aggregate_to_any(
        customer_sales_of_tables(row_groups, 1),
        by_customer_and_year(),
        half_sums(constants[16]),
    );
    let web_outputs = aggregate_to_any(
        customer_sales_of_tables(row_groups, 2),
        by_customer_and_year(),
        half_sums(constants[29]),
    );
    assert(divisor_of(constants, 0) == constants[1]);
    assert(divisor_of(constants, 1) == constants[16]);
    assert(divisor_of(constants, 2) == constants[29]);
    assert(store_outputs(totals[0]));
    assert(catalog_outputs(totals[1]));
    assert(web_outputs(totals[2]));
    let with_web = |web_totals: Rows|
        first_customers(
            growing_customers(
                year_rows(seq![totals[0], totals[1], web_totals], constants),
                constants,
            ),
            constants,
        )(output);
    assert(seq![totals[0], totals[1], totals[2]] =~= totals);
    assert(with_web(totals[2]));
    assert(holds_for_one_of(web_outputs, with_web));
}

/// The first rows in the order of the plan, sent by one worker, are what the plan returns of
/// these customers.
pub proof fn first_rows_are_first_customers(
    customers: Rows,
    constants: Row,
    row_count: int,
    offset: int,
    output: Seq<Row>,
)
    requires
        forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() == 4,
        constants[58] == Value::Integer(row_count),
        constants[59] == Value::Integer(offset),
        0 <= row_count,
        0 <= offset,
        limit(sort(customers, by_names()), Value::Integer(row_count), Value::Integer(offset))(output),
    ensures
        first_customers(customers, constants)(output),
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
    assert(limit(sort(customers, by_names()), constants[58], constants[59])(output));
}

} // verus!
