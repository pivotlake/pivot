//! What is read of the tables has the values that pivot says the columns have.

use super::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use super::later_ids::is_text_or_null;
use super::plan_shape::{customer_columns, date_columns, sale_columns};
use super::sale_rows::{are_date_rows, are_sale_rows, is_date_row, is_sale_row, sale_types};
use super::sold_rows::{
    are_read_rows_typed, have_text_names, read_customers, read_dates, read_sales,
};
use crate::{accepts_row, accepts_table_types, table_count};
use parquet_engine::ParquetTable;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::query::{rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_types, rows_have_their_types};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Every row of a table has the values of the types of its columns.
proof fn table_rows_have_types(table: &ParquetTable)
    ensures
        forall|row: Row| #[trigger]
            table_rows(table.rows_by_row_group()).count(row) > 0 ==> has_types(
                row,
                table.column_types(),
            ),
{
    rows_have_their_types(table);
    let types = table.column_types();
    let holds = |row: Row| has_types(row, types);
    each_row_is_in_a_row_group(table.rows_by_row_group(), holds);
}

/// What is read of a table of sales are sales: each value has the type of its column.
proof fn read_sales_are_sale_rows(table: &ParquetTable, columns: Seq<usize>)
    requires
        columns.len() == 6,
        forall|i: int| 0 <= i < 6 ==> #[trigger] columns[i] < table.column_types().len(),
        pick_columns(table.column_types(), columns) == sale_types(),
    ensures
        are_sale_rows(project(table_rows(table.rows_by_row_group()), read_columns(columns))),
{
    let rows = table_rows(table.rows_by_row_group());
    let types = table.column_types();
    let expressions = read_columns(columns);
    table_rows_have_types(table);
    assert forall|read: Row| #[trigger] project(rows, expressions).count(read) > 0 implies is_sale_row(
        read,
    ) by {
        projected_row_has_a_source(rows, expressions, read);
        let row = choose|row: Row| #[trigger]
            rows.count(row) > 0 && evaluate_each(expressions, row) == read;
        assert(has_types(row, types));
        assert forall|i: int| 0 <= i < 6 implies is_null_or_value(read, i, #[trigger] sale_types()[i]) by {
            let column = columns[i] as int;
            assert(pick_columns(types, columns)[i] == types[column]);
            assert(is_null_or_value(row, column, types[column]));
            assert(expressions[i] == Expression::Column(column));
            assert(read[i] == row[column]);
        }
        assert(is_null_or_value(read, 0, sale_types()[0]));
        assert(is_null_or_value(read, 1, sale_types()[1]));
        assert(is_null_or_value(read, 2, sale_types()[2]));
        assert(is_null_or_value(read, 3, sale_types()[3]));
        assert(is_null_or_value(read, 4, sale_types()[4]));
        assert(is_null_or_value(read, 5, sale_types()[5]));
    }
}

/// Every row of a table is one that pivot accepts for it.
proof fn table_rows_are_accepted(tables: &[Arc<ParquetTable>], table: int)
    requires
        tables.len() == table_count(),
        0 <= table < 9,
        forall|row_group: int, row: int|
            0 <= row_group < tables[table].rows_by_row_group().len() && 0 <= row
                < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        forall|row: Row| #[trigger]
            rows_of_tables(tables@)[table].count(row) > 0 ==> accepts_row(table, row),
{
    let row_groups = tables[table].rows_by_row_group();
    let holds = |row: Row| accepts_row(table, row);
    each_row_is_in_a_row_group(row_groups, holds);
    assert(rows_of_tables(tables@)[table] == table_rows(row_groups));
}

/// The customers have eight columns, and their ids, names and flags are texts or NULL.
proof fn customers_have_text_names(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|row: Row| #[trigger] rows_of_tables(tables@)[0].count(row) > 0 ==> accepts_row(0, row),
    ensures
        have_text_names(read_customers(rows_of_tables(tables@))),
        all_are_wide(read_customers(rows_of_tables(tables@)), 8),
{
    let rows = rows_of_tables(tables@)[0];
    let columns = read_columns(customer_columns());
    let read = seq![1int, 8, 9, 10];
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        read_customers(rows_of_tables(tables@)),
        column + 1,
        is_text_or_null(),
    ) by {
        let source = read[column];
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies 0 <= source < row.len()
            && is_text_or_null()(row[source]) by {
            assert(accepts_row(0, row));
        }
        assert(columns[column + 1] == Expression::Column(source));
        projected_have(rows, columns, source, column + 1, is_text_or_null());
    }
    projected_are_wide(rows, columns);
}

/// The dates that are read have a key and a year.
proof fn read_dates_are_date_rows(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|row: Row| #[trigger] rows_of_tables(tables@)[2].count(row) > 0 ==> accepts_row(2, row),
    ensures
        are_date_rows(read_dates(rows_of_tables(tables@))),
{
    let rows = rows_of_tables(tables@)[2];
    let columns = read_columns(date_columns());
    assert forall|read: Row| #[trigger] project(rows, columns).count(read) > 0 implies is_date_row(
        read,
    ) by {
        projected_row_has_a_source(rows, columns, read);
        let row = choose|row: Row| #[trigger]
            rows.count(row) > 0 && evaluate_each(columns, row) == read;
        assert(accepts_row(2, row));
        assert(columns[0] == Expression::Column(0) && columns[1] == Expression::Column(6));
        assert(read[0] == row[0] && read[1] == row[6]);
    }
}

/// What the plan reads has the columns and the values that pivot says it has.
pub proof fn read_rows_are_typed(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        are_read_rows_typed(rows_of_tables(tables@)),
{
    let all_tables = rows_of_tables(tables@);
    table_rows_are_accepted(tables, 0);
    table_rows_are_accepted(tables, 2);
    customers_have_text_names(tables);
    read_dates_are_date_rows(tables);
    assert forall|kind: int| 0 <= kind < 3 implies are_sale_rows(#[trigger] read_sales(all_tables, kind)) by {
        let table = 3 * kind + 1;
        assert(accepts_table_types(table, tables[table].column_types()));
        assert(pick_columns(tables[table].column_types(), sale_columns(kind)) =~= sale_types());
        read_sales_are_sale_rows(&*tables[table], sale_columns(kind));
        assert(all_tables[table] == table_rows(tables[table].rows_by_row_group()));
    }
}

} // verus!
