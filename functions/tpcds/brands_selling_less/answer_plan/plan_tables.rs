//! What is read of the tables of the plan: which columns of which table for each kind of sale
//! and of return, that pivot knows enough of them to read them, and that the plan makes its
//! details of what is read.

use super::chunk_chains::{
    date_positions, dates_of, have_items_and_dates, item_positions, items_of, reads_date,
    reads_item, reads_kind,
};
use super::kind_details::{are_typed_dates, are_typed_items};
use super::plan_parts::{
    catalog_return_columns, catalog_sale_columns, date_columns, details_of_kind, details_of_plan,
    item_columns, store_return_columns, store_sale_columns, web_return_columns, web_sale_columns,
};
use super::plan_values::query_of;
use super::read_rows::{is_read_row, types_of};
use super::routed_rows::{are_read, table_of_kind};
use super::scanned_rows::{has_rows_of, scanned_rows_are_read_rows};
use super::sources::{Sources, details_of, kind_details};
use super::tables::{date_types, is_date_row, is_item_row, item_types};
use crate::{accepts_row, accepts_table_types};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The number of the table of a kind: the sales in the catalog, in a store and on the web, and
/// then their returns.
pub open spec fn table_number(kind: int) -> int {
    if kind == 0 {
        0
    } else if kind == 1 {
        4
    } else if kind == 2 {
        8
    } else if kind == 3 {
        3
    } else if kind == 4 {
        7
    } else {
        11
    }
}

/// The columns that are read of a kind: of a sale its item, the key of its date, its order,
/// its quantity and its price, and of a return its order, its item, its quantity and its
/// amount.
pub open spec fn columns_of_kind(kind: int) -> Seq<usize> {
    if kind == 0 {
        seq![15, 0, 17, 18, 23]
    } else if kind == 1 {
        seq![2, 0, 9, 10, 15]
    } else if kind == 2 {
        seq![3, 0, 17, 18, 23]
    } else if kind == 3 {
        seq![16, 2, 17, 18]
    } else if kind == 4 {
        seq![9, 2, 10, 11]
    } else {
        seq![13, 2, 14, 15]
    }
}

/// Whether pivot knows of every row of a table what it knows of the rows of table `number`.
pub open spec fn accepts_all(number: int, table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
            number,
            #[trigger] table[row_group][i],
        )
}

/// The columns of a kind can be read of its table, and have what the operators expect.
pub proof fn kind_can_be_read(kind: int, types: Seq<Type>, table: Seq<Seq<Row>>)
    requires
        0 <= kind < 6,
        accepts_table_types(table_number(kind), types),
        accepts_all(table_number(kind), table),
    ensures
        has_readable_columns(types, columns_of_kind(kind)),
        pick_columns(types, columns_of_kind(kind)) == types_of(kind),
        has_rows_of(table, columns_of_kind(kind), reads_kind(kind)),
        kind < 3 ==> columns_of_kind(kind)[1] == 0,
{
    let columns = columns_of_kind(kind);
    assert(pick_columns(types, columns) =~= types_of(kind));
    assert forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies reads_kind(kind)(
        pick_columns(#[trigger] table[row_group][i], columns),
    ) by {
        let row = table[row_group][i];
        assert(accepts_row(table_number(kind), row));
        let picked = pick_columns(row, columns);
        assert(is_read_row(kind, picked));
    }
}

/// The columns of the items and the dates can be read of their tables.
pub proof fn items_and_dates_can_be_read(item_table: &ParquetTable, date_table: &ParquetTable)
    requires
        accepts_table_types(1, item_table.column_types()),
        accepts_all(1, item_table.rows_by_row_group()),
        accepts_table_types(2, date_table.column_types()),
        accepts_all(2, date_table.rows_by_row_group()),
    ensures
        have_items_and_dates(item_table, date_table),
        are_typed_items(items_of(item_table.rows_by_row_group())),
        are_typed_dates(dates_of(date_table.rows_by_row_group())),
{
    let items = item_table.rows_by_row_group();
    let dates = date_table.rows_by_row_group();
    assert(pick_columns(item_table.column_types(), item_positions()) =~= item_types());
    assert(pick_columns(date_table.column_types(), date_positions()) =~= date_types());
    assert forall|row_group: int, i: int|
        0 <= row_group < items.len() && 0 <= i < items[row_group].len() implies reads_item()(
        pick_columns(#[trigger] items[row_group][i], item_positions()),
    ) by {
        assert(accepts_row(1, items[row_group][i]));
        assert(is_item_row(pick_columns(items[row_group][i], item_positions())));
    }
    assert forall|row_group: int, i: int|
        0 <= row_group < dates.len() && 0 <= i < dates[row_group].len() implies reads_date()(
        pick_columns(#[trigger] dates[row_group][i], date_positions()),
    ) by {
        assert(accepts_row(2, dates[row_group][i]));
        assert(is_date_row(pick_columns(dates[row_group][i], date_positions())));
    }
    scanned_rows_are_read_rows(items, item_positions(), reads_item());
    scanned_rows_are_read_rows(dates, date_positions(), reads_date());
    super::chunk_rows::tables_are_typed(items_of(items), dates_of(dates));
}

/// What is read of a kind of sale or return.
pub open spec fn rows_of_table(row_groups: Seq<Seq<Seq<Row>>>, kind: int) -> Rows {
    rows_with_columns(row_groups[table_number(kind)], columns_of_kind(kind))
}

/// What is read of the sales and the returns of all kinds.
pub open spec fn tables_of_plan(row_groups: Seq<Seq<Seq<Row>>>) -> Sources {
    Sources {
        sales: Seq::new(3, |kind: int| rows_of_table(row_groups, kind)),
        returns: Seq::new(3, |kind: int| rows_of_table(row_groups, kind + 3)),
    }
}

/// The sales and the returns have what the operators expect.
pub proof fn tables_of_plan_are_read(row_groups: Seq<Seq<Seq<Row>>>)
    requires
        row_groups.len() == 12,
        forall|kind: int|
            0 <= kind < 6 ==> accepts_all(
                table_number(kind),
                #[trigger] row_groups[table_number(kind)],
            ),
    ensures
        are_read(tables_of_plan(row_groups)),
        forall|kind: int|
            0 <= kind < 6 ==> #[trigger] table_of_kind(tables_of_plan(row_groups), kind)
                == rows_of_table(row_groups, kind),
{
    let tables = tables_of_plan(row_groups);
    assert forall|kind: int| 0 <= kind < 6 implies #[trigger] table_of_kind(tables, kind)
        == rows_of_table(row_groups, kind) by {}
    assert forall|kind: int, row: Row|
        0 <= kind < 6 && #[trigger] table_of_kind(tables, kind).count(row) > 0 implies is_read_row(
        kind,
        row,
    ) by {
        let table = row_groups[table_number(kind)];
        assert(accepts_all(table_number(kind), table));
        assert(has_rows_of(table, columns_of_kind(kind), reads_kind(kind))) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies reads_kind(
                kind,
            )(pick_columns(#[trigger] table[row_group][i], columns_of_kind(kind))) by {
                assert(accepts_row(table_number(kind), table[row_group][i]));
                assert(is_read_row(kind, pick_columns(table[row_group][i], columns_of_kind(kind))));
            }
        }
        scanned_rows_are_read_rows(table, columns_of_kind(kind), reads_kind(kind));
        assert(reads_kind(kind)(row));
    }
}

/// The details of one kind of sale are what the plan makes of the tables of that kind.
proof fn details_of_one_kind_are_those_of_plan(
    row_groups: Seq<Seq<Seq<Row>>>,
    tables: Seq<Rows>,
    constants: Row,
    worker_count: int,
    kind: int,
)
    requires
        row_groups.len() == 12,
        tables.len() == 12,
        forall|t: int| 0 <= t < 12 ==> #[trigger] tables[t] == table_rows(row_groups[t]),
        0 <= kind < 3,
    ensures
        kind_details(
            query_of(constants, items_of(row_groups[1]), dates_of(row_groups[2]), worker_count),
            tables_of_plan(row_groups),
            kind,
        ) == details_of_kind(
            sql_semantics::sql::operator::project(
                tables[table_number(kind)],
                read_columns(columns_of_kind(kind)),
            ),
            sql_semantics::sql::operator::project(tables[1], item_columns()),
            sql_semantics::sql::operator::project(tables[2], date_columns()),
            sql_semantics::sql::operator::project(
                tables[table_number(kind + 3)],
                read_columns(columns_of_kind(kind + 3)),
            ),
            constants[0],
            constants[2 + 2 * kind],
            constants[3 + 2 * kind],
        ),
{
    a_scan_is_a_projection(row_groups[table_number(kind)], columns_of_kind(kind));
    a_scan_is_a_projection(row_groups[table_number(kind + 3)], columns_of_kind(kind + 3));
    a_scan_is_a_projection(row_groups[1], item_positions());
    a_scan_is_a_projection(row_groups[2], date_positions());
    assert(read_columns(item_positions()) =~= item_columns());
    assert(read_columns(date_positions()) =~= date_columns());
    assert(tables[table_number(kind)] == table_rows(row_groups[table_number(kind)]));
    assert(tables[table_number(kind + 3)] == table_rows(row_groups[table_number(kind + 3)]));
    assert(tables[1] == table_rows(row_groups[1]));
    assert(tables[2] == table_rows(row_groups[2]));
}

/// The details that are made of what is read are the details of the plan.
pub proof fn details_are_those_of_plan(
    row_groups: Seq<Seq<Seq<Row>>>,
    tables: Seq<Rows>,
    constants: Row,
    worker_count: int,
)
    requires
        row_groups.len() == 12,
        tables.len() == 12,
        forall|t: int| 0 <= t < 12 ==> #[trigger] tables[t] == table_rows(row_groups[t]),
        tables[5] == tables[1],
        tables[9] == tables[1],
        tables[6] == tables[2],
        tables[10] == tables[2],
    ensures
        details_of(
            query_of(constants, items_of(row_groups[1]), dates_of(row_groups[2]), worker_count),
            tables_of_plan(row_groups),
        ) == details_of_plan(tables, constants),
{
    details_of_one_kind_are_those_of_plan(row_groups, tables, constants, worker_count, 0);
    details_of_one_kind_are_those_of_plan(row_groups, tables, constants, worker_count, 1);
    details_of_one_kind_are_those_of_plan(row_groups, tables, constants, worker_count, 2);
    assert(read_columns(columns_of_kind(0)) =~= catalog_sale_columns());
    assert(read_columns(columns_of_kind(1)) =~= store_sale_columns());
    assert(read_columns(columns_of_kind(2)) =~= web_sale_columns());
    assert(read_columns(columns_of_kind(3)) =~= catalog_return_columns());
    assert(read_columns(columns_of_kind(4)) =~= store_return_columns());
    assert(read_columns(columns_of_kind(5)) =~= web_return_columns());
}

} // verus!
