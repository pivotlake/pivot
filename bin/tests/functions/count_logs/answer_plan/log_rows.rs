//! The rows that are counted, and what the plan does with them.

use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use super::time_range::{TimeRange};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::column_value::{ColumnValue, Microseconds, is_null_or};
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::has_readable_columns;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use planner::types::Type;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the row has a time and a service, either of which can be NULL.
pub open spec fn is_log_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<Microseconds>(row, 0)
    &&& is_null_or::<&[u8]>(row, 1)
}

/// The types of the time and the service.
pub open spec fn log_row_types() -> Seq<Type> {
    seq![Type::Timestamp, Type::Utf8]
}

/// Whether the columns of the table that are read have these types.
pub open spec fn has_log_types(column_types: Seq<Type>) -> bool {
    &&& has_readable_columns(column_types, scanned_columns())
    &&& pick_columns(column_types, scanned_columns()) == log_row_types()
}

/// The service of a log row, and nothing else.
pub open spec fn only_service() -> Seq<Expression> {
    read_columns(seq![1usize])
}

/// `count(*)`
pub open spec fn count_star() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

/// Whether every row of the table has a service and a time in the columns that are read.
pub open spec fn is_log_table(table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> {
            &&& (#[trigger] table[row_group][i]).len() == 3
            &&& is_null_or::<Microseconds>(table[row_group][i], 2)
            &&& is_null_or::<&[u8]>(table[row_group][i], 1)
        }
}

/// The columns with the time and the service.
pub open spec fn scanned_columns() -> Seq<usize> {
    seq![2usize, 1]
}

pub proof fn scanned_rows_are_log_rows(table: Seq<Seq<Row>>)
    requires
        is_log_table(table),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, scanned_columns()).count(row) > 0 ==> is_log_row(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, scanned_columns()).count(row) > 0 implies is_log_row(row) by {
        scanned_rows_are_from_the_table(table, scanned_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                scanned_columns(),
            );
        let whole = table[row_group][i];
        assert(row[0] == whole[2]);
        assert(row[1] == whole[1]);
    }
}

/// The time and the service of the log rows in `range`.
pub open spec fn rows_in_range(table: Seq<Seq<Row>>, range: TimeRange) -> Rows {
    rows_with_columns(table, scanned_columns()).filter(|row: Row| range.contains_row(row))
}

/// Counting these rows is what a plan does.
pub proof fn plan_counts_the_rows_in_range(
    table: Seq<Seq<Row>>,
    conditions: Seq<Expression>,
    range: TimeRange,
)
    requires
        is_log_table(table),
        forall|row: Row|
            is_log_row(row) ==> #[trigger] passes_all(conditions, row) == range.contains_row(row),
    ensures
        project(
            aggregate(
                project(
                    filter(
                        project(
                            table_rows(table),
                            seq![Expression::Column(2), Expression::Column(1)],
                        ),
                        conditions,
                    ),
                    seq![Expression::Column(1)],
                ),
                seq![Expression::Column(0)],
                count_star(),
            ),
            seq![Expression::Column(0), Expression::Column(1)],
        ) == aggregate(
            project(rows_in_range(table, range), only_service()),
            read_columns(seq![0usize]),
            count_star(),
        ),
{
    let scanned = rows_with_columns(table, scanned_columns());
    a_scan_is_a_projection(table, scanned_columns());
    assert(read_columns(scanned_columns()) =~= seq![Expression::Column(2), Expression::Column(1)]);
    scanned_rows_are_log_rows(table);
    let counted = rows_in_range(table, range);
    assert forall|row: Row| #[trigger] scanned.count(row) > 0 implies passes_all(conditions, row)
        == range.contains_row(row) by {
        assert(is_log_row(row));
    }
    assert(counted =~= filter(scanned, conditions));
    let groups = read_columns(seq![0usize]);
    assert(only_service() =~= seq![Expression::Column(1)]);
    assert(groups =~= seq![Expression::Column(0)]);
    let output = aggregate(project(counted, only_service()), groups, count_star());
    let both = seq![Expression::Column(0), Expression::Column(1)];
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies evaluate_each(both, row)
        == row by {
        assert(row.len() == 2);
        assert(evaluate_each(both, row) =~= row);
    }
    all_columns_are_the_row(output, both);
}

} // verus!
