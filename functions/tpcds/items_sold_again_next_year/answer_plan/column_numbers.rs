//! Columns that hold whole numbers of 32 bits, like the keys that tables are joined on.
//!
//! A join on equal columns matches two values if the comparison of the plan says that they are
//! equal. For two numbers that means they are the same value, so what is known of one of them
//! is known of the other: a row that a scan left out, because its key is the key of no row of a
//! chain, has no match among rows whose keys are values of that chain.
//!
//! - `has_numbers_in` says that a column of some rows holds such numbers or NULL, and the
//!   lemmas after it say so for the rows of a scan, a filter with a projection, a join and an
//!   aggregate,
//! - `has_values_of_keys` says that every row has in a column the very value that a row of
//!   `keys` has in its key column, and `joined_rows_have_values_of_keys` says so for a join.

use super::group_lost_rows::{
    aggregate_returns_row_of_each_group, find_source_of_projected_row, row_of_group,
};
use super::kit_join::values_match;
use super::kit_lost_rows::find_pair_of_joined_row;
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, scanned_rows_are_from_the_table,
};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_types, rows_have_their_types};
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether every row has NULL or a whole number of 32 bits in `column`.
pub open spec fn has_numbers_in(rows: Rows, column: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_null_or::<i32>(row, column)
}

/// Two numbers that a join on equal columns matches are the same value.
pub proof fn matching_numbers_are_the_same(row: Row, column: int, other: Row, other_column: int)
    requires
        is_null_or::<i32>(row, column),
        is_null_or::<i32>(other, other_column),
        values_match(row[column], other[other_column]),
    ensures
        row[column] == other[other_column],
{
}

/// The rows of a scan have numbers in a column that the table has as whole numbers of 32 bits.
pub proof fn scanned_column_has_numbers(table: &ParquetTable, columns: Seq<usize>, place: int)
    requires
        has_columns(table.column_types(), columns),
        0 <= place < columns.len(),
        table.column_types()[columns[place] as int] == Type::Int32,
    ensures
        has_numbers_in(
            project(table_rows(table.rows_by_row_group()), read_columns(columns)),
            place,
        ),
{
    let groups = table.rows_by_row_group();
    let rows = project(table_rows(groups), read_columns(columns));
    a_scan_is_a_projection(groups, columns);
    rows_have_their_types(table);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies is_null_or::<i32>(
        row,
        place,
    ) by {
        scanned_rows_are_from_the_table(groups, columns, row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < groups.len() && 0 <= i < groups[row_group].len() && row
                == pick_columns(#[trigger] groups[row_group][i], columns);
        let source = groups[row_group][i];
        let column = columns[place] as int;
        assert(has_types(source, table.column_types()));
        assert(is_null_or_value(source, column, table.column_types()[column]));
        assert(is_null_or::<i32>(source, column));
        assert(row[place] == source[column]);
    }
}

/// A filter and a projection keep the numbers of a column that the projection copies.
pub proof fn selected_rows_have_numbers(
    rows: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    column: int,
    place: int,
)
    requires
        has_numbers_in(rows, column),
        0 <= place < outputs.len(),
        outputs[place] == Expression::Column(column),
    ensures
        has_numbers_in(project(filter(rows, conditions), outputs), place),
{
    let selected = project(filter(rows, conditions), outputs);
    assert forall|row: Row| #[trigger] selected.count(row) > 0 implies is_null_or::<i32>(
        row,
        place,
    ) by {
        let source = find_source_of_projected_row(filter(rows, conditions), outputs, row);
        assert(rows.count(source) > 0);
        assert(row[place] == evaluate(outputs[place], source));
        assert(is_null_or::<i32>(source, column));
    }
}

/// The rows of a join have numbers in a column that the join copies from a column of the pair
/// that holds numbers.
pub proof fn joined_rows_have_numbers(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    column: int,
    place: int,
)
    requires
        forall|row: Row, other: Row|
            #![trigger rows.count(row), others.count(other)]
            rows.count(row) > 0 && others.count(other) > 0 ==> is_null_or::<i32>(
                row + other,
                column,
            ),
        0 <= place < outputs.len(),
        outputs[place] == Expression::Column(column),
    ensures
        has_numbers_in(project(filter(product(rows, others), conditions), outputs), place),
{
    let joined = project(filter(product(rows, others), conditions), outputs);
    assert forall|row: Row| #[trigger] joined.count(row) > 0 implies is_null_or::<i32>(
        row,
        place,
    ) by {
        let pair = find_pair_of_joined_row(rows, others, conditions, outputs, row);
        assert(row[place] == evaluate(outputs[place], pair.0 + pair.1));
        assert(is_null_or::<i32>(pair.0 + pair.1, column));
    }
}

/// The groups of an aggregate have numbers in a key that is a column of numbers.
pub proof fn group_keys_have_numbers(
    rows: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    column: int,
    place: int,
)
    requires
        has_numbers_in(rows, column),
        0 <= place < groups.len(),
        groups[place] == Expression::Column(column),
    ensures
        has_numbers_in(aggregate(rows, groups, functions), place),
{
    let grouped = aggregate(rows, groups, functions);
    assert forall|row: Row| #[trigger] grouped.count(row) > 0 implies is_null_or::<i32>(
        row,
        place,
    ) by {
        aggregate_returns_row_of_each_group(rows, groups, functions, row);
        let source = choose|source: Row|
            #![trigger rows.count(source)]
            rows.count(source) > 0 && row == row_of_group(
                rows,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        assert(key[place] == evaluate(groups[place], source));
        assert(row[place] == key[place]);
        assert(is_null_or::<i32>(source, column));
    }
}

/// Whether a row of `keys` has `value` in `key_column`.
pub open spec fn is_value_of_a_key(value: Value, keys: Rows, key_column: int) -> bool {
    exists|key: Row| #[trigger] keys.count(key) > 0 && key[key_column] == value
}

/// Whether every row has in `column` the value that a row of `keys` has in `key_column`.
pub open spec fn has_values_of_keys(rows: Rows, column: int, keys: Rows, key_column: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> is_value_of_a_key(row[column], keys, key_column)
}

/// A value that a join matches with the value of a key is equal to a key, as a scan that only
/// reads the rows with a key asks.
pub proof fn match_of_a_key_value_has_a_key(
    value: Value,
    matched: Value,
    keys: Rows,
    key_column: int,
)
    requires
        is_value_of_a_key(matched, keys, key_column),
        values_match(value, matched) || values_match(matched, value),
    ensures
        is_equal_to_a_key(value, keys, key_column),
{
    let key = choose|key: Row| #[trigger] keys.count(key) > 0 && key[key_column] == matched;
    assert(keys.count(key) > 0 && are_equal(key[key_column], value));
}

/// The rows of a join have values of keys in a column that the join copies, if every pair
/// that passes its conditions has one there.
pub proof fn joined_rows_have_values_of_keys(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    column: int,
    place: int,
    keys: Rows,
    key_column: int,
)
    requires
        forall|row: Row, other: Row|
            #![trigger rows.count(row), others.count(other)]
            rows.count(row) > 0 && others.count(other) > 0 && passes_all(conditions, row + other)
                ==> is_value_of_a_key((row + other)[column], keys, key_column),
        0 <= place < outputs.len(),
        outputs[place] == Expression::Column(column),
    ensures
        has_values_of_keys(
            project(filter(product(rows, others), conditions), outputs),
            place,
            keys,
            key_column,
        ),
{
    let joined = project(filter(product(rows, others), conditions), outputs);
    assert forall|row: Row| #[trigger] joined.count(row) > 0 implies is_value_of_a_key(
        row[place],
        keys,
        key_column,
    ) by {
        let pair = find_pair_of_joined_row(rows, others, conditions, outputs, row);
        assert(row[place] == evaluate(outputs[place], pair.0 + pair.1));
    }
}

} // verus!
