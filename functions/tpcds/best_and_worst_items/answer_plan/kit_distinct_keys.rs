//! A join that only checks a key: the plan joins rows with a small chain on `column = key` and
//! takes nothing from the chain but that key. If the chain has each key once, the join returns
//! the rows that have a key, each once, with the key read from the row itself
//! (`join_with_distinct_keys_reads_the_rows`). A scan that only sends rows with a key has done
//! that work already, so a chain needs no join for it.
//!
//! Where the plan has other joins between the scan and the join that only checks a key, a proof
//! looks at one row at a time: `one_row_is_joined_with_its_key` says what that join makes of
//! one row and all the keys.
//!
//! Both lemmas are about values, not about SQL's comparison alone: they need the column of the rows
//! and the key column to hold numbers of 32 bits or NULL. `scanned_numbers_are_numbers` says
//! that of the rows of a table, and `has_each_key_once` says it of the keys.

use super::kit_join_order::{
    for_each_row_creates_the_same, for_each_row_of_both, for_each_row_of_one, match_of, matches_of,
    nothing_is_created, rows_are_joined_one_by_one, select_row,
};
use super::kit_joined_keys::has_equal_columns;
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_types, rows_have_their_types};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{
    evaluate_each, filter, for_each_row, passes_all, project, read_columns,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows that have the number `key` in `column`.
pub open spec fn rows_with_key(rows: Rows, column: int, key: int) -> Rows {
    rows.filter(|row: Row| row[column] == Value::Integer(key))
}

/// Whether `column` of every row is NULL or a number of 32 bits, and no two rows have the same
/// number there: a row that is there twice counts as two.
pub open spec fn has_each_key_once(rows: Rows, column: int) -> bool {
    &&& forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_null_or::<i32>(row, column)
    &&& forall|key: int| #[trigger] rows_with_key(rows, column, key).len() <= 1
}

/// The rows whose `column` is equal to what one of `keys` has in `key_column`.
pub open spec fn rows_with_a_key(rows: Rows, column: int, keys: Rows, key_column: int) -> Rows {
    rows.filter(|row: Row| is_equal_to_a_key(row[column], keys, key_column))
}

/// The values of `columns` on a row that has a key, and nothing for a row that has none.
pub open spec fn columns_of_row_with_key(
    column: int,
    keys: Rows,
    key_column: int,
    columns: Seq<Expression>,
) -> spec_fn(Row) -> Rows {
    |row: Row|
        if is_equal_to_a_key(row[column], keys, key_column) {
            Multiset::singleton(evaluate_each(columns, row))
        } else {
            Multiset::empty()
        }
}

/// A value that is NULL or a number of 32 bits is NULL or a whole number.
proof fn value_is_null_or_whole(row: Row, column: int)
    requires
        is_null_or::<i32>(row, column),
    ensures
        0 <= column < row.len(),
        row[column] is Null || row[column] is Integer,
{
    if row[column] != Value::Null {
        let value = choose|value: i32| #[trigger] value.sql_value() == row[column];
        assert(row[column] == Value::Integer(value as int));
    }
}

/// The columns of the rows with a key are the columns of each row that has one.
pub proof fn rows_with_a_key_are_read_one_by_one(
    rows: Rows,
    column: int,
    keys: Rows,
    key_column: int,
    columns: Seq<Expression>,
)
    ensures
        project(rows_with_a_key(rows, column, keys, key_column), columns) == for_each_row(
            rows,
            columns_of_row_with_key(column, keys, key_column, columns),
        ),
    decreases rows.len(),
{
    let create = columns_of_row_with_key(column, keys, key_column, columns);
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows_with_a_key(rows, column, keys, key_column) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        rows_with_a_key_are_read_one_by_one(rest, column, keys, key_column, columns);
        assert(rows =~= rest.insert(row));
        let kept = rows_with_a_key(rows, column, keys, key_column);
        let kept_of_rest = rows_with_a_key(rest, column, keys, key_column);
        if is_equal_to_a_key(row[column], keys, key_column) {
            assert(kept =~= kept_of_rest.insert(row));
            project_adds_a_row(kept_of_rest, columns, row);
            let read = evaluate_each(columns, row);
            assert(project(kept_of_rest, columns).insert(read) =~= project(kept_of_rest, columns).add(
                Multiset::singleton(read),
            ));
        } else {
            assert(kept =~= kept_of_rest);
            assert(for_each_row(rest, create).add(nothing) =~= for_each_row(rest, create));
        }
    }
}

/// A row and a row with a key pass `column = key_column` exactly if the row has a number there
/// and the key is the same number; and exactly then the two are equal as SQL compares them.
proof fn a_pair_is_joined_if_it_has_one_number(
    row: Row,
    other: Row,
    (column, key_column): (int, int),
    conditions: Seq<Expression>,
)
    requires
        conditions == seq![has_equal_columns(column, row.len() as int, key_column)],
        is_null_or::<i32>(row, column),
        is_null_or::<i32>(other, key_column),
    ensures
        passes_all(conditions, row + other) == (row[column] is Integer && other[key_column]
            == row[column]),
        are_equal(other[key_column], row[column]) == (row[column] is Integer && other[key_column]
            == row[column]),
{
    value_is_null_or_whole(row, column);
    value_is_null_or_whole(other, key_column);
    let pair = row + other;
    reveal_with_fuel(evaluate, 2);
    assert(pair[column] == row[column]);
    assert(pair[row.len() + key_column] == other[key_column]);
    assert(evaluate(conditions[0], pair) == compare(
        row[column],
        CompareType::Equal,
        other[key_column],
    ));
}

/// What the join makes of one row and all the keys: the columns of the row if it has a key,
/// once, and nothing otherwise.
pub proof fn one_row_is_joined_with_its_key(
    row: Row,
    keys: Rows,
    (column, key_column): (int, int),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
)
    requires
        has_each_key_once(keys, key_column),
        conditions == seq![has_equal_columns(column, row.len() as int, key_column)],
        is_null_or::<i32>(row, column),
        forall|other: Row| #[trigger]
            keys.count(other) > 0 && other[key_column] == row[column] ==> evaluate_each(
                outputs,
                row + other,
            ) == evaluate_each(columns, row),
    ensures
        for_each_row(keys, match_of(conditions, outputs, row)) == columns_of_row_with_key(
            column,
            keys,
            key_column,
            columns,
        )(row),
{
    let create = match_of(conditions, outputs, row);
    let nothing = Multiset::<Row>::empty();
    let value = row[column];
    let read = Multiset::singleton(evaluate_each(columns, row));
    assert forall|other: Row| #[trigger] keys.count(other) > 0 implies {
        &&& are_equal(other[key_column], value) == (value is Integer && other[key_column] == value)
        &&& create(other) == if value is Integer && other[key_column] == value {
            read
        } else {
            nothing
        }
    } by {
        a_pair_is_joined_if_it_has_one_number(row, other, (column, key_column), conditions);
        assert(create(other) == select_row(conditions, outputs, row + other));
    }
    if value is Integer {
        let key = value->Integer_0;
        let same = rows_with_key(keys, key_column, key);
        let others = keys.filter(|other: Row| other[key_column] != Value::Integer(key));
        assert(keys =~= same.add(others));
        for_each_row_of_both(same, others, create);
        assert forall|other: Row| others.count(other) > 0 implies #[trigger] create(other)
            == nothing by {
            assert(keys.count(other) > 0);
        }
        nothing_is_created(others, create);
        if same.len() == 0 {
            assert(same =~= nothing);
            assert forall|other: Row| #[trigger] keys.count(other) > 0 implies !are_equal(
                other[key_column],
                value,
            ) by {
                if other[key_column] == value {
                    assert(same.count(other) > 0);
                }
            }
            assert(nothing.add(nothing) =~= nothing);
        } else {
            let other = same.choose();
            assert(same.count(other) > 0);
            assert(same.len() == 1);
            let without = same.remove(other);
            assert(without.len() == 0);
            assert(without =~= nothing);
            assert(same =~= without.insert(other));
            assert(nothing.insert(other) =~= Multiset::singleton(other));
            assert(same =~= Multiset::singleton(other));
            for_each_row_of_one(other, create);
            assert(keys.count(other) > 0);
            assert(are_equal(other[key_column], value));
            assert(read.add(nothing) =~= read);
        }
    } else {
        nothing_is_created(keys, create);
    }
}

/// A join of `rows` with `keys` on `column = key_column`, where `keys` has each key once,
/// returns the rows that have a key, each once: `columns` has on a row what `outputs` has on
/// the row and its key, so it reads the key from the row itself.
pub proof fn join_with_distinct_keys_reads_the_rows(
    rows: Rows,
    keys: Rows,
    (column, key_column): (int, int),
    width: int,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
)
    requires
        has_each_key_once(keys, key_column),
        conditions == seq![has_equal_columns(column, width, key_column)],
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> row.len() == width && is_null_or::<i32>(row, column),
        forall|row: Row, other: Row|
            #![trigger rows.count(row), keys.count(other)]
            rows.count(row) > 0 && keys.count(other) > 0 && other[key_column] == row[column]
                ==> evaluate_each(outputs, row + other) == evaluate_each(columns, row),
    ensures
        project(filter(product(rows, keys), conditions), outputs) == project(
            rows_with_a_key(rows, column, keys, key_column),
            columns,
        ),
{
    let join = matches_of(keys, conditions, outputs);
    let read = columns_of_row_with_key(column, keys, key_column, columns);
    rows_are_joined_one_by_one(rows, keys, conditions, outputs);
    rows_with_a_key_are_read_one_by_one(rows, column, keys, key_column, columns);
    assert forall|row: Row| rows.count(row) > 0 implies #[trigger] join(row) == read(row) by {
        assert forall|other: Row| #[trigger]
            keys.count(other) > 0 && other[key_column] == row[column] implies evaluate_each(
            outputs,
            row + other,
        ) == evaluate_each(columns, row) by {
            assert(rows.count(row) > 0 && keys.count(other) > 0);
        }
        one_row_is_joined_with_its_key(
            row,
            keys,
            (column, key_column),
            conditions,
            outputs,
            columns,
        );
    }
    for_each_row_creates_the_same(rows, join, read);
}

/// The rows with a key of a projection are the projection of the rows with a key, if the column
/// with the key is read from `source_column` as it is.
pub proof fn rows_with_a_key_can_be_projected_later(
    rows: Rows,
    expressions: Seq<Expression>,
    (column, source_column): (int, int),
    keys: Rows,
    key_column: int,
)
    requires
        0 <= column < expressions.len(),
        expressions[column] == Expression::Column(source_column),
    ensures
        rows_with_a_key(project(rows, expressions), column, keys, key_column) == project(
            rows_with_a_key(rows, source_column, keys, key_column),
            expressions,
        ),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows_with_a_key(rows, source_column, keys, key_column) =~= nothing);
        assert(rows_with_a_key(project(rows, expressions), column, keys, key_column) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        rows_with_a_key_can_be_projected_later(
            rest,
            expressions,
            (column, source_column),
            keys,
            key_column,
        );
        assert(rows =~= rest.insert(row));
        project_adds_a_row(rest, expressions, row);
        let read = evaluate_each(expressions, row);
        reveal_with_fuel(evaluate, 1);
        assert(read[column] == row[source_column]);
        let kept = rows_with_a_key(rows, source_column, keys, key_column);
        let kept_of_rest = rows_with_a_key(rest, source_column, keys, key_column);
        let kept_after = rows_with_a_key(project(rows, expressions), column, keys, key_column);
        let kept_after_of_rest = rows_with_a_key(
            project(rest, expressions),
            column,
            keys,
            key_column,
        );
        if is_equal_to_a_key(row[source_column], keys, key_column) {
            assert(kept =~= kept_of_rest.insert(row));
            project_adds_a_row(kept_of_rest, expressions, row);
            assert(kept_after =~= kept_after_of_rest.insert(read));
        } else {
            assert(kept =~= kept_of_rest);
            assert(kept_after =~= kept_after_of_rest);
        }
    }
}

/// A row of a scan of `columns` of a table has one value for each column, and where the
/// column of the table has numbers of 32 bits, the value is such a number or NULL.
pub proof fn scanned_numbers_are_numbers(table: &ParquetTable, columns: Seq<usize>, row: Row)
    requires
        has_columns(table.column_types(), columns),
        project(table_rows(table.rows_by_row_group()), read_columns(columns)).count(row) > 0,
    ensures
        row.len() == columns.len(),
        forall|place: int|
            0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
                == Type::Int32 ==> is_null_or::<i32>(row, place),
{
    let groups = table.rows_by_row_group();
    a_scan_is_a_projection(groups, columns);
    scanned_rows_are_from_the_table(groups, columns, row);
    let (row_group, i) = choose|row_group: int, i: int|
        0 <= row_group < groups.len() && 0 <= i < groups[row_group].len() && row == pick_columns(
            #[trigger] groups[row_group][i],
            columns,
        );
    let source = groups[row_group][i];
    rows_have_their_types(table);
    assert(has_types(source, table.column_types()));
    assert forall|place: int|
        0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
            == Type::Int32 implies is_null_or::<i32>(row, place) by {
        let column = columns[place] as int;
        assert(row[place] == source[column]);
        assert(is_null_or_value(source, column, table.column_types()[column]));
        assert(is_null_or::<i32>(source, column));
        if source[column] != Value::Null {
            let value = choose|value: i32| #[trigger] value.sql_value() == source[column];
            assert(value.sql_value() == row[place]);
        }
    }
}

} // verus!
