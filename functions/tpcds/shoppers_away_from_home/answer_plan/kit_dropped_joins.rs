//! Joins that a scan has done already: a plan joins the rows of a big table with small chains
//! on `column = key` and takes nothing from a chain but that key, one join after the other. A
//! scan that only sends the rows with a key of each chain, and that has seen each key of a chain
//! once (`page_select_for_plan::select_rows_with_distinct_keys`), sends the rows of the last of
//! these joins, up to the order of their columns. The plan then picks the columns of the last
//! join from the scanned rows, and has no join.
//!
//! The lemmas follow the joins of the plan. Each says that a join returns some columns of the
//! rows that have a key: `first_key_join_reads_columns` for the join of the table's rows,
//! `next_key_join_reads_columns` for a join of what an earlier join returned. Both are for a
//! join as `kit_join::join_on_equal_columns` writes it, on one column, that keeps columns of the
//! row and then the key. `join_of_read_rows_with_distinct_keys` is the same for any expressions.
//! `rows_with_three_keys` says that the rows left after three such joins are the rows that the
//! scan sends.

use super::kit_distinct_keys::{
    columns_of_row_with_key, has_each_key_once, join_with_distinct_keys_reads_the_rows,
    one_row_is_joined_with_its_key, rows_with_a_key, rows_with_a_key_are_read_one_by_one,
};
use super::kit_join::{columns_are_kept, equal_columns, joined_columns};
use super::kit_join_order::{
    for_each_row_creates_the_same, for_each_row_of_created, for_each_row_of_one, matches_of,
    read_row, rows_are_joined_one_by_one, rows_are_projected_one_by_one,
};
use super::kit_joined_keys::has_equal_columns;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{
    evaluate_each, filter, for_each_row, project, read_columns,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// What a join with `keys` makes of the values of `columns` on one row.
spec fn join_of_read_row(
    columns: Seq<Expression>,
    keys: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
) -> spec_fn(Row) -> Rows {
    |row: Row| for_each_row(read_row(columns)(row), matches_of(keys, conditions, outputs))
}

/// What the join makes of the values of `columns` on one row and all the keys: the values of
/// `next_columns` on the row if it has a key, once, and nothing otherwise.
proof fn one_read_row_is_joined_with_its_key(
    row: Row,
    columns: Seq<Expression>,
    keys: Rows,
    (column, source_column, key_column): (int, int, int),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    next_columns: Seq<Expression>,
)
    requires
        has_each_key_once(keys, key_column),
        0 <= column < columns.len(),
        columns[column] == Expression::Column(source_column),
        conditions == seq![has_equal_columns(column, columns.len() as int, key_column)],
        is_null_or::<i32>(row, source_column),
        forall|other: Row| #[trigger]
            keys.count(other) > 0 && other[key_column] == row[source_column] ==> evaluate_each(
                outputs,
                evaluate_each(columns, row) + other,
            ) == evaluate_each(next_columns, row),
    ensures
        join_of_read_row(columns, keys, conditions, outputs)(row) == columns_of_row_with_key(
            source_column,
            keys,
            key_column,
            next_columns,
        )(row),
{
    let read = evaluate_each(columns, row);
    let result = evaluate_each(next_columns, row);
    let constants = result.map_values(|value: Value| Expression::Constant(value));
    assert(evaluate_each(constants, read) =~= result);
    assert(read[column] == row[source_column]);
    assert(is_null_or::<i32>(read, column));
    for_each_row_of_one(read, matches_of(keys, conditions, outputs));
    one_row_is_joined_with_its_key(read, keys, (column, key_column), conditions, outputs, constants);
}

/// A join of rows that were read from `rows` with `columns`, on `column = key_column` with keys
/// that are there once each, returns the rows that have a key, each once: `next_columns` has on
/// a row of `rows` what `outputs` has on its values of `columns` and its key. Column `column`
/// of the join's input is column `source_column` of `rows`.
pub proof fn join_of_read_rows_with_distinct_keys(
    rows: Rows,
    columns: Seq<Expression>,
    keys: Rows,
    (column, source_column, key_column): (int, int, int),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    next_columns: Seq<Expression>,
)
    requires
        has_each_key_once(keys, key_column),
        0 <= column < columns.len(),
        columns[column] == Expression::Column(source_column),
        conditions == seq![has_equal_columns(column, columns.len() as int, key_column)],
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_null_or::<i32>(row, source_column),
        forall|row: Row, other: Row|
            #![trigger rows.count(row), keys.count(other)]
            rows.count(row) > 0 && keys.count(other) > 0 && other[key_column] == row[source_column]
                ==> evaluate_each(outputs, evaluate_each(columns, row) + other) == evaluate_each(
                next_columns,
                row,
            ),
    ensures
        project(filter(product(project(rows, columns), keys), conditions), outputs) == project(
            rows_with_a_key(rows, source_column, keys, key_column),
            next_columns,
        ),
{
    let join = matches_of(keys, conditions, outputs);
    let join_read = join_of_read_row(columns, keys, conditions, outputs);
    let read_kept = columns_of_row_with_key(source_column, keys, key_column, next_columns);
    rows_are_projected_one_by_one(rows, columns);
    rows_are_joined_one_by_one(project(rows, columns), keys, conditions, outputs);
    for_each_row_of_created(rows, read_row(columns), join, join_read);
    assert forall|row: Row| rows.count(row) > 0 implies #[trigger] join_read(row) == read_kept(
        row,
    ) by {
        assert forall|other: Row| #[trigger]
            keys.count(other) > 0 && other[key_column] == row[source_column] implies evaluate_each(
            outputs,
            evaluate_each(columns, row) + other,
        ) == evaluate_each(next_columns, row) by {}
        one_read_row_is_joined_with_its_key(
            row,
            columns,
            keys,
            (column, source_column, key_column),
            conditions,
            outputs,
            next_columns,
        );
    }
    for_each_row_creates_the_same(rows, join_read, read_kept);
    rows_with_a_key_are_read_one_by_one(rows, source_column, keys, key_column, next_columns);
}

/// The join of a row with its key, which keeps `kept` of the row and then the key, returns the
/// row's own values of `kept` and of `column`.
proof fn kept_columns_and_key_are_of_the_row(row: Row, key: Row, column: usize, kept: Seq<usize>)
    requires
        column < row.len(),
        has_columns(row, kept),
        key.len() > 0,
        key[0] == row[column as int],
    ensures
        evaluate_each(joined_columns(kept, row.len() as int, seq![0usize]), row + key)
            == evaluate_each(read_columns(kept + seq![column]), row),
{
    let key_column = seq![0usize];
    assert(key_column[0] == 0);
    columns_are_kept(row, key, kept, key_column);
    let read = evaluate_each(read_columns(kept + seq![column]), row);
    let joined = pick_columns(row, kept) + pick_columns(key, key_column);
    assert(joined.len() == read.len());
    assert forall|i: int| 0 <= i < read.len() implies joined[i] == read[i] by {
        if i < kept.len() {
            assert((kept + seq![column])[i] == kept[i]);
        } else {
            assert((kept + seq![column])[i] == column);
        }
    }
    assert(joined =~= read);
}

/// The first join of a plan that only checks keys: the join of `rows`, which have `width`
/// columns, with `keys` on `column = key`, which keeps `kept` of a row and then the key,
/// returns `kept` and `column` of the rows that have a key, if each key is there once.
pub proof fn first_key_join_reads_columns(
    rows: Rows,
    width: int,
    keys: Rows,
    column: usize,
    kept: Seq<usize>,
)
    requires
        has_each_key_once(keys, 0),
        column < width,
        forall|i: int| 0 <= i < kept.len() ==> #[trigger] kept[i] < width,
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> row.len() == width && is_null_or::<i32>(row, column as int),
    ensures
        project(
            filter(product(rows, keys), equal_columns(seq![column], width, seq![0usize])),
            joined_columns(kept, width, seq![0usize]),
        ) == project(
            rows_with_a_key(rows, column as int, keys, 0),
            read_columns(kept + seq![column]),
        ),
{
    let conditions = equal_columns(seq![column], width, seq![0usize]);
    let outputs = joined_columns(kept, width, seq![0usize]);
    let columns = read_columns(kept + seq![column]);
    assert(conditions =~= seq![has_equal_columns(column as int, width, 0)]);
    assert forall|row: Row, other: Row|
        #![trigger rows.count(row), keys.count(other)]
        rows.count(row) > 0 && keys.count(other) > 0 && other[0] == row[column as int]
            implies evaluate_each(outputs, row + other) == evaluate_each(columns, row) by {
        assert(is_null_or::<i32>(other, 0));
        kept_columns_and_key_are_of_the_row(row, other, column, kept);
    }
    join_with_distinct_keys_reads_the_rows(
        rows,
        keys,
        (column as int, 0),
        width,
        conditions,
        outputs,
        columns,
    );
}

/// A later join of a plan that only checks keys: its input is `columns` of `rows`, which an
/// earlier join returned. The join with `keys` on `column = key`, which keeps `kept` of its
/// input and then the key, returns of the rows that have a key the columns that `kept` and
/// `column` are in `rows`, if each key is there once.
pub proof fn next_key_join_reads_columns(
    rows: Rows,
    width: int,
    columns: Seq<usize>,
    keys: Rows,
    column: usize,
    kept: Seq<usize>,
)
    requires
        has_each_key_once(keys, 0),
        column < columns.len(),
        has_columns(columns, kept),
        forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < width,
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> row.len() == width && is_null_or::<i32>(
                row,
                columns[column as int] as int,
            ),
    ensures
        project(
            filter(
                product(project(rows, read_columns(columns)), keys),
                equal_columns(seq![column], columns.len() as int, seq![0usize]),
            ),
            joined_columns(kept, columns.len() as int, seq![0usize]),
        ) == project(
            rows_with_a_key(rows, columns[column as int] as int, keys, 0),
            read_columns(pick_columns(columns, kept) + seq![columns[column as int]]),
        ),
{
    let read = read_columns(columns);
    let conditions = equal_columns(seq![column], columns.len() as int, seq![0usize]);
    let outputs = joined_columns(kept, columns.len() as int, seq![0usize]);
    let source_column = columns[column as int];
    let next_columns = read_columns(pick_columns(columns, kept) + seq![source_column]);
    assert(conditions =~= seq![has_equal_columns(column as int, read.len() as int, 0)]);
    assert(read[column as int] == Expression::Column(source_column as int));
    assert forall|row: Row, other: Row|
        #![trigger rows.count(row), keys.count(other)]
        rows.count(row) > 0 && keys.count(other) > 0 && other[0] == row[source_column as int]
            implies evaluate_each(outputs, evaluate_each(read, row) + other) == evaluate_each(
        next_columns,
        row,
    ) by {
        assert(is_null_or::<i32>(other, 0));
        let read_row = evaluate_each(read, row);
        assert(read_row[column as int] == row[source_column as int]);
        kept_columns_and_key_are_of_the_row(read_row, other, column, kept);
        let again = evaluate_each(read_columns(kept + seq![column]), read_row);
        assert(again.len() == next_columns.len());
        assert forall|i: int| 0 <= i < again.len() implies again[i] == evaluate_each(
            next_columns,
            row,
        )[i] by {
            if i < kept.len() {
                assert((kept + seq![column])[i] == kept[i]);
                assert((pick_columns(columns, kept) + seq![source_column])[i] == columns[kept[i] as int]);
                assert(read_row[kept[i] as int] == row[columns[kept[i] as int] as int]);
            } else {
                assert((kept + seq![column])[i] == column);
                assert((pick_columns(columns, kept) + seq![source_column])[i] == source_column);
            }
        }
        assert(again =~= evaluate_each(next_columns, row));
    }
    join_of_read_rows_with_distinct_keys(
        rows,
        read,
        keys,
        (column as int, source_column as int, 0),
        conditions,
        outputs,
        next_columns,
    );
}

/// The rows that a scan with three filters sends are the rows that are left after three joins
/// that each keep the rows with a key of one chain, in whichever order the plan has the joins:
/// `first`, `second` and `third` are the filters of the first, second and third join.
pub proof fn rows_with_three_keys(
    all: Rows,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
    (first, second, third): (int, int, int),
)
    requires
        key_rows.len() == 3,
        key_columns.len() == 3,
        filter_columns.len() == 3,
        0 <= first < 3 && 0 <= second < 3 && 0 <= third < 3,
        first != second && first != third && second != third,
    ensures
        rows_with_keys(all, key_rows, key_columns, filter_columns) == rows_with_a_key(
            rows_with_a_key(
                rows_with_a_key(
                    all,
                    filter_columns[first] as int,
                    key_rows[first],
                    key_columns[first] as int,
                ),
                filter_columns[second] as int,
                key_rows[second],
                key_columns[second] as int,
            ),
            filter_columns[third] as int,
            key_rows[third],
            key_columns[third] as int,
        ),
{
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let has_key = |row: Row, f: int|
        is_equal_to_a_key(row[filter_columns[f] as int], key_rows[f], key_columns[f] as int);
    assert forall|row: Row|
        #[trigger] is_lost(row) == !(has_key(row, first) && has_key(row, second) && has_key(
            row,
            third,
        )) by {
        if is_lost(row) {
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    row[filter_columns[f] as int],
                    #[trigger] key_rows[f],
                    key_columns[f] as int,
                );
            assert(f == first || f == second || f == third);
        } else {
            assert(has_key(row, first)) by {
                let _ = key_rows[first];
            }
            assert(has_key(row, second)) by {
                let _ = key_rows[second];
            }
            assert(has_key(row, third)) by {
                let _ = key_rows[third];
            }
        }
    }
    let with_first = rows_with_a_key(
        all,
        filter_columns[first] as int,
        key_rows[first],
        key_columns[first] as int,
    );
    let with_second = rows_with_a_key(
        with_first,
        filter_columns[second] as int,
        key_rows[second],
        key_columns[second] as int,
    );
    let with_third = rows_with_a_key(
        with_second,
        filter_columns[third] as int,
        key_rows[third],
        key_columns[third] as int,
    );
    let sent = rows_with_keys(all, key_rows, key_columns, filter_columns);
    assert forall|row: Row| sent.count(row) == with_third.count(row) by {
        assert(is_lost(row) == !(has_key(row, first) && has_key(row, second) && has_key(
            row,
            third,
        )));
    }
    assert(sent =~= with_third);
}

} // verus!
