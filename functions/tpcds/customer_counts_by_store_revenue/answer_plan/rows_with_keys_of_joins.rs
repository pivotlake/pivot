//! Joins that read a table of which a scan only sent the rows with the keys of the other
//! inputs. The joins return what they return for the whole table, because a row without such a
//! key is in no pair that passes `column = key column`:
//!
//! - `join_reads_second_rows_with_keys`: one join, whose second input is the table, with the
//!   keys of the first input,
//! - `joins_read_rows_with_both_keys`: two joins in a row, whose first input is the table, with
//!   the keys of the second input of each.

use super::kit_joined_keys::{
    first_of_pair_has_a_key, has_equal_columns, projected_row_has_all_columns,
    second_of_pair_has_a_key,
};
use super::kit_lost_rows::is_never_lost;
use super::lost_rows_of_both::{
    join_has_all_but, join_with_lost_has_all_but, rows_never_lost_are_all,
    rows_with_keys_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// The join of `first` with the rows of `all` that have in `filter_column` a key that `first`
/// has in `key_column` is the join of `first` with `all`, if its first condition is that these
/// two columns are equal. The rows of `first` have `width` columns.
pub proof fn join_reads_second_rows_with_keys(
    first: Rows,
    all: Rows,
    width: int,
    (key_column, filter_column): (usize, usize),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger] first.count(row) > 0 ==> row.len() == width,
        forall|row: Row| #[trigger] all.count(row) > 0 ==> filter_column < row.len(),
        key_column < width,
        conditions.len() > 0,
        conditions[0] == has_equal_columns(key_column as int, width, filter_column as int),
    ensures
        project(
            filter(
                product(
                    first,
                    rows_with_keys(all, seq![first], seq![key_column], seq![filter_column]),
                ),
                conditions,
            ),
            outputs,
        ) == project(filter(product(first, all), conditions), outputs),
{
    let (key_rows, key_columns, filter_columns) = (seq![first], seq![key_column], seq![filter_column]);
    let kept = rows_with_keys(all, key_rows, key_columns, filter_columns);
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    rows_with_keys_have_all_but(all, key_rows, key_columns, filter_columns);
    assert forall|other: Row, row: Row|
        #![trigger first.count(other), all.count(row)]
        all.count(row) > 0 && is_lost(row) && first.count(other) > 0 && passes_all(
            conditions,
            other + row,
        ) implies is_never_lost()(evaluate_each(outputs, other + row)) by {
        second_of_pair_has_a_key(
            other,
            row,
            conditions,
            key_column as int,
            filter_column as int,
            first,
        );
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 0);
    }
    join_with_lost_has_all_but(first, kept, all, conditions, outputs, is_lost, is_never_lost());
    rows_never_lost_are_all(
        project(filter(product(first, kept), conditions), outputs),
        project(filter(product(first, all), conditions), outputs),
    );
}

/// Two joins in a row of the rows of `all` that have the keys of two filters are the two joins
/// of `all`. The first join is with the rows of the filter `joined_first`, the second with the
/// rows of the other filter. The first condition of each join is that the column of its filter
/// is equal to the key column, and the first join has the column of the other filter at `place`
/// of its outputs. The rows of `all` have `width` columns.
pub proof fn joins_read_rows_with_both_keys(
    all: Rows,
    width: int,
    (key_rows, key_columns, filter_columns): (Seq<Rows>, Seq<usize>, Seq<usize>),
    joined_first: int,
    (first_conditions, first_outputs): (Seq<Expression>, Seq<Expression>),
    place: int,
    (second_conditions, second_outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        key_rows.len() == 2,
        key_columns.len() == 2,
        filter_columns.len() == 2,
        0 <= joined_first < 2,
        forall|row: Row| #[trigger] all.count(row) > 0 ==> row.len() == width,
        forall|f: int, row: Row|
            0 <= f < 2 && #[trigger] key_rows[f].count(row) > 0 ==> key_columns[f] < row.len(),
        filter_columns[0] < width,
        filter_columns[1] < width,
        first_conditions.len() > 0,
        first_conditions[0] == has_equal_columns(
            filter_columns[joined_first] as int,
            width,
            key_columns[joined_first] as int,
        ),
        0 <= place < first_outputs.len(),
        first_outputs[place] == Expression::Column(filter_columns[1 - joined_first] as int),
        second_conditions.len() > 0,
        second_conditions[0] == has_equal_columns(
            place,
            first_outputs.len() as int,
            key_columns[1 - joined_first] as int,
        ),
    ensures
        project(
            filter(
                product(
                    project(
                        filter(
                            product(
                                rows_with_keys(all, key_rows, key_columns, filter_columns),
                                key_rows[joined_first],
                            ),
                            first_conditions,
                        ),
                        first_outputs,
                    ),
                    key_rows[1 - joined_first],
                ),
                second_conditions,
            ),
            second_outputs,
        ) == project(
            filter(
                product(
                    project(
                        filter(product(all, key_rows[joined_first]), first_conditions),
                        first_outputs,
                    ),
                    key_rows[1 - joined_first],
                ),
                second_conditions,
            ),
            second_outputs,
        ),
{
    let kept = rows_with_keys(all, key_rows, key_columns, filter_columns);
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let (first, second) = (key_rows[joined_first], key_rows[1 - joined_first]);
    let second_key = key_columns[1 - joined_first] as int;
    let second_filter = filter_columns[1 - joined_first] as int;
    let lacks_second_key = |row: Row| !is_equal_to_a_key(row[place], second, second_key);
    rows_with_keys_have_all_but(all, key_rows, key_columns, filter_columns);
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), first.count(other)]
        all.count(row) > 0 && is_lost(row) && first.count(other) > 0 && passes_all(
            first_conditions,
            row + other,
        ) implies lacks_second_key(evaluate_each(first_outputs, row + other)) by {
        first_of_pair_has_a_key(
            row,
            other,
            first_conditions,
            filter_columns[joined_first] as int,
            key_columns[joined_first] as int,
            first,
        );
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 1 - joined_first);
        assert(evaluate_each(first_outputs, row + other)[place] == (row + other)[second_filter]) by {
            reveal_with_fuel(evaluate, 1);
        }
        assert((row + other)[second_filter] == row[second_filter]);
    }
    join_has_all_but(kept, all, first, first_conditions, first_outputs, is_lost, lacks_second_key);
    let kept_joined = project(filter(product(kept, first), first_conditions), first_outputs);
    let all_joined = project(filter(product(all, first), first_conditions), first_outputs);
    assert forall|row: Row, other: Row|
        #![trigger all_joined.count(row), second.count(other)]
        all_joined.count(row) > 0 && lacks_second_key(row) && second.count(other) > 0 && passes_all(
            second_conditions,
            row + other,
        ) implies is_never_lost()(evaluate_each(second_outputs, row + other)) by {
        projected_row_has_all_columns(
            filter(product(all, first), first_conditions),
            first_outputs,
            row,
        );
        first_of_pair_has_a_key(row, other, second_conditions, place, second_key, second);
    }
    join_has_all_but(
        kept_joined,
        all_joined,
        second,
        second_conditions,
        second_outputs,
        lacks_second_key,
        is_never_lost(),
    );
    rows_never_lost_are_all(
        project(filter(product(kept_joined, second), second_conditions), second_outputs),
        project(filter(product(all_joined, second), second_conditions), second_outputs),
    );
}

} // verus!
