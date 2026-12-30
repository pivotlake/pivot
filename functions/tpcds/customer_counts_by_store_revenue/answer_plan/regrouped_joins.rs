//! Two joins in a row, of which the second only compares a column of the second input with a
//! column of the third, are a join of the first input with the join of the other two:
//! `compared_rows_can_be_joined_first`. Each join keeps every column of both inputs.

use super::kit_join_order::{
    joins_can_be_regrouped, rows_of_first_two_joined, rows_of_last_two_joined,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The first `count` columns, in their order.
pub open spec fn every_column(count: int) -> Seq<Expression> {
    Seq::new(count as nat, |column: int| Expression::Column(column))
}

/// The one condition that compares two columns.
pub open spec fn compares_columns(column: int, compare_type: CompareType, other: int) -> Seq<
    Expression,
> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(column)),
            compare_type,
            right: Box::new(Expression::Column(other)),
        },
    ]
}

/// A row passes the comparison of two columns if the comparison of its values is true.
pub proof fn columns_are_compared(column: int, compare_type: CompareType, other: int, row: Row)
    ensures
        passes_all(compares_columns(column, compare_type, other), row) == (compare(
            row[column],
            compare_type,
            row[other],
        ) == Value::Boolean(true)),
{
    let conditions = compares_columns(column, compare_type, other);
    assert(evaluate(conditions[0], row) == compare(row[column], compare_type, row[other])) by {
        reveal_with_fuel(evaluate, 2);
    }
}

/// Every column of a row is the row.
pub proof fn every_column_is_the_row(row: Row)
    ensures
        evaluate_each(every_column(row.len() as int), row) == row,
{
    reveal_with_fuel(evaluate, 1);
    assert(evaluate_each(every_column(row.len() as int), row) =~= row);
}

/// The join of `first` and `second` on `key = other_key`, joined with the rows of `third`
/// whose column `bound` compares to the column `compared` of `second`, is the join of `first`
/// on the same keys with the rows of `second` that are joined with `third` by that comparison.
pub proof fn compared_rows_can_be_joined_first(
    first: Rows,
    second: Rows,
    third: Rows,
    (first_width, second_width, third_width): (int, int, int),
    (key, other_key): (int, int),
    (compared, compare_type, bound): (int, CompareType, int),
)
    requires
        forall|row: Row| #[trigger] first.count(row) > 0 ==> row.len() == first_width,
        forall|row: Row| #[trigger] second.count(row) > 0 ==> row.len() == second_width,
        forall|row: Row| #[trigger] third.count(row) > 0 ==> row.len() == third_width,
        0 <= key < first_width,
        0 <= other_key < second_width,
        0 <= compared < second_width,
        0 <= bound < third_width,
    ensures
        project(
            filter(
                product(
                    project(
                        filter(
                            product(first, second),
                            compares_columns(key, CompareType::Equal, first_width + other_key),
                        ),
                        every_column(first_width + second_width),
                    ),
                    third,
                ),
                compares_columns(
                    first_width + compared,
                    compare_type,
                    first_width + second_width + bound,
                ),
            ),
            every_column(first_width + second_width + third_width),
        ) == project(
            filter(
                product(
                    first,
                    project(
                        filter(
                            product(second, third),
                            compares_columns(compared, compare_type, second_width + bound),
                        ),
                        every_column(second_width + third_width),
                    ),
                ),
                compares_columns(key, CompareType::Equal, first_width + other_key),
            ),
            every_column(first_width + second_width + third_width),
        ),
{
    let is_match = compares_columns(key, CompareType::Equal, first_width + other_key);
    let is_in_range = compares_columns(
        first_width + compared,
        compare_type,
        first_width + second_width + bound,
    );
    let is_in_range_alone = compares_columns(compared, compare_type, second_width + bound);
    let first_two = every_column(first_width + second_width);
    let last_two = every_column(second_width + third_width);
    let all_three = every_column(first_width + second_width + third_width);
    assert forall|a: Row, b: Row, c: Row|
        first.count(a) > 0 && second.count(b) > 0 && third.count(c) > 0 implies #[trigger] rows_of_first_two_joined(
        is_match,
        first_two,
        is_in_range,
        all_three,
        a,
        b,
        c,
    ) == rows_of_last_two_joined(is_in_range_alone, last_two, is_match, all_three, a, b, c) by {
        let all = a + b + c;
        assert(a + (b + c) =~= all);
        every_column_is_the_row(a + b);
        every_column_is_the_row(b + c);
        every_column_is_the_row(all);
        columns_are_compared(key, CompareType::Equal, first_width + other_key, a + b);
        columns_are_compared(key, CompareType::Equal, first_width + other_key, all);
        columns_are_compared(
            first_width + compared,
            compare_type,
            first_width + second_width + bound,
            all,
        );
        columns_are_compared(compared, compare_type, second_width + bound, b + c);
        assert((a + b)[key] == a[key] && all[key] == a[key]);
        assert((a + b)[first_width + other_key] == b[other_key]);
        assert(all[first_width + other_key] == b[other_key]);
        assert(all[first_width + compared] == b[compared] && (b + c)[compared] == b[compared]);
        assert(all[first_width + second_width + bound] == c[bound]);
        assert((b + c)[second_width + bound] == c[bound]);
    }
    joins_can_be_regrouped(
        first,
        second,
        third,
        is_match,
        first_two,
        is_in_range,
        all_three,
        is_in_range_alone,
        last_two,
        is_match,
        all_three,
    );
}

} // verus!
