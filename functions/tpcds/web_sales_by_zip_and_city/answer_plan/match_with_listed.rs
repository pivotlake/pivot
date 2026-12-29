//! The step of a plan that keeps the rows whose whole number in a column is one of a list: a
//! `semi_join` with the rows of a `list_rows`, as a plan has it for `number IN (.., ..)` where
//! the result is a condition of the query.
//!
//! A row has a match exactly if an `OR` of comparisons with each listed number is true for it,
//! for a column that only has whole numbers and NULLs. So the step is a `keep_rows` with that
//! `OR`.

use super::mark_with_listed::{
    compared_with_each, have_same_values, is_one_of, listed_rows_are_the_values,
    one_of_is_evaluated, rows_of_values,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::sql::expression::{CompareType, Expression, are_conditions, evaluate};
use sql_semantics::sql::join::{has_match, semi_join};
use sql_semantics::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the listed value, which comes after the `width` columns of a row, is what the row
/// has in column `tested`.
pub open spec fn is_value_of_row(tested: int, width: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(width)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(tested)),
    }
}

/// The only column of a list of values.
pub open spec fn only_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The rows of the list of values, as the plan reads them.
pub open spec fn rows_of_listed(listed: Seq<Value>) -> Rows {
    project(list_rows(rows_of_values(listed)), only_column())
}

/// What the plan's comparison is on a row and a listed value after it.
proof fn value_of_row_is_compared(row: Row, tested: int, value: Value)
    requires
        0 <= tested < row.len(),
    ensures
        evaluate(is_value_of_row(tested, row.len() as int), row + seq![value])
            == sql_semantics::sql::expression::compare(value, CompareType::Equal, row[tested]),
{
    reveal_with_fuel(evaluate, 2);
    let pair = row + seq![value];
    assert(pair[tested] == row[tested]);
    assert(pair[row.len() as int] == value);
}

/// The plan reads the rows of the list as they are.
proof fn listed_rows_are_read(listed: Seq<Value>)
    ensures
        rows_of_listed(listed) == list_rows(rows_of_values(listed)),
{
    let rows = list_rows(rows_of_values(listed));
    listed_rows_are_the_values(listed);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies evaluate_each(only_column(), row)
        == row by {
        let j = choose|j: int| 0 <= j < listed.len() && row == seq![#[trigger] listed[j]];
        assert(evaluate_each(only_column(), row) =~= row) by {
            reveal_with_fuel(evaluate, 1);
        }
    }
    all_columns_are_the_row(rows, only_column());
}

/// A row with a whole number or NULL in the column has a match among the listed numbers
/// exactly if the `OR` of the comparisons with the same numbers is true for it.
proof fn match_is_a_true_comparison(row: Row, tested: int, compared: Seq<Value>, listed: Seq<Value>)
    requires
        0 <= tested < row.len(),
        row[tested] is Null || row[tested] is Integer,
        forall|i: int| 0 <= i < compared.len() ==> #[trigger] compared[i] is Integer,
        have_same_values(compared, listed),
    ensures
        has_match(row, rows_of_listed(listed), seq![is_value_of_row(tested, row.len() as int)])
            == passes_all(seq![is_one_of(tested, compared)], row),
{
    let others = rows_of_listed(listed);
    let is_same = is_value_of_row(tested, row.len() as int);
    let conditions = seq![is_same];
    let kept = seq![is_one_of(tested, compared)];
    let comparisons = compared_with_each(row, tested, compared);
    listed_rows_are_read(listed);
    listed_rows_are_the_values(listed);
    one_of_is_evaluated(row, tested, compared);
    assert forall|i: int| 0 <= i < comparisons.len() implies (#[trigger] comparisons[i] is Boolean
        || comparisons[i] == Value::Null) by {
        assert(compared[i] is Integer);
    }
    assert(are_conditions(comparisons));
    if has_match(row, others, conditions) {
        let other = choose|other: Row| #[trigger]
            others.count(other) > 0 && passes_all(conditions, row + other);
        let j = choose|j: int| 0 <= j < listed.len() && other == seq![#[trigger] listed[j]];
        value_of_row_is_compared(row, tested, listed[j]);
        assert(evaluate(conditions[0], row + other) == Value::Boolean(true));
        assert(compared.contains(listed[j]));
        let i = choose|i: int| 0 <= i < compared.len() && compared[i] == listed[j];
        assert(compared[i] is Integer);
        assert(comparisons[i] == Value::Boolean(true));
        assert(comparisons.contains(Value::Boolean(true)));
        assert(evaluate(kept[0], row) == Value::Boolean(true));
        assert(passes_all(kept, row));
    }
    if passes_all(kept, row) {
        assert(evaluate(kept[0], row) == Value::Boolean(true));
        assert(comparisons.contains(Value::Boolean(true)));
        let i = choose|i: int| 0 <= i < comparisons.len() && comparisons[i] == Value::Boolean(true);
        assert(compared[i] is Integer);
        assert(listed.contains(compared[i]));
        let j = choose|j: int| 0 <= j < listed.len() && listed[j] == compared[i];
        let other = seq![listed[j]];
        value_of_row_is_compared(row, tested, listed[j]);
        assert(others.count(other) > 0);
        assert(evaluate(conditions[0], row + other) == Value::Boolean(true));
        assert(passes_all(conditions, row + other));
    }
}

/// The rows that have a match among the listed numbers are those that pass the `OR` of the
/// comparisons with the same numbers.
pub proof fn rows_with_listed_numbers_are_kept(
    rows: Rows,
    tested: int,
    width: nat,
    compared: Seq<Value>,
    listed: Seq<Value>,
)
    requires
        0 <= tested < width,
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> row.len() == width && (row[tested] is Null
                || row[tested] is Integer),
        forall|i: int| 0 <= i < compared.len() ==> #[trigger] compared[i] is Integer,
        have_same_values(compared, listed),
    ensures
        semi_join(rows, rows_of_listed(listed), seq![is_value_of_row(tested, width as int)])
            == filter(rows, seq![is_one_of(tested, compared)]),
{
    let others = rows_of_listed(listed);
    let conditions = seq![is_value_of_row(tested, width as int)];
    let kept = seq![is_one_of(tested, compared)];
    let with_match = semi_join(rows, others, conditions);
    assert forall|row: Row| with_match.count(row) == filter(rows, kept).count(row) by {
        if rows.count(row) > 0 {
            match_is_a_true_comparison(row, tested, compared, listed);
        }
    }
    assert(with_match =~= filter(rows, kept));
}

} // verus!
