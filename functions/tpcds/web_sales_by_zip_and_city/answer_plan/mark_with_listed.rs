//! The step of a plan that marks each row with whether a text of it is one of a list: a
//! `mark_join` with the rows of a `list_rows`, as a plan has it for `text IN ('..', '..')`
//! where the result is used as a value.
//!
//! The mark is what an `OR` of comparisons with each listed text returns, for a column that
//! only has texts and NULLs. So the step is a `compute_rows` with that `OR`, and the rows are
//! known to have texts in the column whenever the chain has finished, because its batches have
//! a column of that type.

use super::kit_compute::compute_rows;
use super::kit_expression::{ExecExpression, column, compare, expression_views, or};
use super::kit_rows::{has_values_of, sends_exactly, sends_projected, sent_rows_have_the_types};
use super::kit_value::copy_types;
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::projected_rows::a_listed_row_is_one_of_the_lists;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, evaluate, evaluate_operands,
};
use sql_semantics::sql::join::{can_be, find_mark, mark_join};
use sql_semantics::sql::operator::{evaluate_each, list_rows, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The listed values, each as a row of one constant.
pub open spec fn rows_of_values(values: Seq<Value>) -> Seq<Seq<Expression>> {
    values.map_values(|value: Value| seq![Expression::Constant(value)])
}

/// Whether column `tested` of a row is the listed value, which comes after the `width` columns
/// of the row.
pub open spec fn is_listed_value(tested: int, width: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(tested)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(width)),
    }
}

/// Whether column `tested` is `value`.
pub open spec fn is_value(tested: int, value: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(tested)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(value)),
    }
}

/// Whether column `tested` is one of `values`.
pub open spec fn is_one_of(tested: int, values: Seq<Value>) -> Expression {
    Expression::Or(values.map_values(|value: Value| is_value(tested, value)))
}

/// The `width` columns of a row, and whether column `tested` is one of `values`.
pub open spec fn columns_and_mark(width: nat, tested: int, values: Seq<Value>) -> Seq<Expression> {
    Seq::new(width, |i: int| Expression::Column(i)).push(is_one_of(tested, values))
}

/// The rows with the mark of the plan: whether column `tested` is one of the `listed` values.
pub open spec fn rows_with_marks(rows: Rows, tested: int, width: int, listed: Seq<Value>) -> Rows {
    mark_join(rows, list_rows(rows_of_values(listed)), is_listed_value(tested, width))
}

/// Whether both lists have the same values.
pub open spec fn have_same_values(compared: Seq<Value>, listed: Seq<Value>) -> bool {
    &&& forall|i: int| 0 <= i < compared.len() ==> listed.contains(#[trigger] compared[i])
    &&& forall|i: int| 0 <= i < listed.len() ==> compared.contains(#[trigger] listed[i])
}

/// The values from the last to the first.
pub open spec fn in_reverse(values: Seq<Value>) -> Seq<Value> {
    Seq::new(values.len(), |j: int| values[values.len() - 1 - j])
}

/// The values in reverse are the same values, and texts if all of them are.
pub proof fn reversed_values_are_the_same(values: Seq<Value>)
    ensures
        have_same_values(in_reverse(values), values),
        (forall|i: int| 0 <= i < values.len() ==> #[trigger] values[i] is Text) ==> forall|i: int|
            0 <= i < values.len() ==> #[trigger] in_reverse(values)[i] is Text,
{
    let reversed = in_reverse(values);
    let count = values.len() as int;
    assert forall|i: int| 0 <= i < reversed.len() implies values.contains(#[trigger] reversed[i]) by {
        assert(values[count - 1 - i] == reversed[i]);
    }
    assert forall|i: int| 0 <= i < values.len() implies reversed.contains(#[trigger] values[i]) by {
        assert(reversed[count - 1 - i] == values[i]);
    }
    if forall|i: int| 0 <= i < values.len() ==> #[trigger] values[i] is Text {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] reversed[i] is Text by {
            assert(values[count - 1 - i] is Text);
        }
    }
}

/// What the comparison of the column with a value is on a row.
proof fn value_is_compared(row: Row, tested: int, value: Value)
    ensures
        evaluate(is_value(tested, value), row) == sql_semantics::sql::expression::compare(
            row[tested],
            CompareType::Equal,
            value,
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// What the plan's comparison is on a row and a listed value after it.
proof fn listed_value_is_compared(row: Row, tested: int, value: Value)
    requires
        0 <= tested < row.len(),
    ensures
        evaluate(is_listed_value(tested, row.len() as int), row + seq![value])
            == sql_semantics::sql::expression::compare(row[tested], CompareType::Equal, value),
{
    reveal_with_fuel(evaluate, 2);
    let pair = row + seq![value];
    assert(pair[tested] == row[tested]);
    assert(pair[row.len() as int] == value);
}

/// The comparisons of what a row has in the column with each of some values.
pub open spec fn compared_with_each(row: Row, tested: int, values: Seq<Value>) -> Seq<Value> {
    Seq::new(
        values.len(),
        |i: int|
            sql_semantics::sql::expression::compare(row[tested], CompareType::Equal, values[i]),
    )
}

/// What the `OR` of the comparisons is on a row.
pub proof fn one_of_is_evaluated(row: Row, tested: int, values: Seq<Value>)
    ensures
        evaluate(is_one_of(tested, values), row) == sql_semantics::sql::expression::or(
            compared_with_each(row, tested, values),
        ),
{
    let comparisons = values.map_values(|value: Value| is_value(tested, value));
    let operands = evaluate_operands(comparisons, row);
    assert forall|i: int| 0 <= i < values.len() implies #[trigger] operands[i]
        == compared_with_each(row, tested, values)[i] by {
        assert(comparisons[i] == is_value(tested, values[i]));
        value_is_compared(row, tested, values[i]);
    }
    assert(operands =~= compared_with_each(row, tested, values));
}

/// The rows of a list of values are the values, each as a row, and none else.
pub proof fn listed_rows_are_the_values(listed: Seq<Value>)
    ensures
        forall|j: int|
            0 <= j < listed.len() ==> list_rows(rows_of_values(listed)).count(
                seq![#[trigger] listed[j]],
            ) > 0,
        forall|other: Row| #[trigger]
            list_rows(rows_of_values(listed)).count(other) > 0 ==> exists|j: int|
                0 <= j < listed.len() && other == seq![#[trigger] listed[j]],
{
    let lists = rows_of_values(listed);
    assert forall|j: int| 0 <= j < listed.len() implies list_rows(lists).count(
        seq![#[trigger] listed[j]],
    ) > 0 by {
        let other = seq![listed[j]];
        assert(lists[j] == seq![Expression::Constant(listed[j])]);
        assert(evaluate_each(lists[j], Seq::empty()) =~= other) by {
            reveal_with_fuel(evaluate, 1);
        }
        a_listed_row_is_one_of_the_lists(lists, other);
    }
    assert forall|other: Row| #[trigger] list_rows(lists).count(other) > 0 implies exists|j: int|
        0 <= j < listed.len() && other == seq![#[trigger] listed[j]] by {
        a_listed_row_is_one_of_the_lists(lists, other);
        let j = choose|j: int|
            0 <= j < lists.len() && other == evaluate_each(#[trigger] lists[j], Seq::empty());
        assert(lists[j] == seq![Expression::Constant(listed[j])]);
        assert(other =~= seq![listed[j]]) by {
            reveal_with_fuel(evaluate, 1);
        }
    }
}

/// The plan's comparison can have a result for a row and one of the listed values exactly if
/// one of the comparisons with the same values has it.
proof fn mark_can_be_a_comparison(
    row: Row,
    tested: int,
    compared: Seq<Value>,
    listed: Seq<Value>,
    result: Value,
)
    requires
        0 <= tested < row.len(),
        have_same_values(compared, listed),
    ensures
        can_be(
            result,
            row,
            list_rows(rows_of_values(listed)),
            is_listed_value(tested, row.len() as int),
        ) == compared_with_each(row, tested, compared).contains(result),
{
    let others = list_rows(rows_of_values(listed));
    let is_same = is_listed_value(tested, row.len() as int);
    let comparisons = compared_with_each(row, tested, compared);
    listed_rows_are_the_values(listed);
    if can_be(result, row, others, is_same) {
        let other = choose|other: Row| #[trigger]
            others.count(other) > 0 && evaluate(is_same, row + other) == result;
        let j = choose|j: int| 0 <= j < listed.len() && other == seq![#[trigger] listed[j]];
        listed_value_is_compared(row, tested, listed[j]);
        assert(compared.contains(listed[j]));
        let i = choose|i: int| 0 <= i < compared.len() && compared[i] == listed[j];
        assert(comparisons[i] == result);
    }
    if comparisons.contains(result) {
        let i = choose|i: int| 0 <= i < comparisons.len() && comparisons[i] == result;
        assert(listed.contains(compared[i]));
        let j = choose|j: int| 0 <= j < listed.len() && listed[j] == compared[i];
        listed_value_is_compared(row, tested, listed[j]);
        assert(others.count(seq![listed[j]]) > 0);
    }
}

/// For a row with a text or NULL in the column, the `OR` of the comparisons with some texts is
/// the mark of the plan for a list of the same texts.
pub proof fn mark_is_the_value_of_the_or(row: Row, tested: int, compared: Seq<Value>, listed: Seq<Value>)
    requires
        0 <= tested < row.len(),
        row[tested] is Null || row[tested] is Text,
        forall|i: int| 0 <= i < compared.len() ==> #[trigger] compared[i] is Text,
        have_same_values(compared, listed),
    ensures
        evaluate(is_one_of(tested, compared), row) == find_mark(
            row,
            list_rows(rows_of_values(listed)),
            is_listed_value(tested, row.len() as int),
        ),
{
    let comparisons = compared_with_each(row, tested, compared);
    one_of_is_evaluated(row, tested, compared);
    assert forall|i: int| 0 <= i < comparisons.len() implies (#[trigger] comparisons[i] is Null
        || comparisons[i] is Boolean) by {
        assert(compared[i] is Text);
    }
    assert(are_conditions(comparisons));
    mark_can_be_a_comparison(row, tested, compared, listed, Value::Boolean(true));
    mark_can_be_a_comparison(row, tested, compared, listed, Value::Null);
}

/// The rows with the `OR` of the comparisons in a new column are the rows with the mark of the
/// plan.
proof fn marks_are_computed(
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
                || row[tested] is Text),
        forall|i: int| 0 <= i < compared.len() ==> #[trigger] compared[i] is Text,
        have_same_values(compared, listed),
    ensures
        project(rows, columns_and_mark(width, tested, compared)) == rows_with_marks(
            rows,
            tested,
            width as int,
            listed,
        ),
    decreases rows.len(),
{
    let outputs = columns_and_mark(width, tested, compared);
    let others = list_rows(rows_of_values(listed));
    let is_same = is_listed_value(tested, width as int);
    if rows.len() > 0 {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len() == width && (
        other[tested] is Null || other[tested] is Text) by {
            assert(rows.count(other) > 0);
        }
        marks_are_computed(rest, tested, width, compared, listed);
        mark_is_the_value_of_the_or(row, tested, compared, listed);
        assert(evaluate_each(outputs, row) =~= row.push(find_mark(row, others, is_same))) by {
            reveal_with_fuel(evaluate, 1);
        }
        let marked = row.push(find_mark(row, others, is_same));
        assert(mark_join(rows, others, is_same) =~= mark_join(rest, others, is_same).add(
            Multiset::singleton(marked),
        ));
        assert(project(rows, outputs) =~= project(rest, outputs).insert(marked));
        assert(project(rows, outputs) =~= mark_join(rows, others, is_same));
    }
}

/// Whether column `tested` is one of the texts: an `OR` of the comparisons with each, from the
/// last to the first. `texts` are the constants of the listed texts, in their order.
pub fn compare_with_listed_texts(
    tested: usize,
    texts: Vec<ExecExpression>,
    Ghost(listed): Ghost<Seq<Value>>,
) -> (condition: ExecExpression)
    requires
        texts.len() == listed.len(),
        forall|i: int|
            0 <= i < listed.len() ==> (#[trigger] texts[i])@ == Expression::Constant(listed[i]),
    ensures
        condition@ == is_one_of(tested as int, in_reverse(listed)),
{
    let ghost count = listed.len() as int;
    let mut comparisons: Vec<ExecExpression> = Vec::with_capacity(texts.len());
    let mut texts_left = texts;
    while texts_left.len() > 0
        invariant
            count == listed.len(),
            comparisons.len() + texts_left.len() == count,
            forall|j: int|
                0 <= j < texts_left.len() ==> (#[trigger] texts_left[j])@ == Expression::Constant(
                    listed[j],
                ),
            forall|j: int|
                0 <= j < comparisons.len() ==> (#[trigger] comparisons[j])@ == is_value(
                    tested as int,
                    listed[count - 1 - j],
                ),
        decreases texts_left.len(),
    {
        let text = texts_left.pop().unwrap();
        comparisons.push(compare(column(tested), CompareType::Equal, text));
    }
    proof {
        assert(expression_views(comparisons@) =~= in_reverse(listed).map_values(
            |value: Value| is_value(tested as int, value),
        ));
    }
    or(comparisons)
}

/// `mark_join(chain, list_rows(..), ..)`: the rows of `chain` with one more column, which says
/// whether the text in column `tested` is one of the `listed` texts: true if it is, NULL if
/// the column is NULL, and false otherwise. `texts` are the constants of the listed texts, in
/// their order.
pub fn mark_rows_with_listed_texts(
    chain: RecordBatchOperatorSpec,
    tested: usize,
    texts: Vec<ExecExpression>,
    types: &Vec<Type>,
    Ghost(listed): Ghost<Seq<Value>>,
) -> (marked: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        tested < types.len(),
        types[tested as int] == Type::Utf8,
        texts.len() == listed.len(),
        forall|i: int|
            0 <= i < listed.len() ==> (#[trigger] texts[i])@ == Expression::Constant(listed[i]),
        forall|i: int| 0 <= i < listed.len() ==> #[trigger] listed[i] is Text,
    ensures
        marked.worker_count() == chain.worker_count(),
        sends_types(marked, types@.push(Type::Boolean)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                marked,
                rows_with_marks(rows, tested as int, types.len() as int, listed),
                types@.push(Type::Boolean),
            ),
{
    let ghost row_types = types@;
    let ghost width = types@.len();
    let ghost compared = in_reverse(listed);
    let mut outputs: Vec<ExecExpression> = Vec::new();
    for i in 0..types.len()
        invariant
            outputs.len() == i,
            forall|j: int| 0 <= j < i ==> (#[trigger] outputs[j])@ == Expression::Column(j),
    {
        outputs.push(column(i));
    }
    outputs.push(compare_with_listed_texts(tested, texts, Ghost(listed)));
    let mut result_types = copy_types(types);
    result_types.push(Type::Boolean);
    proof {
        assert(result_types@ =~= row_types.push(Type::Boolean));
        assert(expression_views(outputs@) =~= columns_and_mark(width, tested as int, compared));
    }
    let marked = compute_rows(chain, outputs, types, &result_types);
    proof {
        reversed_values_are_the_same(listed);
        assert forall|rows: Rows| #[trigger] sends_exactly(chain, rows, row_types) implies sends_exactly(
            marked,
            rows_with_marks(rows, tested as int, width as int, listed),
            row_types.push(Type::Boolean),
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                marked.can_send(sent, true) implies rows_of_workers(sent) == rows_with_marks(
                rows,
                tested as int,
                width as int,
                listed,
            ) by {
                assert(sends_projected(
                    marked,
                    chain,
                    columns_and_mark(width, tested as int, compared),
                ));
                let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                    chain.can_send(taken, true) && rows_of_workers(sent) == project(
                        rows_of_workers(taken),
                        columns_and_mark(width, tested as int, compared),
                    );
                assert(rows_of_workers(taken) == rows);
                sent_rows_have_the_types(taken, row_types);
                assert forall|row: Row| #[trigger] rows.count(row) > 0 implies row.len() == width
                    && (row[tested as int] is Null || row[tested as int] is Text) by {
                    assert(has_values_of(row, row_types));
                }
                marks_are_computed(rows, tested as int, width, compared, listed);
            }
        }
    }
    marked
}

} // verus!
