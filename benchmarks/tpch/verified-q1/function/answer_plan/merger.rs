//! The operator that adds up the sums of all workers and returns the answer.

use super::model::GroupSums;
use super::model::Partial;
use super::model::Totals;
use super::model::all_shown;
use super::model::answers_for;
use super::model::are_in_places;
use super::model::average;
use super::model::are_summed_rows;
use super::model::are_sums_of;
use super::model::charge;
use super::model::group_expressions;
use super::model::group_key;
use super::model::group_totals;
use super::model::is_summed_row;
use super::model::rows_summed;
use super::model::shown_expressions;
use super::model::sort_keys;
use super::model::sum_functions;
use super::model::totals_of;
use super::model::totals_of_both;
use super::model::totals_of_none;
use crate::accepts_constants;
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use dispatch::Built;
use dispatch::OperatorBuildContext;
use dispatch::OperatorIO;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::UnaryError;
use dispatch::UnaryFactory;
use dispatch::UnaryResult;
use dispatch::WorkStatus;
use sql_semantics::facts::arrivals::rows_of_one;
use sql_semantics::facts::arrivals::sending_goes_on;
use sql_semantics::facts::arrivals::taking_in_goes_on;
use sql_semantics::facts::group_bags::a_row_for_each_key_is_the_aggregate;
use sql_semantics::facts::group_bags::aggregate_each;
use sql_semantics::facts::group_bags::are_group_keys;
use sql_semantics::facts::projected_rows::project_each;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::column_value::Decimal;
use sql_semantics::pipeline::column_value::has_scale;
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::OperatorDefinition;
use sql_semantics::pipeline::operator::SenderSpec;
use sql_semantics::pipeline::operator::Taken;
use sql_semantics::pipeline::operator::UnaryFactorySpec;
use sql_semantics::pipeline::operator::UnarySpec;
use sql_semantics::pipeline::operator::all_rows;
use sql_semantics::pipeline::operator::continue_history;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::is_proved;
use sql_semantics::pipeline::operator::items_sent;
use sql_semantics::pipeline::operator::items_taken;
use sql_semantics::pipeline::operator::nothing_was_sent;
use sql_semantics::pipeline::operator::sent_between;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::AggregateFunction;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::aggregate::evaluate_aggregate;
use sql_semantics::sql::aggregate::evaluate_aggregates;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::aggregate::has_values;
use sql_semantics::sql::aggregate::select_group;
use sql_semantics::sql::aggregate::sum;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::float::divide_floats;
use sql_semantics::sql::float::float_quotient;
use sql_semantics::sql::float::nearest_float;
use sql_semantics::sql::float::round_to_float;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::number::calculate;
use sql_semantics::sql::number::cast;
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::order::comes_before;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use sql_semantics::sql::value::Value;
use sql_semantics::sql::value::are_bytes_before;
use vstd::arithmetic::power::pow;
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Returns the answer for all rows whose sums arrived.
pub open spec fn merges_sums(constants: Row) -> OperatorDefinition<Partial, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<Partial>, partial: Partial| partial.is_right(constants),
        allows: |history: Seq<Taken<Partial, RecordBatch>>, is_finished: bool|
            is_finished ==> answers_for(rows_of_items(items_taken(history), rows_summed()), constants)(
                all_rows(items_sent(history)),
            ),
    }
}

/// A sum of numbers with two digits after the point, divided by how many there are.
pub open spec fn average_of(sum: int, count: int) -> f64 {
    float_quotient(float_quotient(nearest_float(sum), nearest_float(100)), nearest_float(count))
}

/// What a group has after the rows are grouped and summed.
pub open spec fn sums_row(group: GroupSums) -> Row {
    seq![
        Value::Text(seq![group.flag]),
        Value::Text(seq![group.status]),
        Value::Decimal { digits: group.quantity as int, scale: 2 },
        Value::Decimal { digits: group.price as int, scale: 2 },
        Value::Decimal { digits: group.discounted_price as int, scale: 4 },
        Value::Decimal { digits: group.charge as int, scale: 6 },
        Value::Decimal { digits: group.discount as int, scale: 2 },
        Value::Integer(group.row_count as int),
        Value::Integer(group.row_count as int),
        Value::Integer(group.row_count as int),
        Value::Integer(group.row_count as int),
    ]
}

/// The row of the answer for a group.
pub open spec fn row_of_group(group: GroupSums) -> Row {
    seq![
        Value::Text(seq![group.flag]),
        Value::Text(seq![group.status]),
        Value::Decimal { digits: group.quantity as int, scale: 2 },
        Value::Decimal { digits: group.price as int, scale: 2 },
        Value::Decimal { digits: group.discounted_price as int, scale: 4 },
        Value::Decimal { digits: group.charge as int, scale: 6 },
        Value::Float(average_of(group.quantity as int, group.row_count as int)),
        Value::Float(average_of(group.price as int, group.row_count as int)),
        Value::Float(average_of(group.discount as int, group.row_count as int)),
        Value::Integer(group.row_count as int),
    ]
}

pub open spec fn rows_of_groups(groups: Seq<GroupSums>) -> Seq<Row> {
    groups.map_values(|group: GroupSums| row_of_group(group))
}

pub open spec fn keys_of(groups: Seq<GroupSums>) -> Seq<Row> {
    groups.map_values(|group: GroupSums| group_key(group.flag, group.status))
}

pub open spec fn have_rows(groups: Seq<GroupSums>) -> bool {
    forall|i: int| 0 <= i < groups.len() ==> (#[trigger] groups[i]).row_count > 0
}

/// A group that is not there has no sums.
proof fn missing_group_has_nothing(groups: Seq<GroupSums>, flag: u8, status: u8)
    requires
        forall|i: int|
            0 <= i < groups.len() ==> !((#[trigger] groups[i]).flag == flag && groups[i].status == status),
    ensures
        group_totals(groups, flag, status) == Totals::zero(),
    decreases groups.len(),
{
    if groups.len() > 0 {
        let earlier = groups.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies !((#[trigger] earlier[i]).flag == flag
            && earlier[i].status == status) by {
            assert(earlier[i] == groups[i]);
        }
        missing_group_has_nothing(earlier, flag, status);
    }
}

/// A new group adds its sums.
pub proof fn totals_with_one_more(groups: Seq<GroupSums>, i: int, added: GroupSums, flag: u8, status: u8)
    requires
        0 <= i <= groups.len(),
    ensures
        group_totals(groups.insert(i, added), flag, status) == if added.flag == flag && added.status
            == status {
            group_totals(groups, flag, status).plus(added.totals())
        } else {
            group_totals(groups, flag, status)
        },
    decreases groups.len(),
{
    let all = groups.insert(i, added);
    if i == groups.len() {
        assert(all.drop_last() =~= groups);
        assert(all.last() == added);
    } else {
        totals_with_one_more(groups.drop_last(), i, added, flag, status);
        assert(all.drop_last() =~= groups.drop_last().insert(i, added));
        assert(all.last() == groups.last());
    }
}

/// What is added to a group is added to the sums.
pub proof fn totals_with_more_in_one(
    groups: Seq<GroupSums>,
    i: int,
    merged: GroupSums,
    added: Totals,
    flag: u8,
    status: u8,
)
    requires
        0 <= i < groups.len(),
        merged.flag == groups[i].flag,
        merged.status == groups[i].status,
        merged.totals() == groups[i].totals().plus(added),
    ensures
        group_totals(groups.update(i, merged), flag, status) == if merged.flag == flag && merged.status
            == status {
            group_totals(groups, flag, status).plus(added)
        } else {
            group_totals(groups, flag, status)
        },
    decreases groups.len(),
{
    let all = groups.update(i, merged);
    if i == groups.len() - 1 {
        assert(all.drop_last() =~= groups.drop_last());
    } else {
        totals_with_more_in_one(groups.drop_last(), i, merged, added, flag, status);
        assert(all.drop_last() =~= groups.drop_last().update(i, merged));
    }
}

/// A group that is there once has its own sums.
proof fn group_has_its_own_totals(groups: Seq<GroupSums>, i: int)
    requires
        are_in_places(groups),
        0 <= i < groups.len(),
    ensures
        group_totals(groups, groups[i].flag, groups[i].status) == groups[i].totals(),
    decreases groups.len(),
{
    let (flag, status) = (groups[i].flag, groups[i].status);
    let earlier = groups.drop_last();
    if i == groups.len() - 1 {
        assert forall|j: int| 0 <= j < earlier.len() implies !((#[trigger] earlier[j]).flag == flag
            && earlier[j].status == status) by {
            assert(groups[j].place() < groups[i].place());
        }
        missing_group_has_nothing(earlier, flag, status);
    } else {
        assert forall|j: int, k: int| 0 <= j < k < earlier.len() implies (#[trigger] earlier[j]).place() < (
        #[trigger] earlier[k]).place() by {
            assert(groups[j].place() < groups[k].place());
        }
        group_has_its_own_totals(earlier, i);
        assert(groups[i].place() < groups.last().place());
    }
}

/// The charge of a row that is summed is a number.
proof fn charge_has_a_value(row: Row, constants: Row)
    requires
        is_summed_row(row),
        accepts_constants(constants),
    ensures
        evaluate(charge(constants), row) != Value::Null,
{
    assert(is_null_or::<Decimal>(constants, 2) && has_scale(constants, 2, 2));
    let taxed = Expression::Arithmetic {
        left: Box::new(Expression::Constant(constants[2])),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Column(5)),
        result: NumberType::Decimal { precision: 16, scale: 2 },
    };
    assert(evaluate(Expression::Constant(constants[2]), row) == constants[2]);
    assert(evaluate(Expression::Column(5), row) == row[5]);
    assert(evaluate(Expression::Column(4), row) == row[4]);
    assert(evaluate(taxed, row) == calculate(
        constants[2],
        ArithmeticOperator::Add,
        row[5],
        NumberType::Decimal { precision: 16, scale: 2 },
    ));
    assert(evaluate(taxed, row) is Decimal);
    assert(evaluate(charge(constants), row) == calculate(
        row[4],
        ArithmeticOperator::Multiply,
        evaluate(taxed, row),
        NumberType::Decimal { precision: 18, scale: 6 },
    ));
}

/// A sum of a group that has a row with a number is a decimal.
proof fn sum_is_a_decimal(argument: Expression, scale: int, members: Rows, member: Row)
    requires
        members.count(member) > 0,
        evaluate(argument, member) != Value::Null,
    ensures
        evaluate_aggregate(AggregateFunction::SumOfDecimals { argument, scale }, members) == (Value::Decimal {
            digits: sum(argument, members),
            scale,
        }),
{
    assert(has_values(argument, members));
}

/// A group in which a column is never NULL has as many values of it as rows.
proof fn count_is_the_row_count(column: int, members: Rows)
    requires
        forall|row: Row| #[trigger] members.count(row) > 0 ==> row[column] != Value::Null,
    ensures
        evaluate_aggregate(AggregateFunction::Count(Expression::Column(column)), members) == Value::Integer(
            members.len() as int,
        ),
{
    let argument = Expression::Column(column);
    assert forall|row: Row| #[trigger] members.count(row) > 0 implies evaluate(argument, row) != Value::Null by {
        assert(evaluate(argument, row) == row[column]);
    }
    assert(members.filter(|row: Row| evaluate(argument, row) != Value::Null) =~= members);
}

/// The key of a group and the values of its functions are its sums.
proof fn group_is_summed(group: GroupSums, rows: Rows, constants: Row)
    requires
        are_summed_rows(rows),
        accepts_constants(constants),
        group.row_count > 0,
        totals_of(rows, constants, group.flag, group.status) == group.totals(),
    ensures
        group_key(group.flag, group.status) + evaluate_aggregates(
            sum_functions(constants),
            select_group(rows, group_expressions(), group_key(group.flag, group.status)),
        ) == sums_row(group),
{
    let key = group_key(group.flag, group.status);
    let functions = sum_functions(constants);
    let members = select_group(rows, group_expressions(), key);
    let member = members.choose();
    assert(members.count(member) > 0);
    assert(rows.count(member) > 0);
    assert(is_summed_row(member));
    assert forall|row: Row| #[trigger] members.count(row) > 0 implies row[2] != Value::Null && row[3]
        != Value::Null && row[6] != Value::Null by {
        assert(rows.count(row) > 0);
        assert(is_summed_row(row));
    }
    charge_has_a_value(member, constants);
    assert(evaluate(Expression::Column(2), member) == member[2]);
    assert(evaluate(Expression::Column(3), member) == member[3]);
    assert(evaluate(Expression::Column(4), member) == member[4]);
    assert(evaluate(Expression::Column(6), member) == member[6]);
    sum_is_a_decimal(Expression::Column(2), 2, members, member);
    sum_is_a_decimal(Expression::Column(3), 2, members, member);
    sum_is_a_decimal(Expression::Column(4), 4, members, member);
    sum_is_a_decimal(charge(constants), 6, members, member);
    sum_is_a_decimal(Expression::Column(6), 2, members, member);
    count_is_the_row_count(2, members);
    count_is_the_row_count(3, members);
    count_is_the_row_count(6, members);
    let values = evaluate_aggregates(functions, members);
    assert(values.len() == 9);
    assert(values[0] == evaluate_aggregate(functions[0], members));
    assert(values[1] == evaluate_aggregate(functions[1], members));
    assert(values[2] == evaluate_aggregate(functions[2], members));
    assert(values[3] == evaluate_aggregate(functions[3], members));
    assert(values[4] == evaluate_aggregate(functions[4], members));
    assert(values[5] == evaluate_aggregate(functions[5], members));
    assert(values[6] == evaluate_aggregate(functions[6], members));
    assert(values[7] == evaluate_aggregate(functions[7], members));
    assert(values[8] == evaluate_aggregate(functions[8], members));
    assert(key + values =~= sums_row(group));
}

/// An average of a sum with two digits after the point, as the plan divides it.
proof fn average_is_divided(row: Row, sum_column: int, count_column: int, digits: int, count: int)
    requires
        0 <= sum_column < row.len(),
        0 <= count_column < row.len(),
        row[sum_column] == (Value::Decimal { digits, scale: 2 }),
        row[count_column] == Value::Integer(count),
    ensures
        evaluate(average(sum_column, count_column), row) == Value::Float(average_of(digits, count)),
{
    assert(pow(10, 2) == 100) by {
        reveal_with_fuel(pow, 3);
    }
    let sum_as_float = Expression::Cast {
        input: Box::new(Expression::Column(sum_column)),
        target: NumberType::Double,
    };
    let count_as_float = Expression::Cast {
        input: Box::new(Expression::Column(count_column)),
        target: NumberType::Double,
    };
    assert(evaluate(Expression::Column(sum_column), row) == row[sum_column]);
    assert(evaluate(Expression::Column(count_column), row) == row[count_column]);
    assert(evaluate(sum_as_float, row) == cast(row[sum_column], NumberType::Double));
    assert(evaluate(count_as_float, row) == cast(row[count_column], NumberType::Double));
    assert(evaluate(average(sum_column, count_column), row) == calculate(
        evaluate(sum_as_float, row),
        ArithmeticOperator::Divide,
        evaluate(count_as_float, row),
        NumberType::Double,
    ));
}

/// The value of a column is what the row has there.
proof fn column_is_read(row: Row, column: int)
    ensures
        evaluate(Expression::Column(column), row) == row[column],
{
}

/// What is shown of the sums of a group is its row of the answer.
proof fn sums_are_shown(group: GroupSums)
    ensures
        evaluate_each(shown_expressions(), sums_row(group)) == row_of_group(group),
{
    let sums = sums_row(group);
    let shown = evaluate_each(shown_expressions(), sums);
    let row = row_of_group(group);
    average_is_divided(sums, 2, 8, group.quantity as int, group.row_count as int);
    average_is_divided(sums, 3, 9, group.price as int, group.row_count as int);
    average_is_divided(sums, 6, 10, group.discount as int, group.row_count as int);
    column_is_read(sums, 0);
    column_is_read(sums, 1);
    column_is_read(sums, 2);
    column_is_read(sums, 3);
    column_is_read(sums, 4);
    column_is_read(sums, 5);
    column_is_read(sums, 7);
    assert(shown.len() == 10 && row.len() == 10);
    assert(shown[0] == row[0]);
    assert(shown[1] == row[1]);
    assert(shown[2] == row[2]);
    assert(shown[3] == row[3]);
    assert(shown[4] == row[4]);
    assert(shown[5] == row[5]);
    assert(shown[6] == row[6]);
    assert(shown[7] == row[7]);
    assert(shown[8] == row[8]);
    assert(shown[9] == row[9]);
    assert(shown =~= row);
}

/// Showing all columns of a row of the answer changes nothing.
proof fn answer_rows_stay(group: GroupSums)
    ensures
        evaluate_each(all_shown(), row_of_group(group)) == row_of_group(group),
{
    let row = row_of_group(group);
    let again = evaluate_each(all_shown(), row);
    column_is_read(row, 0);
    column_is_read(row, 1);
    column_is_read(row, 2);
    column_is_read(row, 3);
    column_is_read(row, 4);
    column_is_read(row, 5);
    column_is_read(row, 6);
    column_is_read(row, 7);
    column_is_read(row, 8);
    column_is_read(row, 9);
    assert(again.len() == 10 && row.len() == 10);
    assert(again[0] == row[0]);
    assert(again[1] == row[1]);
    assert(again[2] == row[2]);
    assert(again[3] == row[3]);
    assert(again[4] == row[4]);
    assert(again[5] == row[5]);
    assert(again[6] == row[6]);
    assert(again[7] == row[7]);
    assert(again[8] == row[8]);
    assert(again[9] == row[9]);
    assert(again =~= row);
}

/// The row of a group does not have to come before that of a group with an earlier place.
proof fn later_group_is_not_before(first: GroupSums, second: GroupSums)
    requires
        first.place() < second.place(),
    ensures
        !comes_before(sort_keys(), row_of_group(second), row_of_group(first)),
{
    reveal_with_fuel(comes_before, 3);
    reveal_with_fuel(are_bytes_before, 2);
    let keys = sort_keys();
    assert(keys.drop_first() =~= seq![keys[1]]);
    assert(keys.drop_first().drop_first() =~= Seq::empty());
    assert(seq![first.flag][0] == first.flag && seq![second.flag][0] == second.flag);
    assert(seq![first.status][0] == first.status && seq![second.status][0] == second.status);
    if first.flag == second.flag {
        assert(first.status < second.status);
    } else {
        assert(first.flag < second.flag);
    }
}

/// The rows of groups in their places, each with the sums of its rows, are an answer.
pub proof fn groups_are_the_answer(groups: Seq<GroupSums>, rows: Rows, constants: Row)
    requires
        are_in_places(groups),
        have_rows(groups),
        are_sums_of(groups, rows, constants),
        accepts_constants(constants),
    ensures
        answers_for(rows, constants)(rows_of_groups(groups)),
{
    let keys = keys_of(groups);
    let expressions = group_expressions();
    let functions = sum_functions(constants);
    assert forall|i: int, j: int| 0 <= i < keys.len() && 0 <= j < keys.len() && i != j implies keys[i]
        != keys[j] by {
        if keys[i] == keys[j] {
            assert(keys[i][0] == keys[j][0] && keys[i][1] == keys[j][1]);
            assert(seq![groups[i].flag][0] == seq![groups[j].flag][0]);
            assert(seq![groups[i].status][0] == seq![groups[j].status][0]);
            if i < j {
                assert(groups[i].place() < groups[j].place());
            } else {
                assert(groups[j].place() < groups[i].place());
            }
        }
    }
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(expressions, row),
    ) by {
        assert(is_summed_row(row));
        let flag = row[0]->Text_0[0];
        let status = row[1]->Text_0[0];
        let key = group_key(flag, status);
        assert(row[0]->Text_0 =~= seq![flag]);
        assert(row[1]->Text_0 =~= seq![status]);
        assert(evaluate_group_key(expressions, row) =~= key);
        let members = select_group(rows, expressions, key);
        assert(members.count(row) > 0);
        assert(members.len() > 0);
        assert(group_totals(groups, flag, status) == totals_of(rows, constants, flag, status));
        if forall|i: int|
            0 <= i < groups.len() ==> !((#[trigger] groups[i]).flag == flag && groups[i].status == status) {
            missing_group_has_nothing(groups, flag, status);
        }
        let i = choose|i: int|
            0 <= i < groups.len() && (#[trigger] groups[i]).flag == flag && groups[i].status == status;
        assert(keys[i] == key);
    }
    assert forall|i: int| 0 <= i < keys.len() implies select_group(rows, expressions, #[trigger] keys[i]).len()
        > 0 by {
        group_has_its_own_totals(groups, i);
        assert(group_totals(groups, groups[i].flag, groups[i].status) == totals_of(
            rows,
            constants,
            groups[i].flag,
            groups[i].status,
        ));
    }
    assert(are_group_keys(keys, rows, expressions));
    a_row_for_each_key_is_the_aggregate(keys, rows, expressions, functions);
    let summed = aggregate_each(keys, rows, expressions, functions);
    let shown = summed.map_values(|row: Row| evaluate_each(shown_expressions(), row));
    let answer = rows_of_groups(groups);
    assert forall|i: int| 0 <= i < groups.len() implies #[trigger] shown[i] == answer[i] by {
        group_has_its_own_totals(groups, i);
        assert(group_totals(groups, groups[i].flag, groups[i].status) == totals_of(
            rows,
            constants,
            groups[i].flag,
            groups[i].status,
        ));
        group_is_summed(groups[i], rows, constants);
        sums_are_shown(groups[i]);
        assert(summed[i] == sums_row(groups[i]));
    }
    assert(shown =~= answer);
    project_each(summed, shown_expressions());
    project_each(answer, all_shown());
    assert(answer.map_values(|row: Row| evaluate_each(all_shown(), row)) =~= answer) by {
        assert forall|i: int| 0 <= i < answer.len() implies evaluate_each(all_shown(), #[trigger] answer[i])
            == answer[i] by {
            answer_rows_stay(groups[i]);
        }
    }
    assert forall|i: int, j: int| 0 <= i < j < answer.len() implies !comes_before(
        sort_keys(),
        #[trigger] answer[j],
        #[trigger] answer[i],
    ) by {
        assert(groups[i].place() < groups[j].place());
        later_group_is_not_before(groups[i], groups[j]);
    }
}

/// Adds up the sums of all workers, and sends one batch with a row for each group.
pub struct Merger {
    allocator: SlabAllocator,
    /// The sums of all that arrived, with each group in its place.
    groups: Vec<GroupSums>,
    is_sent: bool,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<Partial, RecordBatch>>>,
}

impl Merger {
    /// Adds the sums `arrived` of `more` rows to `groups`, which are the sums of `rows`.
    fn add_groups(
        groups: &mut Vec<GroupSums>,
        arrived: &Vec<GroupSums>,
        constants: Ghost<Row>,
        rows: Ghost<Rows>,
        more: Ghost<Rows>,
    ) -> (result: Result<(), UnaryError>)
        requires
            are_in_places(old(groups)@),
            have_rows(old(groups)@),
            are_sums_of(old(groups)@, rows@, constants@),
            are_sums_of(arrived@, more@, constants@),
        ensures
            result is Ok ==> {
                &&& are_in_places(final(groups)@)
                &&& have_rows(final(groups)@)
                &&& are_sums_of(final(groups)@, rows@.add(more@), constants@)
            },
    {
        let ghost before = groups@;
        let mut taken: usize = 0;
        while taken < arrived.len()
            invariant
                taken <= arrived.len(),
                are_in_places(groups@),
                have_rows(groups@),
                forall|flag: u8, status: u8| #[trigger]
                    group_totals(groups@, flag, status) == group_totals(before, flag, status).plus(
                        group_totals(arrived@.take(taken as int), flag, status),
                    ),
            decreases arrived.len() - taken,
        {
            let added = arrived[taken];
            if added.row_count == 0 {
                return Err(create_error("the sums of a group without rows arrived"));
            }
            let place = added.find_place();
            let mut i: usize = 0;
            while i < groups.len() && groups[i].find_place() < place
                invariant
                    i <= groups.len(),
                    place == added.place(),
                    forall|j: int| 0 <= j < i ==> (#[trigger] groups@[j]).place() < added.place(),
                decreases groups.len() - i,
            {
                i = i + 1;
            }
            let ghost merged_before = groups@;
            proof {
                assert(arrived@.take(taken + 1).drop_last() =~= arrived@.take(taken as int));
                assert(arrived@.take(taken + 1).last() == added);
            }
            if i < groups.len() && groups[i].find_place() == place {
                let sums = groups[i];
                let Some(row_count) = sums.row_count.checked_add(added.row_count) else {
                    return Err(create_error("more rows than can be counted"));
                };
                let Some(quantity) = sums.quantity.checked_add(added.quantity) else {
                    return Err(create_error("the sum of the quantities is too large"));
                };
                let Some(price) = sums.price.checked_add(added.price) else {
                    return Err(create_error("the sum of the prices is too large"));
                };
                let Some(discounted_price) = sums.discounted_price.checked_add(added.discounted_price) else {
                    return Err(create_error("the sum of the discounted prices is too large"));
                };
                let Some(charge) = sums.charge.checked_add(added.charge) else {
                    return Err(create_error("the sum of the charges is too large"));
                };
                let Some(discount) = sums.discount.checked_add(added.discount) else {
                    return Err(create_error("the sum of the discounts is too large"));
                };
                let merged = GroupSums {
                    flag: sums.flag,
                    status: sums.status,
                    row_count,
                    quantity,
                    price,
                    discounted_price,
                    charge,
                    discount,
                };
                groups.set(i, merged);
                proof {
                    assert(sums.flag == added.flag && sums.status == added.status);
                    assert forall|flag: u8, status: u8| #[trigger]
                        group_totals(groups@, flag, status) == group_totals(before, flag, status).plus(
                            group_totals(arrived@.take(taken + 1), flag, status),
                        ) by {
                        totals_with_more_in_one(merged_before, i as int, merged, added.totals(), flag, status);
                        assert(group_totals(merged_before, flag, status) == group_totals(
                            before,
                            flag,
                            status,
                        ).plus(group_totals(arrived@.take(taken as int), flag, status)));
                    }
                    assert forall|j: int, k: int| 0 <= j < k < groups@.len() implies (#[trigger] groups@[j]).place()
                        < (#[trigger] groups@[k]).place() by {
                        assert(merged_before[j].place() < merged_before[k].place());
                    }
                }
            } else {
                groups.insert(i, added);
                proof {
                    assert forall|flag: u8, status: u8| #[trigger]
                        group_totals(groups@, flag, status) == group_totals(before, flag, status).plus(
                            group_totals(arrived@.take(taken + 1), flag, status),
                        ) by {
                        totals_with_one_more(merged_before, i as int, added, flag, status);
                        assert(group_totals(merged_before, flag, status) == group_totals(
                            before,
                            flag,
                            status,
                        ).plus(group_totals(arrived@.take(taken as int), flag, status)));
                    }
                    assert forall|j: int, k: int| 0 <= j < k < groups@.len() implies (#[trigger] groups@[j]).place()
                        < (#[trigger] groups@[k]).place() by {
                        if k < i {
                            assert(merged_before[j].place() < merged_before[k].place());
                        } else if k == i {
                            assert(merged_before[j].place() < added.place());
                        } else if j < i {
                            assert(merged_before[j].place() < merged_before[k - 1].place());
                        } else if j == i {
                            assert(merged_before[i as int].place() <= merged_before[k - 1].place()) by {
                                if k - 1 > i {
                                    assert(merged_before[i as int].place() < merged_before[k - 1].place());
                                }
                            }
                        } else {
                            assert(merged_before[j - 1].place() < merged_before[k - 1].place());
                        }
                    }
                    assert forall|j: int| 0 <= j < groups@.len() implies (#[trigger] groups@[j]).row_count > 0 by {
                        if j < i {
                            assert(merged_before[j].row_count > 0);
                        } else if j > i {
                            assert(merged_before[j - 1].row_count > 0);
                        }
                    }
                }
            }
            taken = taken + 1;
        }
        proof {
            assert(arrived@.take(taken as int) =~= arrived@);
            assert forall|flag: u8, status: u8| #[trigger]
                group_totals(groups@, flag, status) == totals_of(rows@.add(more@), constants@, flag, status) by {
                totals_of_both(rows@, more@, constants@, flag, status);
                assert(group_totals(before, flag, status) == totals_of(rows@, constants@, flag, status));
                assert(group_totals(arrived@, flag, status) == totals_of(more@, constants@, flag, status));
            }
        }
        Ok(())
    }

    /// Creates the batch with the row of each group.
    fn create_answer(allocator: &mut SlabAllocator, groups: &Vec<GroupSums>) -> (answer: Result<
        RecordBatch,
        UnaryError,
    >)
        requires
            groups.len() > 0,
        ensures
            answer matches Ok(answer) ==> answer.rows() == rows_of_groups(groups@),
    {
        let count = groups.len();
        if count > MAX_NEW_ROWS {
            return Err(create_error("more groups than a batch has rows"));
        }
        let mut letters: Vec<u8> = Vec::new();
        let mut group: usize = 0;
        while group < count
            invariant
                group <= count == groups.len(),
                letters.len() == 2 * group,
                forall|j: int|
                    0 <= j < group ==> letters@[2 * j] == (#[trigger] groups@[j]).flag && letters@[2 * j + 1]
                        == groups@[j].status,
            decreases count - group,
        {
            letters.push(groups[group].flag);
            letters.push(groups[group].status);
            group = group + 1;
        }
        let mut flags: ColumnBuilder<&[u8]> = ColumnBuilder::new(allocator, count);
        let mut statuses: ColumnBuilder<&[u8]> = ColumnBuilder::new(allocator, count);
        let mut quantities = ColumnBuilder::with_scale(allocator, count, 2);
        let mut prices = ColumnBuilder::with_scale(allocator, count, 2);
        let mut discounted_prices = ColumnBuilder::with_scale(allocator, count, 4);
        let mut charges = ColumnBuilder::with_scale(allocator, count, 6);
        let mut average_quantities: ColumnBuilder<f64> = ColumnBuilder::new(allocator, count);
        let mut average_prices: ColumnBuilder<f64> = ColumnBuilder::new(allocator, count);
        let mut average_discounts: ColumnBuilder<f64> = ColumnBuilder::new(allocator, count);
        let mut row_counts: ColumnBuilder<i64> = ColumnBuilder::new(allocator, count);
        let hundred = round_to_float(100);
        let mut i: usize = 0;
        while i < count
            invariant
                i <= count == groups.len(),
                letters.len() == 2 * count,
                forall|j: int|
                    0 <= j < count ==> letters@[2 * j] == (#[trigger] groups@[j]).flag && letters@[2 * j + 1]
                        == groups@[j].status,
                hundred == nearest_float(100),
                flags.capacity() == count && flags@.len() == i,
                statuses.capacity() == count && statuses@.len() == i,
                quantities.capacity() == count && quantities@.len() == i,
                prices.capacity() == count && prices@.len() == i,
                discounted_prices.capacity() == count && discounted_prices@.len() == i,
                charges.capacity() == count && charges@.len() == i,
                average_quantities.capacity() == count && average_quantities@.len() == i,
                average_prices.capacity() == count && average_prices@.len() == i,
                average_discounts.capacity() == count && average_discounts@.len() == i,
                row_counts.capacity() == count && row_counts@.len() == i,
                forall|j: int|
                    0 <= j < i ==> {
                        let row = row_of_group(#[trigger] groups@[j]);
                        &&& flags@[j] == row[0]
                        &&& statuses@[j] == row[1]
                        &&& quantities@[j] == row[2]
                        &&& prices@[j] == row[3]
                        &&& discounted_prices@[j] == row[4]
                        &&& charges@[j] == row[5]
                        &&& average_quantities@[j] == row[6]
                        &&& average_prices@[j] == row[7]
                        &&& average_discounts@[j] == row[8]
                        &&& row_counts@[j] == row[9]
                    },
            decreases count - i,
        {
            let sums = groups[i];
            if sums.row_count > i64::MAX as u64 {
                return Err(create_error("more rows than can be counted"));
            }
            let flag = slice_subrange(letters.as_slice(), 2 * i, 2 * i + 1);
            let status = slice_subrange(letters.as_slice(), 2 * i + 1, 2 * i + 2);
            proof {
                assert(groups@[i as int] == sums);
                assert(flag@ =~= seq![sums.flag]);
                assert(status@ =~= seq![sums.status]);
            }
            let rows = round_to_float(sums.row_count as i128);
            let average_quantity = divide_floats(divide_floats(round_to_float(sums.quantity), hundred), rows);
            let average_price = divide_floats(divide_floats(round_to_float(sums.price), hundred), rows);
            let average_discount = divide_floats(divide_floats(round_to_float(sums.discount), hundred), rows);
            flags.push(allocator, Some(flag))?;
            statuses.push(allocator, Some(status))?;
            quantities.push(allocator, Some(Decimal { digits: sums.quantity, scale: 2 }))?;
            prices.push(allocator, Some(Decimal { digits: sums.price, scale: 2 }))?;
            discounted_prices.push(allocator, Some(Decimal { digits: sums.discounted_price, scale: 4 }))?;
            charges.push(allocator, Some(Decimal { digits: sums.charge, scale: 6 }))?;
            average_quantities.push(allocator, Some(average_quantity))?;
            average_prices.push(allocator, Some(average_price))?;
            average_discounts.push(allocator, Some(average_discount))?;
            row_counts.push(allocator, Some(sums.row_count as i64))?;
            i = i + 1;
        }
        let columns = vec![
            flags.finish(),
            statuses.finish(),
            quantities.finish(),
            prices.finish(),
            discounted_prices.finish(),
            charges.finish(),
            average_quantities.finish(),
            average_prices.finish(),
            average_discounts.finish(),
            row_counts.finish(),
        ];
        let ghost created = columns@;
        let answer = RecordBatch::create(columns);
        proof {
            let expected = rows_of_groups(groups@);
            assert forall|j: int| 0 <= j < count implies #[trigger] answer.rows()[j] == expected[j] by {
                let row = row_of_group(groups@[j]);
                assert(answer.rows()[j] =~= seq![
                    created[0].values()[j],
                    created[1].values()[j],
                    created[2].values()[j],
                    created[3].values()[j],
                    created[4].values()[j],
                    created[5].values()[j],
                    created[6].values()[j],
                    created[7].values()[j],
                    created[8].values()[j],
                    created[9].values()[j],
                ]);
                assert(answer.rows()[j] =~= row);
            }
            assert(answer.rows() =~= expected);
        }
        Ok(answer)
    }
}

impl operator::UnarySpecImpl<Partial, RecordBatch> for Merger {
    closed spec fn definition(&self) -> OperatorDefinition<Partial, RecordBatch> {
        merges_sums(self.constants@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& accepts_constants(self.constants@)
        &&& if self.is_sent {
            (merges_sums(self.constants@).allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& are_in_places(self.groups@)
            &&& have_rows(self.groups@)
            &&& are_sums_of(
                self.groups@,
                rows_of_items(items_taken(self.history@), rows_summed()),
                self.constants@,
            )
            &&& self.history@.len() == 0 ==> self.groups@.len() == 0
        }
    }

    closed spec fn history(&self) -> Seq<Taken<Partial, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<Partial, RecordBatch> for Merger {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: Partial,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost earlier = self.history@;
        let ghost taken = items_taken(earlier);
        let ghost rows = rows_of_items(taken, rows_summed());
        proof {
            taking_in_goes_on(earlier, partial);
            assert(taken.push(partial).drop_last() =~= taken);
        }
        Self::add_groups(&mut self.groups, &partial.groups, self.constants, Ghost(rows), Ghost(partial.rows@))?;
        self.history = Ghost(earlier.push(Taken { item: partial, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(&mut self, sender: &mut dyn Sender<RecordBatch>, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost rows = rows_of_items(items_taken(earlier), rows_summed());
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        proof {
            groups_are_the_answer(self.groups@, rows, self.constants@);
        }
        if self.groups.len() == 0 {
            proof {
                assert(rows_of_groups(self.groups@) =~= Seq::empty());
                assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
            }
            return Ok(true);
        }
        let answer = Self::create_answer(&mut self.allocator, &self.groups)?;
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(earlier, seq![answer]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(earlier, seq![answer]);
            assert(Seq::<RecordBatch>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

pub proof fn merger_is_proved()
    ensures
        is_proved::<Partial, RecordBatch, Merger>(),
{
}

/// Creates the operator that merges, on the worker that runs it.
pub struct MergerFactory {
    pub constants: Ghost<Row>,
}

impl operator::UnaryFactorySpecImpl<Partial, RecordBatch> for MergerFactory {
    open spec fn definition(&self) -> OperatorDefinition<Partial, RecordBatch> {
        merges_sums(self.constants@)
    }

    open spec fn can_build(&self) -> bool {
        accepts_constants(self.constants@)
    }
}

impl UnaryFactory<Partial, RecordBatch> for MergerFactory {
    type Unary = Merger;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<Merger> {
        let merger = Merger {
            allocator: SlabAllocator::new(false),
            groups: Vec::new(),
            is_sent: false,
            constants: self.constants,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_taken(merger.history@) =~= Seq::empty());
            assert(items_sent(merger.history@) =~= Seq::empty());
            assert forall|flag: u8, status: u8| #[trigger]
                group_totals(merger.groups@, flag, status) == totals_of(
                    Multiset::empty(),
                    merger.constants@,
                    flag,
                    status,
                ) by {
                totals_of_none(merger.constants@, flag, status);
            }
        }
        Built::new(merger)
    }
}

} // verus!
