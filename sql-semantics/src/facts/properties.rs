//! Facts that must hold if the definitions are right, proved for every input.

use crate::facts::aggregated_values::{
    extreme_is_found, floats_have_the_value_of_each_row, sum_adds_a_row,
};
use crate::facts::joined_rows::join_two_rows;
use crate::sql::aggregate::{
    Additions, AggregateFunction, aggregate, aggregate_to_any, are_right_results, can_return,
    evaluate_aggregate, evaluate_aggregates, evaluate_group_key, find_floats, find_group_keys,
    select_group,
};
use crate::sql::expression::{
    CompareType, Expression, and, are_conditions, choose_case, compare, evaluate, not, or,
};
use crate::sql::float::float_sum;
use crate::sql::join::{pair_with_each, product};
use crate::sql::number::{ArithmeticOperator, calculate_exactly, wrap_around};
use crate::sql::operator::{
    distinct, evaluate_each, filter, find_element, find_longest, for_each_row, passes_all, project,
    unnest,
};
use crate::sql::order::{SortKey, comes_before, limit, smaller_of, sort, take_rows};
use crate::sql::text::matches;
use crate::sql::time::{find_time_bucket, is_infinite};
use crate::sql::value::{Row, Rows, Value, find_place_of_float};
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// `WHERE column = constant` and `WHERE column <> constant` both drop a row
/// whose column is NULL.
proof fn a_comparison_with_null_drops_the_row(
    input: Rows,
    row: Row,
    column: int,
    compare_type: CompareType,
    constant: Value,
)
    requires
        0 <= column < row.len(),
        row[column] == Value::Null,
    ensures
        filter(
            input,
            seq![
                Expression::Compare {
                    left: Box::new(Expression::Column(column)),
                    compare_type,
                    right: Box::new(Expression::Constant(constant)),
                },
            ],
        ).count(row) == 0,
{
    let left = Box::new(Expression::Column(column));
    let right = Box::new(Expression::Constant(constant));
    let conditions = seq![Expression::Compare { left, compare_type, right }];
    assert(evaluate(*left, row) == Value::Null);
    assert(evaluate(conditions[0], row) == Value::Null);
}

/// `value IN (first, second)`, which is `value = first OR value = second`, is true for a
/// match beside a NULL, and NULL if there is only the NULL.
proof fn a_null_in_a_list_hides_only_a_miss(value: int, other: int)
    requires
        value != other,
    ensures
        ({
            let equals = |listed: Value| compare(Value::Integer(value), CompareType::Equal, listed);
            let match_and_null = seq![equals(Value::Integer(value)), equals(Value::Null)];
            let miss_and_null = seq![equals(Value::Integer(other)), equals(Value::Null)];
            or(match_and_null) == Value::Boolean(true) && or(miss_and_null) == Value::Null
        }),
{
    assert(seq![Value::Boolean(true), Value::Null][0] == Value::Boolean(true));
    assert(seq![Value::Boolean(false), Value::Null][1] == Value::Null);
}

/// `value BETWEEN NULL AND bound` is false for a value above the bound, whatever the NULL
/// stands for.
proof fn a_value_outside_one_bound_is_not_between(value: int, bound: int)
    requires
        bound < value,
    ensures
        and(
            seq![
                compare(Value::Integer(value), CompareType::GreaterEqual, Value::Null),
                compare(Value::Integer(value), CompareType::LessEqual, Value::Integer(bound)),
            ],
        ) == Value::Boolean(false),
{
    assert(seq![Value::Null, Value::Boolean(false)][1] == Value::Boolean(false));
}

/// Two floats are only equal if they are the same float, so that `value = value` is true for
/// NaN as well.
proof fn every_float_has_its_own_place(value: f64, other: f64)
    ensures
        find_place_of_float(value) == find_place_of_float(other) ==> value == other,
        compare(Value::Float(value), CompareType::Equal, Value::Float(value)) == Value::Boolean(
            true,
        ),
{
}

/// All numbers are before NaN, and negative ones before the others.
proof fn floats_are_in_the_order_of_their_numbers(negative: f64, number: f64, nan: f64)
    requires
        negative.is_sign_negative_spec() && !number.is_sign_negative_spec()
            && !nan.is_sign_negative_spec(),
        number.is_finite_spec() && nan.is_nan_spec(),
    ensures
        find_place_of_float(negative) < find_place_of_float(number) < find_place_of_float(nan),
{
}

/// Of no conditions, all are true and none is.
proof fn conditions_can_be_empty()
    ensures
        and(seq![]) == Value::Boolean(true),
        or(seq![]) == Value::Boolean(false),
{
}

/// `NOT (first AND second)` is `NOT first OR NOT second`, for any number of conditions.
proof fn negation_swaps_and_with_or(values: Seq<Value>)
    requires
        are_conditions(values),
    ensures
        not(and(values)) == or(values.map_values(|value: Value| not(value))),
{
    let negated = values.map_values(|value: Value| not(value));
    assert forall|i: int| 0 <= i < negated.len() implies #[trigger] negated[i] is Boolean
        || negated[i] == Value::Null by {
        assert(values[i] is Boolean || values[i] == Value::Null);
    }
    assert forall|value: Value| #[trigger]
        values.contains(value) && (value is Boolean || value == Value::Null) implies negated.contains(
        not(value),
    ) by {
        assert(negated[values.index_of(value)] == not(value));
    }
    assert forall|value: Value| #[trigger] negated.contains(value) implies values.contains(
        not(value),
    ) by {
        let i = negated.index_of(value);
        assert(values[i] is Boolean || values[i] == Value::Null);
        assert(not(value) == values[i]);
    }
}

/// A row that passes is kept as many times as the input holds it.
proof fn a_filter_keeps_duplicates(input: Rows, conditions: Seq<Expression>, row: Row)
    requires
        passes_all(conditions, row),
    ensures
        filter(input, conditions).count(row) == input.count(row),
{
}

/// Every input row is in the group of its key, and that group is in the output
/// once.
proof fn every_row_is_in_a_returned_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    row: Row,
)
    requires
        groups.len() > 0,
        input.contains(row),
    ensures
        ({
            let key = evaluate_group_key(groups, row);
            let group = select_group(input, groups, key);
            group.count(row) == input.count(row) && aggregate(input, groups, functions).count(
                key + evaluate_aggregates(functions, group),
            ) == 1
        }),
{
    let key = evaluate_group_key(groups, row);
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    assert(input.dom().contains(row));
    assert(keys.contains(key));
}

/// No group is in the output twice, not even with different aggregates.
proof fn a_group_is_returned_once(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    first: Row,
    second: Row,
)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).contains(first),
        aggregate(input, groups, functions).contains(second),
        first.take(groups.len() as int) == second.take(groups.len() as int),
    ensures
        first == second,
{
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    assert(keys.map(output_row).contains(first));
    assert(keys.map(output_row).contains(second));
    let first_key = choose|key: Row| keys.contains(key) && first == output_row(key);
    let second_key = choose|key: Row| keys.contains(key) && second == output_row(key);
    assert(first.take(groups.len() as int) == first_key);
    assert(second.take(groups.len() as int) == second_key);
}

/// A row whose value is NULL adds one to `count(*)` and nothing to
/// `count(column)`.
proof fn only_count_star_counts_nulls(group: Rows, row: Row, column: int)
    requires
        0 <= column < row.len(),
        row[column] == Value::Null,
    ensures
        evaluate_aggregate(AggregateFunction::CountStar, group.insert(row)) == Value::Integer(
            group.len() as int + 1,
        ),
        evaluate_aggregate(
            AggregateFunction::Count(Expression::Column(column)),
            group.insert(row),
        ) == evaluate_aggregate(AggregateFunction::Count(Expression::Column(column)), group),
{
    let is_counted = |row: Row| evaluate(Expression::Column(column), row) != Value::Null;
    assert(group.insert(row).filter(is_counted) =~= group.filter(is_counted));
}

/// Rows whose group key is NULL are counted together.
proof fn null_keys_are_one_group(input: Rows, column: int, first: Row, second: Row)
    requires
        0 <= column < first.len(),
        0 <= column < second.len(),
        first[column] == Value::Null,
        second[column] == Value::Null,
    ensures
        evaluate_group_key(seq![Expression::Column(column)], first) == evaluate_group_key(
            seq![Expression::Column(column)],
            second,
        ),
{
}

/// With no input rows, `count(*)` alone returns one row with 0, and with a
/// `GROUP BY` returns no row.
proof fn count_of_no_rows(groups: Seq<Expression>)
    ensures
        aggregate(Multiset::empty(), Seq::empty(), seq![AggregateFunction::CountStar])
            == Multiset::singleton(seq![Value::Integer(0)]),
        groups.len() > 0 ==> aggregate(
            Multiset::empty(),
            groups,
            seq![AggregateFunction::CountStar],
        ) == Multiset::<Row>::empty(),
{
    let functions = seq![AggregateFunction::CountStar];
    assert(evaluate_aggregates(functions, Multiset::empty()) =~= seq![Value::Integer(0)]);
    if groups.len() > 0 {
        assert(aggregate(Multiset::empty(), groups, functions) =~= Multiset::<Row>::empty());
    }
}

/// `_` is one character, however many bytes it has, and `%` can be none.
proof fn a_pattern_matches_whole_characters()
    ensures
        ({
            let a_e_b = seq![0x61u8, 0xc3, 0xa9, 0x62];
            let (any, one) = ('%' as u8, '_' as u8);
            &&& matches(a_e_b, seq![0x61, one, 0x62])
            &&& !matches(a_e_b, seq![0x61, one, one, 0x62])
            &&& matches(a_e_b, seq![any, 0x61, any, one, any])
            &&& !matches(a_e_b, seq![any, 0x61])
        }),
{
    assert(matches(seq![0x61u8, 0xc3, 0xa9, 0x62], seq![0x61, '_' as u8, 0x62])) by (compute);
    assert(!matches(seq![0x61u8, 0xc3, 0xa9, 0x62], seq![0x61, '_' as u8, '_' as u8, 0x62]))
        by (compute);
    assert(matches(
        seq![0x61u8, 0xc3, 0xa9, 0x62],
        seq!['%' as u8, 0x61, '%' as u8, '_' as u8, '%' as u8],
    )) by (compute);
    assert(!matches(seq![0x61u8, 0xc3, 0xa9, 0x62], seq!['%' as u8, 0x61])) by (compute);
}

/// Every integer has a place in a type that is too small for it, and one that fits stays as it
/// is.
proof fn an_integer_that_fits_does_not_wrap_around(value: int)
    ensures
        i8::MIN <= wrap_around(value, i8::MIN as int, i8::MAX as int) <= i8::MAX,
        i8::MIN <= value <= i8::MAX ==> wrap_around(value, i8::MIN as int, i8::MAX as int) == value,
        wrap_around(128, i8::MIN as int, i8::MAX as int) == -128,
{
    assert(wrap_around(128, -128, 127) == -128) by (compute_only);
    if i8::MIN <= value <= i8::MAX {
        vstd::arithmetic::div_mod::lemma_small_mod((value - i8::MIN) as nat, 256);
    }
}

/// What is left after dividing has the sign of the left side, and there is nothing left if
/// the division comes out even.
proof fn a_remainder_has_the_sign_of_the_left_side()
    ensures
        calculate_exactly(7, ArithmeticOperator::Remainder, 2) == Some(1int),
        calculate_exactly(-7, ArithmeticOperator::Remainder, 2) == Some(-1int),
        calculate_exactly(7, ArithmeticOperator::Remainder, -2) == Some(1int),
        calculate_exactly(-8, ArithmeticOperator::Remainder, 2) == Some(0int),
        calculate_exactly(7, ArithmeticOperator::Remainder, 0) is None,
{
}

/// `CASE` takes the first result whose condition is true. NULL is not true.
proof fn a_case_takes_the_first_match(first: Value, second: Value, third: Value, otherwise: Value)
    ensures
        ({
            let results = seq![first, second, third];
            let null_then_true = seq![Value::Null, Value::Boolean(true), Value::Boolean(true)];
            &&& choose_case(null_then_true, results, otherwise) == second
            &&& choose_case(seq![Value::Null], results, otherwise) == otherwise
        }),
{
    reveal_with_fuel(choose_case, 4);
}

/// A bucket starts no later than any time in it, and ends after it. This goes for times
/// before 1970 as well.
proof fn a_time_is_in_its_bucket(width: int, origin: int, time: int)
    requires
        width > 0,
        !is_infinite(time),
    ensures
        find_time_bucket(Value::Integer(width), Value::Integer(origin), Value::Timestamp(time))
            matches Value::Timestamp(start) && {
            &&& start <= time < start + width * 1000
            &&& (start - origin * 1000) % (width * 1000) == 0
        },
{
    let (width, origin) = (width * 1000, origin * 1000);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(time - origin, width);
    let buckets = (time - origin) / width;
    assert(width * buckets == buckets * width) by (nonlinear_arith);
    vstd::arithmetic::div_mod::lemma_mod_multiples_basic(buckets, width);
}

/// Without a value other than NULL there is nothing to add up or to compare. A `sum` is
/// NULL then, and not 0.
proof fn aggregates_of_only_nulls_are_null(argument: Expression, group: Rows)
    requires
        forall|row: Row| #[trigger] group.count(row) > 0 ==> evaluate(argument, row) == Value::Null,
    ensures
        evaluate_aggregate(AggregateFunction::Sum(argument), group) == Value::Null,
        evaluate_aggregate(AggregateFunction::Min(argument), group) == Value::Null,
        evaluate_aggregate(AggregateFunction::Max(argument), group) == Value::Null,
{
}

/// Where each function has one right value, [`aggregate_to_any`] allows just the output of
/// [`aggregate`].
proof fn one_right_value_makes_one_right_output(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Rows,
)
    requires
        forall|i: int|
            0 <= i < functions.len() ==> !((#[trigger] functions[i]) is SumOfFloats
                || functions[i] is First || functions[i] is AnyValue),
    ensures
        aggregate_to_any(input, groups, functions)(output) <==> output == aggregate(
            input,
            groups,
            functions,
        ),
{
    let keys = find_group_keys(input, groups);
    let exact = |key: Row| evaluate_aggregates(functions, select_group(input, groups, key));
    assert(are_right_results(exact, input, groups, functions));
    let rows_of = |results: spec_fn(Row) -> Row|
        Multiset::from_set(keys.map(|key: Row| key + results(key)));
    assert forall|results: spec_fn(Row) -> Row| #[trigger]
        are_right_results(results, input, groups, functions) implies rows_of(results) == rows_of(
        exact,
    ) by {
        assert forall|key: Row| #[trigger] keys.contains(key) implies results(key) == exact(
            key,
        ) by {
            assert(results(key) =~= exact(key));
        }
        assert(keys.map(|key: Row| key + results(key)) =~= keys.map(|key: Row| key + exact(key)));
    }
    if groups.len() == 0 {
        let no_key = Seq::<Value>::empty();
        assert(select_group(input, groups, no_key) =~= input) by {
            assert forall|row: Row| evaluate_group_key(groups, row) == no_key by {
                assert(evaluate_group_key(groups, row) =~= no_key);
            }
        }
        assert(no_key + exact(no_key) =~= exact(no_key));
        let rows = keys.map(|key: Row| key + exact(key));
        assert(keys.contains(no_key));
        assert(rows.contains(no_key + exact(no_key)));
        assert(rows =~= set![exact(no_key)]);
        assert(rows_of(exact) =~= Multiset::singleton(exact(no_key)));
    } else {
        assert(keys.map(|key: Row| key + exact(key)) =~= keys.map(
            |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
        ));
    }
    assert(aggregate(input, groups, functions) == rows_of(exact));
}

/// Two floats can be added up either way around, with or without a zero to start with.
proof fn a_sum_of_floats_can_be_in_any_order(first: f64, second: f64, group: Rows)
    requires
        group == Multiset::empty().insert(seq![Value::Float(first)]).insert(
            seq![Value::Float(second)],
        ),
    ensures
        ({
            let sum = AggregateFunction::SumOfFloats(Expression::Column(0));
            &&& can_return(sum, group, Value::Float(float_sum(first, second)))
            &&& can_return(sum, group, Value::Float(float_sum(second, first)))
            &&& can_return(
                sum,
                group,
                Value::Float(float_sum(float_sum(0.0f64, first), second)),
            )
        }),
{
    let column = Expression::Column(0);
    let (row, other) = (seq![Value::Float(first)], seq![Value::Float(second)]);
    let nothing = Multiset::<Row>::empty();
    floats_have_the_value_of_each_row(column, nothing, row);
    floats_have_the_value_of_each_row(column, nothing.insert(row), other);
    assert(group.count(row) > 0);
    let (left, right) = (Additions::Float(first), Additions::Float(second));
    let ways = [
        Additions::Add(Box::new(left), Box::new(right)),
        Additions::Add(Box::new(right), Box::new(left)),
        Additions::Add(
            Box::new(Additions::Add(Box::new(Additions::Zero), Box::new(left))),
            Box::new(right),
        ),
    ];
    reveal_with_fuel(Additions::floats, 4);
    reveal_with_fuel(Additions::result, 4);
    assert forall|i: int| 0 <= i < 3 implies (#[trigger] ways[i]).floats() == find_floats(
        column,
        group,
    ) by {
        assert(ways[i].floats() =~= find_floats(column, group));
    }
    assert(ways[0].result() == float_sum(first, second));
    assert(ways[1].result() == float_sum(second, first));
}

/// A row that is there twice is added twice, and NULL is left out.
proof fn sum_takes_every_row(one: Row, two: Row, null: Row)
    requires
        one == seq![Value::Integer(1)],
        two == seq![Value::Integer(2)],
        null == seq![Value::Null],
    ensures
        evaluate_aggregate(
            AggregateFunction::Sum(Expression::Column(0)),
            Multiset::empty().insert(one).insert(two).insert(two).insert(null),
        ) == Value::Integer(5),
        evaluate_aggregate(
            AggregateFunction::Max(Expression::Column(0)),
            Multiset::empty().insert(one).insert(two).insert(two).insert(null),
        ) == Value::Integer(2),
{
    let column = Expression::Column(0);
    let nothing = Multiset::<Row>::empty();
    let group = nothing.insert(one).insert(two).insert(two).insert(null);
    sum_adds_a_row(column, nothing, one);
    sum_adds_a_row(column, nothing.insert(one), two);
    sum_adds_a_row(column, nothing.insert(one).insert(two), two);
    sum_adds_a_row(column, nothing.insert(one).insert(two).insert(two), null);
    assert(group.count(two) > 0);
    extreme_is_found(2, column, CompareType::GreaterEqual, group);
}

/// `FROM left, right` has as many rows as there are pairs, and each pair is one of them.
proof fn product_has_every_pair(left: Rows, right: Rows, row: Row, other: Row)
    ensures
        product(left, right).len() == left.len() * right.len(),
        left.count(row) > 0 && right.count(other) > 0 ==> product(left, right).count(row + other)
            > 0,
    decreases left.len(),
{
    if left.len() == 0 {
        assert(left.len() * right.len() == 0) by (nonlinear_arith)
            requires
                left.len() == 0,
        ;
    } else {
        let chosen = left.choose();
        let rest = left.remove(chosen);
        product_has_every_pair(rest, right, row, other);
        each_pair_is_there(chosen, right, other);
        assert(left.len() * right.len() == rest.len() * right.len() + right.len())
            by (nonlinear_arith)
            requires
                left.len() == rest.len() + 1,
        ;
    }
}

proof fn each_pair_is_there(row: Row, others: Rows, other: Row)
    ensures
        pair_with_each(row, others).len() == others.len(),
        others.count(other) > 0 ==> pair_with_each(row, others).count(row + other) > 0,
    decreases others.len(),
{
    if others.len() > 0 {
        each_pair_is_there(row, others.remove(others.choose()), other);
    }
}

/// `ON left = right` does not join two rows whose keys are NULL.
proof fn null_keys_do_not_match(row: Row, other: Row)
    requires
        row == seq![Value::Null],
        other == seq![Value::Null],
    ensures
        filter(
            product(Multiset::singleton(row), Multiset::singleton(other)),
            seq![
                Expression::Compare {
                    left: Box::new(Expression::Column(0)),
                    compare_type: CompareType::Equal,
                    right: Box::new(Expression::Column(1)),
                },
            ],
        ).len() == 0,
{
    let conditions = seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(1)),
        },
    ];
    join_two_rows(row, other, conditions);
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(conditions[0], row + other) == Value::Null);
    assert(!passes_all(conditions, row + other));
}

/// Sorting one column: of two rows in the wrong order, only the other order is right. NULL
/// stays at the end in both directions.
proof fn sort_puts_the_smaller_value_first(smaller: Row, larger: Row, null: Row)
    requires
        smaller == seq![Value::Integer(1)],
        larger == seq![Value::Integer(2)],
        null == seq![Value::Null],
    ensures
        ({
            let ascending = seq![
                SortKey {
                    expression: Expression::Column(0),
                    is_descending: false,
                    has_nulls_first: false,
                },
            ];
            let descending = seq![SortKey { is_descending: true, ..ascending[0] }];
            let input = Multiset::empty().insert(smaller).insert(larger).insert(null);
            &&& sort(input, ascending)(seq![smaller, larger, null])
            &&& !sort(input, ascending)(seq![larger, smaller, null])
            &&& sort(input, descending)(seq![larger, smaller, null])
            &&& !sort(input, descending)(seq![null, larger, smaller])
        }),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    reveal_with_fuel(comes_before, 2);
    let input = Multiset::empty().insert(smaller).insert(larger).insert(null);
    let nothing = Seq::<Row>::empty();
    let ascending = seq![smaller, larger, null];
    let descending = seq![larger, smaller, null];
    assert(ascending =~= nothing.push(smaller).push(larger).push(null));
    assert(descending =~= nothing.push(larger).push(smaller).push(null));
    assert(ascending.to_multiset() =~= input);
    assert(descending.to_multiset() =~= input);
    assert(descending[0] == larger && descending[1] == smaller);
    let nulls_first = seq![null, larger, smaller];
    assert(nulls_first[0] == null && nulls_first[1] == larger);
}

/// Without `ORDER BY`, a `LIMIT` can return any of the rows, but not another one.
proof fn limit_returns_rows_of_the_input(
    input: Rows,
    row_count: int,
    skipped: int,
    output: Seq<Row>,
    row: Row,
)
    requires
        0 <= row_count,
        0 <= skipped,
        limit(sort(input, seq![]), Value::Integer(row_count), Value::Integer(skipped))(output),
        output.contains(row),
    ensures
        input.count(row) > 0,
        output.len() <= row_count,
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    let rows = choose|rows: Seq<Row>| #[trigger]
        sort(input, seq![])(rows) && output == take_rows(rows, row_count, skipped);
    let i = output.index_of(row);
    assert(rows[smaller_of(skipped, rows.len() as int) + i] == row);
    assert(rows.contains(row));
}

/// Projecting one more row adds the values on that row, whichever row the definition of
/// `project` starts with.
pub proof fn project_adds_a_row(input: Rows, expressions: Seq<Expression>, row: Row)
    ensures
        project(input.insert(row), expressions) == project(input, expressions).insert(
            evaluate_each(expressions, row),
        ),
    decreases input.len(),
{
    let all = input.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= input);
    } else {
        let others = input.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= input);
        project_adds_a_row(others, expressions, row);
        project_adds_a_row(others, expressions, first);
        let projected = project(others, expressions);
        let (value, first_value) = (
            evaluate_each(expressions, row),
            evaluate_each(expressions, first),
        );
        assert(projected.insert(value).insert(first_value) =~= projected.insert(
            first_value,
        ).insert(value));
    }
}

/// One more row adds the rows created for it, whichever row the definition of `for_each_row`
/// starts with.
pub proof fn for_each_row_adds_a_row(input: Rows, create: spec_fn(Row) -> Rows, row: Row)
    ensures
        for_each_row(input.insert(row), create) == for_each_row(input, create).add(create(row)),
    decreases input.len(),
{
    let all = input.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= input);
    } else {
        let others = input.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= input);
        for_each_row_adds_a_row(others, create, row);
        for_each_row_adds_a_row(others, create, first);
        let created = for_each_row(others, create);
        assert(created.add(create(row)).add(create(first)) =~= created.add(create(first)).add(
            create(row),
        ));
    }
}

/// A row that is there twice is returned once.
proof fn distinct_drops_duplicates(input: Rows, row: Row)
    ensures
        distinct(input).count(row) == if input.count(row) > 0 {
            1nat
        } else {
            0
        },
{
}

/// The second list is shorter, so it has NULL in the second row.
proof fn unnest_fills_up_shorter_lists(first: Value, second: Value, other: Value)
    ensures
        ({
            let lists = seq![
                seq![Expression::Constant(first), Expression::Constant(second)],
                seq![Expression::Column(0)],
            ];
            unnest(Multiset::singleton(seq![other]), lists) == Multiset::empty().insert(
                seq![other, first, other],
            ).insert(seq![other, second, Value::Null])
        }),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    let lists = seq![
        seq![Expression::Constant(first), Expression::Constant(second)],
        seq![Expression::Column(0)],
    ];
    let row = seq![other];
    let nothing = Multiset::<Row>::empty();
    let create = |row: Row|
        Seq::new(
            find_longest(lists),
            |i: int| row + lists.map_values(|list: Seq<Expression>| find_element(list, i, row)),
        ).to_multiset();
    reveal_with_fuel(find_longest, 3);
    assert(lists.drop_last().last() == lists[0]);
    assert(find_longest(lists) == 2);
    for_each_row_adds_a_row(nothing, create, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    let created = Seq::new(
        2,
        |i: int| row + lists.map_values(|list: Seq<Expression>| find_element(list, i, row)),
    );
    let (first_row, second_row) = (seq![other, first, other], seq![other, second, Value::Null]);
    assert(created[0] =~= first_row);
    assert(created[1] =~= second_row);
    assert(created =~= Seq::empty().push(first_row).push(second_row));
    assert(nothing.add(created.to_multiset()) =~= nothing.insert(first_row).insert(second_row));
}

} // verus!
