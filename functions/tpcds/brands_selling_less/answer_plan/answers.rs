//! Which rows the plan makes of the details: one for the four ids of each brand that sold less
//! in the later year, going by the sums over the details of each of the two years that differ.

use super::details::{are_same, column_is_compared, columns_are_compared, one_condition_is_all};
use super::plan_parts::{
    are_equal, both_years, compared_columns, compared_sums, compared_years, count_as_float,
    distinct_details, int32_numbers, is_earlier_year, is_in_years, is_later_year, is_value_of,
    ratio_of_counts, sells_less, seven_columns, summed_details, sums_of_details, sums_of_years,
    year_and_ids, year_before,
};
use super::row_sets::{
    count_pairs, find_rows_of_pair, has_each_row_once, have_width, pair_is_in_product,
    pairs_of_single_rows_are_single, projected_rows_have_sources,
    row_of_one_source_is_projected_once, source_is_projected,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{
    CompareType, Expression, compare, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, cast};
use sql_semantics::sql::operator::{distinct, evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether a value is a whole number or NULL.
pub open spec fn is_integer_or_null(value: Value) -> bool {
    value is Integer || value == Value::Null
}

/// Whether every detail has seven values, of which the year and the four ids are whole numbers
/// or NULL.
pub open spec fn are_details(details: Rows) -> bool {
    forall|detail: Row| #[trigger]
        details.count(detail) > 0 ==> detail.len() == 7 && forall|column: int|
            0 <= column < 5 ==> is_integer_or_null(#[trigger] detail[column])
}

/// The key of the group of a year and four ids.
pub open spec fn group_key(year: Value, ids: Seq<Value>) -> Row {
    seq![year, ids[0], ids[1], ids[2], ids[3]]
}

/// The details of a year and four ids, each once.
pub open spec fn details_of_group(details: Rows, year: Value, ids: Seq<Value>) -> Rows {
    select_group(distinct(details), year_and_ids(), group_key(year, ids))
}

/// The sum of the quantities and the sum of the amounts of a year and four ids.
pub open spec fn sums_of_group(details: Rows, year: Value, ids: Seq<Value>) -> Row {
    evaluate_aggregates(sums_of_details(), details_of_group(details, year, ids))
}

/// The row that the plan has for the sums of a year and four ids.
pub open spec fn sums_row(details: Rows, year: Value, ids: Seq<Value>) -> Row {
    group_key(year, ids) + sums_of_group(details, year, ids)
}

/// Whether a row is the one that the plan has for the sums of its year and its ids, which have
/// a detail.
#[verifier::opaque]
pub open spec fn is_sums_row(details: Rows, row: Row) -> bool {
    &&& details_of_group(details, row[0], row.subrange(1, 5)).len() > 0
    &&& row == sums_row(details, row[0], row.subrange(1, 5))
}

/// A quantity as the float that the plan divides.
pub open spec fn float_of_count(count: Value) -> Value {
    cast(cast(count, NumberType::Decimal { precision: 17, scale: 2 }), NumberType::Double)
}

/// The quantity of the later year divided by that of the earlier one.
pub open spec fn find_ratio(now: Value, before: Value) -> Value {
    calculate(
        float_of_count(now),
        ArithmeticOperator::Divide,
        float_of_count(before),
        NumberType::Double,
    )
}

/// Whether the plan finds a ratio below the bound.
pub open spec fn is_below(ratio: Value, bound: Value) -> bool {
    compare(ratio, CompareType::Less, bound) == Value::Boolean(true)
}

/// The year before `later`, as the plan calculates it.
pub open spec fn find_year_before(later: Value) -> Value {
    calculate(later, ArithmeticOperator::Subtract, Value::Integer(1), int32_numbers())
}

/// Whether these are four ids, none of which is NULL.
pub open spec fn are_ids(ids: Seq<Value>) -> bool {
    ids.len() == 4 && forall|i: int| 0 <= i < 4 ==> (#[trigger] ids[i]) is Integer
}

/// Whether the plan returns a row for four ids: both years have a detail for them, and the
/// later year sold less than the bound allows.
pub open spec fn has_answer(
    details: Rows,
    later: Value,
    earlier: Value,
    bound: Value,
    ids: Seq<Value>,
) -> bool {
    &&& are_ids(ids)
    &&& later is Integer
    &&& details_of_group(details, later, ids).len() > 0
    &&& details_of_group(details, earlier, ids).len() > 0
    &&& is_below(
        find_ratio(
            sums_of_group(details, later, ids)[0],
            sums_of_group(details, earlier, ids)[0],
        ),
        bound,
    )
}

/// The row that is made of the sums of the later year and those of the earlier one.
pub open spec fn compare_sums(now: Row, before: Row) -> Row {
    seq![
        before[0],
        now[0],
        now[1],
        now[2],
        now[3],
        now[4],
        before[5],
        now[5],
        calculate(now[5], ArithmeticOperator::Subtract, before[5], NumberType::HugeInteger),
        calculate(
            now[6],
            ArithmeticOperator::Subtract,
            before[6],
            NumberType::Decimal { precision: 38, scale: 2 },
        ),
    ]
}

/// The row that the plan returns for four ids.
pub open spec fn answer_of(details: Rows, later: Value, earlier: Value, ids: Seq<Value>) -> Row {
    compare_sums(sums_row(details, later, ids), sums_row(details, earlier, ids))
}

/// Whether the plan returns `row`.
pub open spec fn is_answer(
    details: Rows,
    later: Value,
    earlier: Value,
    bound: Value,
    row: Row,
) -> bool {
    let ids = row.subrange(2, 6);
    has_answer(details, later, earlier, bound, ids) && row == answer_of(
        details,
        later,
        earlier,
        ids,
    )
}

/// Grouping by all columns and leaving out nothing keeps every detail once.
pub proof fn details_are_kept_once(details: Rows)
    requires
        have_width(details, 7),
    ensures
        distinct_details(details) == distinct(details),
{
    broadcast use {
        vstd::multiset::Multiset::dom_ensures,
        vstd::set::group_set_lemmas,
        vstd::set::Set::lemma_map_contains,
    };

    let groups = seven_columns();
    let no_sums = Seq::<AggregateFunction>::empty();
    let grouped = aggregate(details, groups, no_sums);
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = details.dom().map(key_of);
    let output_row = |key: Row|
        key + evaluate_aggregates(no_sums, select_group(details, groups, key));
    assert forall|row: Row| #[trigger] details.count(row) > 0 implies key_of(row) == row
        && output_row(row) == row by {
        assert(key_of(row) =~= row);
        assert(output_row(row) =~= row);
    }
    assert forall|row: Row| keys.map(output_row).contains(row) == details.dom().contains(row) by {
        if keys.map(output_row).contains(row) {
            let key = choose|key: Row| keys.contains(key) && row == output_row(key);
            let detail = choose|detail: Row| details.dom().contains(detail) && key == key_of(detail);
            assert(details.count(detail) > 0);
        }
        if details.dom().contains(row) {
            assert(details.count(row) > 0);
            assert(keys.contains(key_of(row)));
            assert(row == output_row(key_of(row)));
        }
    }
    assert(keys.map(output_row) =~= details.dom());
    assert(grouped == distinct(details));
    assert forall|row: Row| #[trigger] grouped.count(row) > 0 implies evaluate_each(groups, row)
        == row by {
        assert(details.count(row) > 0);
        assert(evaluate_each(groups, row) =~= row);
    }
    all_columns_are_the_row(grouped, groups);
}

/// The key of the group that a row with seven values is in.
pub proof fn key_of_group_has_year_and_ids(row: Row)
    requires
        row.len() == 7,
    ensures
        evaluate_group_key(year_and_ids(), row) == group_key(row[0], row.subrange(1, 5)),
{
    assert(evaluate_group_key(year_and_ids(), row) =~= group_key(row[0], row.subrange(1, 5)));
}

/// The sums have one row for each year and four ids that have a detail.
pub proof fn sums_are_of_groups(details: Rows, row: Row)
    requires
        have_width(details, 7),
    ensures
        summed_details(details).count(row) == if is_sums_row(details, row) {
            1nat
        } else {
            0
        },
{
    broadcast use {
        vstd::multiset::Multiset::dom_ensures,
        vstd::set::group_set_lemmas,
        vstd::set::Set::lemma_map_contains,
    };

    reveal(is_sums_row);
    details_are_kept_once(details);
    let kept = distinct(details);
    let groups = year_and_ids();
    let sums = sums_of_details();
    let summed = aggregate(kept, groups, sums);
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = kept.dom().map(key_of);
    let output_row = |key: Row| key + evaluate_aggregates(sums, select_group(kept, groups, key));
    assert forall|other: Row| #[trigger] summed.count(other) > 0 implies evaluate_each(
        seven_columns(),
        other,
    ) == other by {
        assert(keys.map(output_row).contains(other));
        let key = choose|key: Row| keys.contains(key) && other == output_row(key);
        let detail = choose|detail: Row| kept.dom().contains(detail) && key == key_of(detail);
        assert(key.len() == 5);
        assert(evaluate_aggregates(sums, select_group(kept, groups, key)).len() == 2);
        assert(evaluate_each(seven_columns(), other) =~= other);
    }
    all_columns_are_the_row(summed, seven_columns());
    assert(summed_details(details) == summed);
    if summed.count(row) > 0 {
        assert(keys.map(output_row).contains(row));
        let key = choose|key: Row| keys.contains(key) && row == output_row(key);
        let detail = choose|detail: Row| kept.dom().contains(detail) && key == key_of(detail);
        assert(details.count(detail) > 0);
        key_of_group_has_year_and_ids(detail);
        assert(row[0] == detail[0]);
        assert(row.subrange(1, 5) =~= detail.subrange(1, 5));
        assert(select_group(kept, groups, key).count(detail) > 0);
        assert(is_sums_row(details, row));
    }
    if is_sums_row(details, row) {
        let key = group_key(row[0], row.subrange(1, 5));
        let group = select_group(kept, groups, key);
        let detail = group.choose();
        assert(group.count(detail) > 0);
        assert(kept.dom().contains(detail));
        assert(keys.contains(key_of(detail)));
        assert(row == output_row(key));
        assert(keys.map(output_row).contains(row));
    }
}

/// The year and the four ids of a row of sums are whole numbers or NULL, and it has seven
/// values.
pub proof fn sums_have_year_and_ids(details: Rows, row: Row)
    requires
        are_details(details),
        is_sums_row(details, row),
    ensures
        row.len() == 7,
        forall|column: int| 0 <= column < 5 ==> is_integer_or_null(#[trigger] row[column]),
{
    broadcast use {vstd::multiset::Multiset::dom_ensures, vstd::set::group_set_lemmas};

    reveal(is_sums_row);
    let key = group_key(row[0], row.subrange(1, 5));
    let group = details_of_group(details, row[0], row.subrange(1, 5));
    let detail = group.choose();
    assert(group.count(detail) > 0);
    assert(details.count(detail) > 0);
    key_of_group_has_year_and_ids(detail);
    assert(sums_of_group(details, row[0], row.subrange(1, 5)).len() == 2);
    assert forall|column: int| 0 <= column < 5 implies is_integer_or_null(
        #[trigger] row[column],
    ) by {
        assert(key[column] == detail[column]);
        assert(row[column] == key[column]);
    }
}

/// The year before a whole number is another whole number.
proof fn year_before_is_another(later: int)
    ensures
        find_year_before(Value::Integer(later)) is Integer,
        find_year_before(Value::Integer(later)) != Value::Integer(later),
{
    let width = i32::MAX as int - i32::MIN as int + 1;
    assert(width == 4294967296);
    let from_smallest = later - 1 - i32::MIN as int;
    let wrapped = sql_semantics::sql::number::wrap_around(
        later - 1,
        i32::MIN as int,
        i32::MAX as int,
    );
    assert(wrapped == i32::MIN as int + from_smallest % 4294967296);
    assert(find_year_before(Value::Integer(later)) == Value::Integer(wrapped));
    assert(from_smallest % 4294967296 != from_smallest + 1);
}

/// Comparing a column with what an expression gives compares its value with that.
proof fn column_is_compared_with(column: int, value: Expression, row: Row)
    ensures
        evaluate(is_value_of(column, value), row) == compare(
            row[column],
            CompareType::Equal,
            evaluate(value, row),
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// The plan calculates the year before `later`.
proof fn year_before_is_calculated(later: Value, row: Row)
    ensures
        evaluate(year_before(later, Value::Integer(1)), row) == find_year_before(later),
{
    reveal_with_fuel(evaluate, 2);
}

/// One of two conditions holds if one of them is true, when both are true or false.
proof fn either_condition_holds(first: Expression, second: Expression, row: Row)
    requires
        evaluate(first, row) is Boolean,
        evaluate(second, row) is Boolean,
    ensures
        (evaluate(Expression::Or(seq![first, second]), row) == Value::Boolean(true)) == (evaluate(
            first,
            row,
        ) == Value::Boolean(true) || evaluate(second, row) == Value::Boolean(true)),
{
    let values = evaluate_operands(seq![first, second], row);
    assert(values =~= seq![evaluate(first, row), evaluate(second, row)]);
    assert(evaluate(Expression::Or(seq![first, second]), row) == or(values));
    if evaluate(first, row) == Value::Boolean(true) {
        assert(values[0] == Value::Boolean(true));
    }
    if evaluate(second, row) == Value::Boolean(true) {
        assert(values[1] == Value::Boolean(true));
    }
    if or(values) == Value::Boolean(true) {
        let i = choose|i: int| 0 <= i < values.len() && values[i] == Value::Boolean(true);
    }
}

/// Neither of two conditions holds if both are NULL.
proof fn neither_condition_holds(first: Expression, second: Expression, row: Row)
    requires
        evaluate(first, row) == Value::Null,
        evaluate(second, row) == Value::Null,
    ensures
        evaluate(Expression::Or(seq![first, second]), row) != Value::Boolean(true),
{
    let values = evaluate_operands(seq![first, second], row);
    assert(values =~= seq![evaluate(first, row), evaluate(second, row)]);
    assert(evaluate(Expression::Or(seq![first, second]), row) == or(values));
    assert(values[0] == Value::Null && values[1] == Value::Null);
    assert(!values.contains(Value::Boolean(true)));
}

/// Whether a row passes the conditions on the year, if its year is a whole number or NULL.
proof fn years_are_compared(later: int, row: Row)
    requires
        is_integer_or_null(row[0]),
    ensures
        ({
            let later_year = Value::Integer(later);
            let earlier_year = find_year_before(later_year);
            let one = Value::Integer(1);
            &&& passes_all(is_later_year(later_year), row) == (row[0] == later_year)
            &&& passes_all(is_earlier_year(later_year, one), row) == (row[0] == earlier_year)
            &&& passes_all(is_in_years(later_year, one), row) == (row[0] == later_year || row[0]
                == earlier_year)
        }),
{
    let later_year = Value::Integer(later);
    let earlier_year = find_year_before(later_year);
    let one = Value::Integer(1);
    let before = year_before(later_year, one);
    year_before_is_another(later);
    year_before_is_calculated(later_year, row);
    let is_later = is_value_of(0, Expression::Constant(later_year));
    let is_earlier = is_value_of(0, before);
    one_condition_is_all(is_later, row);
    one_condition_is_all(is_earlier, row);
    column_is_compared(0, later_year, row);
    column_is_compared_with(0, before, row);
    let either = Expression::Or(seq![is_later, is_earlier]);
    one_condition_is_all(either, row);
    assert(is_in_years(later_year, one) =~= seq![either]);
    if row[0] is Integer {
        either_condition_holds(is_later, is_earlier, row);
    } else {
        neither_condition_holds(is_later, is_earlier, row);
    }
}

/// The sums of the later year, as the plan picks them from the sums of the two years.
pub open spec fn later_sums(details: Rows, later: Value) -> Rows {
    filter(sums_of_years(details, later, Value::Integer(1)), is_later_year(later))
}

/// The sums of the earlier year.
pub open spec fn earlier_sums(details: Rows, later: Value) -> Rows {
    filter(
        sums_of_years(details, later, Value::Integer(1)),
        is_earlier_year(later, Value::Integer(1)),
    )
}

/// The sums of the two years are the rows of sums with one of these years, each once.
proof fn sums_of_years_are_picked(details: Rows, later: int)
    requires
        are_details(details),
    ensures
        sums_of_years(details, Value::Integer(later), Value::Integer(1)) == filter(
            summed_details(details),
            is_in_years(Value::Integer(later), Value::Integer(1)),
        ),
{
    let later_year = Value::Integer(later);
    let one = Value::Integer(1);
    let summed = summed_details(details);
    let in_years = filter(summed, is_in_years(later_year, one));
    assert forall|other: Row| #[trigger] in_years.count(other) > 0 implies evaluate_each(
        seven_columns(),
        other,
    ) == other by {
        sums_are_of_groups(details, other);
        sums_have_year_and_ids(details, other);
        assert(evaluate_each(seven_columns(), other) =~= other);
    }
    all_columns_are_the_row(in_years, seven_columns());
}

/// The sums of each of the two years are the rows of sums with that year, each once.
proof fn sums_of_a_year_are_picked(details: Rows, later: int, row: Row)
    requires
        are_details(details),
    ensures
        ({
            let later_year = Value::Integer(later);
            &&& later_sums(details, later_year).count(row) == if is_sums_row(details, row)
                && row[0] == later_year {
                1nat
            } else {
                0
            }
            &&& earlier_sums(details, later_year).count(row) == if is_sums_row(details, row)
                && row[0] == find_year_before(later_year) {
                1nat
            } else {
                0
            }
        }),
{
    sums_of_years_are_picked(details, later);
    sums_are_of_groups(details, row);
    if is_sums_row(details, row) {
        sums_have_year_and_ids(details, row);
        years_are_compared(later, row);
    }
}

/// Whether the plan joins the sums of the later year with those of the earlier one.
pub open spec fn sell_less(now: Row, before: Row, bound: Value) -> bool {
    &&& are_same(now[1], before[1])
    &&& are_same(now[2], before[2])
    &&& are_same(now[3], before[3])
    &&& are_same(now[4], before[4])
    &&& is_below(find_ratio(now[5], before[5]), bound)
}

/// The plan casts the quantity of a column twice.
proof fn count_is_cast(column: int, row: Row)
    ensures
        evaluate(count_as_float(column), row) == float_of_count(row[column]),
{
    reveal_with_fuel(evaluate, 3);
}

/// The plan divides the quantities of the two years.
proof fn ratio_is_calculated(row: Row)
    ensures
        evaluate(ratio_of_counts(), row) == find_ratio(row[5], row[12]),
{
    count_is_cast(5, row);
    count_is_cast(12, row);
    assert(evaluate(ratio_of_counts(), row) == calculate(
        evaluate(count_as_float(5), row),
        ArithmeticOperator::Divide,
        evaluate(count_as_float(12), row),
        NumberType::Double,
    ));
}

/// The plan compares the ratio with the bound.
proof fn ratio_is_compared(bound: Value, row: Row)
    ensures
        evaluate(sells_less(bound)[4], row) == compare(
            find_ratio(row[5], row[12]),
            CompareType::Less,
            bound,
        ),
{
    ratio_is_calculated(row);
    let condition = Expression::Compare {
        left: Box::new(ratio_of_counts()),
        compare_type: CompareType::Less,
        right: Box::new(Expression::Constant(bound)),
    };
    assert(sells_less(bound)[4] == condition);
    assert(evaluate(condition, row) == compare(
        evaluate(ratio_of_counts(), row),
        CompareType::Less,
        evaluate(Expression::Constant(bound), row),
    ));
}

/// Whether the plan joins two rows of sums.
proof fn pair_of_sums_is_joined(now: Row, before: Row, bound: Value)
    requires
        now.len() == 7,
        before.len() == 7,
    ensures
        passes_all(sells_less(bound), now + before) == sell_less(now, before, bound),
{
    let pair = now + before;
    let conditions = sells_less(bound);
    columns_are_compared(1, 8, pair);
    columns_are_compared(2, 9, pair);
    columns_are_compared(3, 10, pair);
    columns_are_compared(4, 11, pair);
    ratio_is_compared(bound, pair);
    assert(conditions[0] == are_equal(1, 8));
    assert(conditions[1] == are_equal(2, 9));
    assert(conditions[2] == are_equal(3, 10));
    assert(conditions[3] == are_equal(4, 11));
    assert(conditions.len() == 5);
}

/// The sums of the later year, and the year and the sums of the earlier one.
pub open spec fn sums_of_both(now: Row, before: Row) -> Row {
    seq![
        now[0],
        now[1],
        now[2],
        now[3],
        now[4],
        now[5],
        now[6],
        before[0],
        before[5],
        before[6],
    ]
}

/// What the plan keeps of two rows of sums that it joins.
proof fn pair_of_sums_is_kept(now: Row, before: Row)
    requires
        now.len() == 7,
        before.len() == 7,
    ensures
        evaluate_each(both_years(), now + before) == sums_of_both(now, before),
{
    assert(evaluate_each(both_years(), now + before) =~= sums_of_both(now, before));
}

/// What the plan calculates from the sums of both years.
proof fn sums_of_both_are_compared(now: Row, before: Row)
    ensures
        evaluate_each(compared_columns(), sums_of_both(now, before)) == compare_sums(now, before),
{
    let both = sums_of_both(now, before);
    let columns = compared_columns();
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(columns[8], both) == calculate(
        now[5],
        ArithmeticOperator::Subtract,
        before[5],
        NumberType::HugeInteger,
    ));
    assert(evaluate(columns[9], both) == calculate(
        now[6],
        ArithmeticOperator::Subtract,
        before[6],
        NumberType::Decimal { precision: 38, scale: 2 },
    ));
    assert(evaluate_each(columns, both) =~= compare_sums(now, before));
}

/// Two values that the plan finds equal are the same whole number.
proof fn same_numbers_are_equal(left: Value, right: Value)
    requires
        is_integer_or_null(left),
        is_integer_or_null(right),
    ensures
        are_same(left, right) == (left is Integer && left == right),
{
}

/// Rows of sums that the plan joins have the same four ids, none of which is NULL.
proof fn joined_sums_have_the_same_ids(details: Rows, now: Row, before: Row, bound: Value)
    requires
        are_details(details),
        is_sums_row(details, now),
        is_sums_row(details, before),
        sell_less(now, before, bound),
    ensures
        now.subrange(1, 5) == before.subrange(1, 5),
        are_ids(now.subrange(1, 5)),
{
    sums_have_year_and_ids(details, now);
    sums_have_year_and_ids(details, before);
    same_numbers_are_equal(now[1], before[1]);
    same_numbers_are_equal(now[2], before[2]);
    same_numbers_are_equal(now[3], before[3]);
    same_numbers_are_equal(now[4], before[4]);
    assert(now.subrange(1, 5) =~= before.subrange(1, 5));
}

/// The rows of sums of the two years that the plan joins.
pub open spec fn joined_sums(details: Rows, later: Value, bound: Value) -> Rows {
    filter(product(later_sums(details, later), earlier_sums(details, later)), sells_less(bound))
}

/// Whether these are the sums of the later year and those of the earlier one for the same four
/// ids, which the plan joins.
pub open spec fn are_joined_sums(
    details: Rows,
    later: Value,
    bound: Value,
    now: Row,
    before: Row,
) -> bool {
    &&& is_sums_row(details, now)
    &&& now[0] == later
    &&& is_sums_row(details, before)
    &&& before[0] == find_year_before(later)
    &&& sell_less(now, before, bound)
    &&& now.len() == 7
    &&& before.len() == 7
    &&& now.subrange(1, 5) == before.subrange(1, 5)
    &&& are_ids(now.subrange(1, 5))
}

/// Every pair that the plan joins is one of the sums of the two years for the same four ids.
proof fn find_joined_sums(details: Rows, later: int, bound: Value, pair: Row) -> (sums: (Row, Row))
    requires
        are_details(details),
        joined_sums(details, Value::Integer(later), bound).count(pair) > 0,
    ensures
        pair == sums.0 + sums.1,
        are_joined_sums(details, Value::Integer(later), bound, sums.0, sums.1),
{
    let later_year = Value::Integer(later);
    let (now, before) = find_rows_of_pair(
        later_sums(details, later_year),
        earlier_sums(details, later_year),
        pair,
    );
    sums_of_a_year_are_picked(details, later, now);
    sums_of_a_year_are_picked(details, later, before);
    sums_have_year_and_ids(details, now);
    sums_have_year_and_ids(details, before);
    pair_of_sums_is_joined(now, before, bound);
    joined_sums_have_the_same_ids(details, now, before, bound);
    (now, before)
}

/// The plan joins the sums of the two years for the same four ids once.
proof fn joined_sums_are_there_once(
    details: Rows,
    later: int,
    bound: Value,
    now: Row,
    before: Row,
)
    requires
        are_details(details),
        are_joined_sums(details, Value::Integer(later), bound, now, before),
    ensures
        joined_sums(details, Value::Integer(later), bound).count(now + before) == 1,
{
    let later_year = Value::Integer(later);
    let now_sums = later_sums(details, later_year);
    let before_sums = earlier_sums(details, later_year);
    sums_of_a_year_are_picked(details, later, now);
    sums_of_a_year_are_picked(details, later, before);
    assert(have_width(now_sums, 7)) by {
        assert forall|sums: Row| #[trigger] now_sums.count(sums) > 0 implies sums.len() == 7 by {
            sums_of_a_year_are_picked(details, later, sums);
            sums_have_year_and_ids(details, sums);
        }
    }
    count_pairs(now_sums, before_sums, now, before);
    assert(now_sums.count(now) * before_sums.count(before) == 1) by (nonlinear_arith)
        requires
            now_sums.count(now) == 1,
            before_sums.count(before) == 1,
    ;
    pair_of_sums_is_joined(now, before, bound);
}

/// Sums that the plan joins and that have the same year and ids are the same.
proof fn joined_sums_have_their_ids(
    details: Rows,
    later: Value,
    bound: Value,
    first: (Row, Row),
    second: (Row, Row),
)
    requires
        are_joined_sums(details, later, bound, first.0, first.1),
        are_joined_sums(details, later, bound, second.0, second.1),
        first.0.subrange(1, 5) == second.0.subrange(1, 5),
    ensures
        first == second,
{
    reveal(is_sums_row);
}

/// What the plan keeps of two rows of sums has the ids of the first.
proof fn kept_sums_have_ids(now: Row, before: Row)
    requires
        now.len() == 7,
    ensures
        sums_of_both(now, before).subrange(1, 5) == now.subrange(1, 5),
{
    assert(sums_of_both(now, before).subrange(1, 5) =~= now.subrange(1, 5));
}

/// The row that is made of two rows of sums has the ids of the first.
proof fn compared_sums_have_ids(now: Row, before: Row)
    requires
        now.len() == 7,
    ensures
        compare_sums(now, before).subrange(2, 6) == now.subrange(1, 5),
{
    assert(compare_sums(now, before).subrange(2, 6) =~= now.subrange(1, 5));
}

/// Two pairs that the plan joins and keeps the same of are the same.
proof fn joined_pairs_are_kept_apart(
    details: Rows,
    later: int,
    bound: Value,
    first: Row,
    second: Row,
)
    requires
        are_details(details),
        joined_sums(details, Value::Integer(later), bound).count(first) > 0,
        joined_sums(details, Value::Integer(later), bound).count(second) > 0,
        evaluate_each(both_years(), first) == evaluate_each(both_years(), second),
    ensures
        first == second,
{
    let sums = find_joined_sums(details, later, bound, first);
    let other_sums = find_joined_sums(details, later, bound, second);
    pair_of_sums_is_kept(sums.0, sums.1);
    pair_of_sums_is_kept(other_sums.0, other_sums.1);
    kept_sums_have_ids(sums.0, sums.1);
    kept_sums_have_ids(other_sums.0, other_sums.1);
    joined_sums_have_their_ids(details, Value::Integer(later), bound, sums, other_sums);
}

/// What the plan keeps of the pairs that it joins.
pub open spec fn kept_sums(details: Rows, later: Value, bound: Value) -> Rows {
    project(joined_sums(details, later, bound), both_years())
}

/// Every row that the plan keeps is made of the sums of the two years for the same four ids.
proof fn find_kept_sums(details: Rows, later: int, bound: Value, kept: Row) -> (sums: (Row, Row))
    requires
        are_details(details),
        kept_sums(details, Value::Integer(later), bound).count(kept) > 0,
    ensures
        kept == sums_of_both(sums.0, sums.1),
        are_joined_sums(details, Value::Integer(later), bound, sums.0, sums.1),
{
    let joined = joined_sums(details, Value::Integer(later), bound);
    projected_rows_have_sources(joined, both_years(), kept);
    let pair = choose|pair: Row| #[trigger]
        joined.count(pair) > 0 && evaluate_each(both_years(), pair) == kept;
    let sums = find_joined_sums(details, later, bound, pair);
    pair_of_sums_is_kept(sums.0, sums.1);
    sums
}

/// The plan keeps the sums of the two years for the same four ids once.
proof fn kept_sums_are_there_once(details: Rows, later: int, bound: Value, now: Row, before: Row)
    requires
        are_details(details),
        are_joined_sums(details, Value::Integer(later), bound, now, before),
    ensures
        kept_sums(details, Value::Integer(later), bound).count(sums_of_both(now, before)) == 1,
{
    let later_year = Value::Integer(later);
    let joined = joined_sums(details, later_year, bound);
    let kept = sums_of_both(now, before);
    assert forall|first: Row, second: Row|
        #![trigger joined.count(first), joined.count(second)]
        joined.count(first) > 0 && joined.count(second) > 0 && evaluate_each(both_years(), first)
            == kept && evaluate_each(both_years(), second) == kept implies first == second by {
        joined_pairs_are_kept_apart(details, later, bound, first, second);
    }
    assert forall|source: Row| #[trigger]
        joined.count(source) > 0 && evaluate_each(both_years(), source)
            == kept implies joined.count(source) == 1 by {
        let sums = find_joined_sums(details, later, bound, source);
        joined_sums_are_there_once(details, later, bound, sums.0, sums.1);
    }
    row_of_one_source_is_projected_once(joined, both_years(), kept);
    joined_sums_are_there_once(details, later, bound, now, before);
    pair_of_sums_is_kept(now, before);
    source_is_projected(joined, both_years(), now + before);
}

/// Two rows that the plan keeps and makes the same row of are the same.
proof fn kept_sums_are_compared_apart(
    details: Rows,
    later: int,
    bound: Value,
    first: Row,
    second: Row,
)
    requires
        are_details(details),
        kept_sums(details, Value::Integer(later), bound).count(first) > 0,
        kept_sums(details, Value::Integer(later), bound).count(second) > 0,
        evaluate_each(compared_columns(), first) == evaluate_each(compared_columns(), second),
    ensures
        first == second,
{
    let sums = find_kept_sums(details, later, bound, first);
    let other_sums = find_kept_sums(details, later, bound, second);
    sums_of_both_are_compared(sums.0, sums.1);
    sums_of_both_are_compared(other_sums.0, other_sums.1);
    compared_sums_have_ids(sums.0, sums.1);
    compared_sums_have_ids(other_sums.0, other_sums.1);
    joined_sums_have_their_ids(details, Value::Integer(later), bound, sums, other_sums);
}

/// The row that the plan returns for four ids is made of what it keeps for them alone.
proof fn answer_has_one_source(details: Rows, later: int, bound: Value, row: Row)
    requires
        are_details(details),
    ensures
        project(kept_sums(details, Value::Integer(later), bound), compared_columns()).count(row)
            <= 1,
{
    let later_year = Value::Integer(later);
    let kept = kept_sums(details, later_year, bound);
    assert forall|first: Row, second: Row|
        #![trigger kept.count(first), kept.count(second)]
        kept.count(first) > 0 && kept.count(second) > 0 && evaluate_each(compared_columns(), first)
            == row && evaluate_each(compared_columns(), second) == row implies first == second by {
        kept_sums_are_compared_apart(details, later, bound, first, second);
    }
    assert forall|source: Row| #[trigger]
        kept.count(source) > 0 && evaluate_each(compared_columns(), source)
            == row implies kept.count(source) == 1 by {
        let sums = find_kept_sums(details, later, bound, source);
        kept_sums_are_there_once(details, later, bound, sums.0, sums.1);
    }
    row_of_one_source_is_projected_once(kept, compared_columns(), row);
}

/// If the year is NULL, the plan returns nothing.
proof fn no_year_has_no_answer(details: Rows, bound: Value, row: Row)
    ensures
        project(kept_sums(details, Value::Null, bound), compared_columns()).count(row) == 0,
{
    let later = Value::Null;
    let kept = kept_sums(details, later, bound);
    let joined = joined_sums(details, later, bound);
    if project(kept, compared_columns()).count(row) > 0 {
        projected_rows_have_sources(kept, compared_columns(), row);
        let middle = choose|middle: Row| #[trigger]
            kept.count(middle) > 0 && evaluate_each(compared_columns(), middle) == row;
        projected_rows_have_sources(joined, both_years(), middle);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(both_years(), pair) == middle;
        let (now, before) = find_rows_of_pair(
            later_sums(details, later),
            earlier_sums(details, later),
            pair,
        );
        one_condition_is_all(is_value_of(0, Expression::Constant(later)), now);
        column_is_compared(0, later, now);
        assert(false);
    }
}

/// The sums of the two years for four ids that have an answer are joined.
proof fn sums_of_answer_are_joined(details: Rows, later: Value, bound: Value, ids: Seq<Value>)
    requires
        has_answer(details, later, find_year_before(later), bound, ids),
    ensures
        are_joined_sums(
            details,
            later,
            bound,
            sums_row(details, later, ids),
            sums_row(details, find_year_before(later), ids),
        ),
{
    reveal(is_sums_row);
    let earlier = find_year_before(later);
    let now = sums_row(details, later, ids);
    let before = sums_row(details, earlier, ids);
    assert(sums_of_group(details, later, ids).len() == 2);
    assert(sums_of_group(details, earlier, ids).len() == 2);
    assert(now.subrange(1, 5) =~= ids);
    assert(before.subrange(1, 5) =~= ids);
}

/// Sums that are joined are those of their ids, which have an answer.
proof fn joined_sums_are_an_answer(details: Rows, later: Value, bound: Value, now: Row, before: Row)
    requires
        later is Integer,
        are_joined_sums(details, later, bound, now, before),
    ensures
        has_answer(details, later, find_year_before(later), bound, now.subrange(1, 5)),
        now == sums_row(details, later, now.subrange(1, 5)),
        before == sums_row(details, find_year_before(later), now.subrange(1, 5)),
{
    reveal(is_sums_row);
}

/// The plan returns one row for the four ids of each brand that sold less, and no other row.
pub proof fn compared_rows_are_answers(details: Rows, later: Value, bound: Value, row: Row)
    requires
        are_details(details),
        is_integer_or_null(later),
    ensures
        compared_years(
            sums_of_years(details, later, Value::Integer(1)),
            later,
            Value::Integer(1),
            bound,
        ).count(row) == if is_answer(details, later, find_year_before(later), bound, row) {
            1nat
        } else {
            0
        },
{
    let one = Value::Integer(1);
    let earlier = find_year_before(later);
    let kept = kept_sums(details, later, bound);
    let compared = project(kept, compared_columns());
    assert(compared_years(sums_of_years(details, later, one), later, one, bound) == compared);
    if later == Value::Null {
        no_year_has_no_answer(details, bound, row);
        return ;
    }
    let later_number = later->Integer_0;
    answer_has_one_source(details, later_number, bound, row);
    if compared.count(row) > 0 {
        projected_rows_have_sources(kept, compared_columns(), row);
        let middle = choose|middle: Row| #[trigger]
            kept.count(middle) > 0 && evaluate_each(compared_columns(), middle) == row;
        let (now, before) = find_kept_sums(details, later_number, bound, middle);
        sums_of_both_are_compared(now, before);
        compared_sums_have_ids(now, before);
        joined_sums_are_an_answer(details, later, bound, now, before);
        assert(is_answer(details, later, earlier, bound, row));
    }
    if is_answer(details, later, earlier, bound, row) {
        let ids = row.subrange(2, 6);
        let now = sums_row(details, later, ids);
        let before = sums_row(details, earlier, ids);
        sums_of_answer_are_joined(details, later, bound, ids);
        kept_sums_are_there_once(details, later_number, bound, now, before);
        sums_of_both_are_compared(now, before);
        source_is_projected(kept, compared_columns(), sums_of_both(now, before));
    }
}

} // verus!
