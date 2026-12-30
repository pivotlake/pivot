//! What joining sales with their dates returns, as the plan says it: for each sale whose date is
//! in the table of dates, its price, and the week and the name of the day of that date. The sums
//! of a week are over these rows.

use planner::types::Type;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{project_both, project_each};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, has_scale, is_null_or};
use sql_semantics::sql::aggregate::{AggregateFunction, evaluate_group_key};
use sql_semantics::sql::expression::{
    CompareType, Expression, choose_case, evaluate, evaluate_operands,
};
use sql_semantics::sql::operator::{evaluate_each, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the row has the key of the date of a sale and its price, either of which can be NULL.
pub open spec fn is_fact_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<Decimal>(row, 1)
    &&& has_scale(row, 1, 2)
}

/// The types of the key of the date and of the price.
pub open spec fn fact_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// Whether the row has the key of a date, its week and the name of its day.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<&[u8]>(row, 2)
}

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8]
}

/// Whether the row has the price of a sale, the week and the name of the day it was sold on.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& row[0] == Value::Null || (row[0] matches Value::Decimal { scale, .. } && scale == 2)
    &&& row[1] == Value::Null || row[1] is Integer
    &&& row[2] == Value::Null || row[2] is Text
}

/// The date of the sale is the key of the date.
pub open spec fn has_same_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(2)),
        },
    ]
}

pub open spec fn price_week_and_day() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3), Expression::Column(4)]
}

/// The price, the week and the name of the day for each fact and each date with its key.
pub open spec fn join_sales(facts: Rows, dates: Rows) -> Rows {
    project(join(facts, dates, has_same_date()), price_week_and_day())
}

/// The row of a sale on a date.
pub open spec fn sale_of(fact: Row, date: Row) -> Row {
    seq![fact[1], date[1], date[2]]
}

/// `GROUP BY` the week.
pub open spec fn by_week() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

pub open spec fn price() -> Expression {
    Expression::Column(0)
}

/// `CASE WHEN day = name THEN price ELSE NULL END`
pub open spec fn price_on_day(name: Value) -> Expression {
    Expression::Case {
        conditions: seq![
            Expression::Compare {
                left: Box::new(Expression::Column(2)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Constant(name)),
            },
        ],
        results: seq![Expression::Column(0)],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

pub open spec fn sum_of_day(name: Value) -> AggregateFunction {
    AggregateFunction::SumOfDecimals { argument: price_on_day(name), scale: 2 }
}

/// The sum of the prices of each of the seven days that `names` has.
pub open spec fn sums_of_days(names: Seq<Value>) -> Seq<AggregateFunction> {
    seq![
        sum_of_day(names[0]),
        sum_of_day(names[1]),
        sum_of_day(names[2]),
        sum_of_day(names[3]),
        sum_of_day(names[4]),
        sum_of_day(names[5]),
        sum_of_day(names[6]),
    ]
}

/// Whether these are seven texts. Two of them can be the same.
pub open spec fn are_day_names(names: Seq<Value>) -> bool {
    &&& names.len() == 7
    &&& forall|k: int| 0 <= k < 7 ==> (#[trigger] names[k]) is Text
}

/// The first of `names` that is `name`, or 7 if none is. Sales on days with the same class add
/// to the same sums.
pub open spec fn day_class(names: Seq<Value>, name: Value) -> int {
    if names[0] == name {
        0
    } else if names[1] == name {
        1
    } else if names[2] == name {
        2
    } else if names[3] == name {
        3
    } else if names[4] == name {
        4
    } else if names[5] == name {
        5
    } else if names[6] == name {
        6
    } else {
        7
    }
}

/// The week is the only value of the key of a sale's group.
pub proof fn week_is_the_group_key(sale: Row)
    ensures
        evaluate_group_key(by_week(), sale) == seq![sale[1]],
{
    assert(evaluate_group_key(by_week(), sale) =~= seq![sale[1]]);
}

/// On a day with the name it is the price, and NULL on every other day.
pub proof fn price_on_day_is_the_price_or_null(name: Value, sale: Row)
    requires
        is_sale_row(sale),
        name is Text,
    ensures
        evaluate(price_on_day(name), sale) == if sale[2] == name {
            sale[0]
        } else {
            Value::Null
        },
        evaluate(price(), sale) == sale[0],
{
    reveal_with_fuel(evaluate, 4);
    reveal_with_fuel(evaluate_operands, 2);
    reveal_with_fuel(choose_case, 2);
    let is_day = Expression::Compare {
        left: Box::new(Expression::Column(2)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(name)),
    };
    let conditions = evaluate_operands(seq![is_day], sale);
    let results = evaluate_operands(seq![Expression::Column(0)], sale);
    assert(conditions.len() == 1);
    assert(conditions[0] == evaluate(is_day, sale));
    assert(results[0] == sale[0]);
    assert(conditions.drop_first().len() == 0);
    assert((conditions[0] == Value::Boolean(true)) == (sale[2] == name));
}

pub proof fn a_pair_passes(fact: Row, date: Row)
    requires
        fact.len() == 2,
        date.len() == 3,
        is_null_or::<i32>(fact, 0),
        is_null_or::<i32>(date, 0),
    ensures
        passes_all(has_same_date(), fact + date) == (fact[0] != Value::Null && fact[0]
            == date[0]),
{
    let pair = fact + date;
    assert(pair[0] == fact[0]);
    assert(pair[2] == date[0]);
    let condition = has_same_date()[0];
    reveal_with_fuel(evaluate, 2);
    assert(fact[0] == Value::Null || fact[0] is Integer);
    assert(date[0] == Value::Null || date[0] is Integer);
    assert(passes_all(has_same_date(), pair) == (evaluate(condition, pair) == Value::Boolean(
        true,
    )));
}

/// More facts add their sales.
pub proof fn more_facts(first: Rows, second: Rows, dates: Rows)
    ensures
        join_sales(first.add(second), dates) == join_sales(first, dates).add(
            join_sales(second, dates),
        ),
{
    let conditions = has_same_date();
    join_both_left(first, second, dates, conditions);
    project_both(
        join(first, dates, conditions),
        join(second, dates, conditions),
        price_week_and_day(),
    );
}

pub proof fn no_facts_have_no_sales(dates: Rows)
    ensures
        join_sales(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    assert(!have_a_match(Multiset::<Row>::empty(), dates, has_same_date()));
    nothing_matches(Multiset::empty(), dates, has_same_date());
}

/// A fact whose date is NULL or the key of no date is not a sale on any day.
pub proof fn fact_without_date_is_no_sale(fact: Row, dates: Rows)
    requires
        is_fact_row(fact),
        forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> is_date_row(date) && (fact[0] == Value::Null || date[0]
                != fact[0]),
    ensures
        join_sales(Multiset::singleton(fact), dates) == Multiset::<Row>::empty(),
{
    let facts = Multiset::singleton(fact);
    assert forall|row: Row, other: Row|
        #![trigger facts.count(row), dates.count(other)]
        facts.count(row) > 0 && dates.count(other) > 0 implies !passes_all(
        has_same_date(),
        row + other,
    ) by {
        assert(row == fact);
        a_pair_passes(row, other);
    }
    nothing_matches(facts, dates, has_same_date());
}

/// A fact whose date is the key of one date is one sale, on that date.
pub proof fn fact_with_date_is_one_sale(fact: Row, date: Row, dates: Rows)
    requires
        is_fact_row(fact),
        fact[0] != Value::Null,
        date[0] == fact[0],
        dates.count(date) == 1,
        forall|other: Row| #[trigger]
            dates.count(other) > 0 ==> is_date_row(other) && (other[0] == fact[0] ==> other
                == date),
    ensures
        join_sales(Multiset::singleton(fact), dates) == Multiset::singleton(sale_of(fact, date)),
{
    let conditions = has_same_date();
    let facts = Multiset::singleton(fact);
    let one = Multiset::singleton(date);
    let others = dates.remove(date);
    assert(dates =~= one.add(others));
    assert forall|row: Row, other: Row|
        #![trigger facts.count(row), others.count(other)]
        facts.count(row) > 0 && others.count(other) > 0 implies !passes_all(
        conditions,
        row + other,
    ) by {
        assert(row == fact);
        assert(dates.count(other) > 0);
        assert(other != date);
        a_pair_passes(row, other);
    }
    nothing_matches(facts, others, conditions);
    join_both_right(facts, one, others, conditions);
    assert(dates.count(date) > 0);
    a_pair_passes(fact, date);
    join_two_rows(fact, date, conditions);
    let pair = fact + date;
    let sale = sale_of(fact, date);
    assert(join(facts, dates, conditions) =~= Multiset::singleton(pair));
    project_each(seq![pair], price_week_and_day());
    assert(evaluate_each(price_week_and_day(), pair) =~= sale);
    assert(seq![pair].map_values(|row: Row| evaluate_each(price_week_and_day(), row)) =~= seq![
        sale,
    ]);
    assert(seq![pair].to_multiset() =~= Multiset::singleton(pair));
    assert(seq![sale].to_multiset() =~= Multiset::singleton(sale));
}

/// Facts that all have the key of one date are one sale each, on that date.
pub proof fn facts_with_one_date_are_its_sales(facts: Seq<Row>, date: Row, dates: Rows)
    requires
        forall|i: int|
            0 <= i < facts.len() ==> is_fact_row(#[trigger] facts[i]) && facts[i][0] == date[0],
        date[0] != Value::Null,
        dates.count(date) == 1,
        forall|other: Row| #[trigger]
            dates.count(other) > 0 ==> is_date_row(other) && (other[0] == date[0] ==> other
                == date),
    ensures
        join_sales(facts.to_multiset(), dates) == facts.map_values(
            |fact: Row| sale_of(fact, date),
        ).to_multiset(),
    decreases facts.len(),
{
    let sale_on_date = |fact: Row| sale_of(fact, date);
    if facts.len() == 0 {
        no_facts_have_no_sales(dates);
        assert(facts.to_multiset() =~= Multiset::empty());
        assert(facts.map_values(sale_on_date).to_multiset() =~= Multiset::empty());
    } else {
        let (earlier, last) = (facts.drop_last(), facts.last());
        facts_with_one_date_are_its_sales(earlier, date, dates);
        assert(facts =~= earlier.push(last));
        assert(facts.to_multiset() =~= earlier.to_multiset().add(Multiset::singleton(last)));
        more_facts(earlier.to_multiset(), Multiset::singleton(last), dates);
        assert(is_fact_row(facts[facts.len() - 1]));
        fact_with_date_is_one_sale(last, date, dates);
        assert(facts.map_values(sale_on_date) =~= earlier.map_values(sale_on_date).push(
            sale_of(last, date),
        ));
        assert(facts.map_values(sale_on_date).to_multiset() =~= earlier.map_values(
            sale_on_date,
        ).to_multiset().add(Multiset::singleton(sale_of(last, date))));
    }
}

/// Facts whose date is the key of no date are no sales.
pub proof fn facts_without_date_are_no_sales(facts: Seq<Row>, dates: Rows)
    requires
        forall|i: int| 0 <= i < facts.len() ==> is_fact_row(#[trigger] facts[i]),
        forall|i: int, date: Row|
            0 <= i < facts.len() && #[trigger] dates.count(date) > 0 ==> date[0]
                != (#[trigger] facts[i])[0],
        forall|date: Row| #[trigger] dates.count(date) > 0 ==> is_date_row(date),
    ensures
        join_sales(facts.to_multiset(), dates) == Multiset::<Row>::empty(),
    decreases facts.len(),
{
    if facts.len() == 0 {
        no_facts_have_no_sales(dates);
        assert(facts.to_multiset() =~= Multiset::empty());
    } else {
        let (earlier, last) = (facts.drop_last(), facts.last());
        assert forall|i: int, date: Row|
            0 <= i < earlier.len() && #[trigger] dates.count(date) > 0 implies date[0] != (
        #[trigger] earlier[i])[0] by {
            assert(earlier[i] == facts[i]);
        }
        facts_without_date_are_no_sales(earlier, dates);
        assert(facts =~= earlier.push(last));
        assert(facts.to_multiset() =~= earlier.to_multiset().add(Multiset::singleton(last)));
        more_facts(earlier.to_multiset(), Multiset::singleton(last), dates);
        assert(last == facts[facts.len() - 1]);
        fact_without_date_is_no_sale(last, dates);
    }
}

/// Looking up the facts of some items at a time finds the sales of all facts.
pub proof fn parts_of_facts_add_up<T>(parts: Seq<T>, facts_of: spec_fn(T) -> Rows, dates: Rows)
    ensures
        rows_of_items(parts, |part: T| join_sales(facts_of(part), dates)) == join_sales(
            rows_of_items(parts, facts_of),
            dates,
        ),
    decreases parts.len(),
{
    if parts.len() == 0 {
        no_facts_have_no_sales(dates);
    } else {
        let earlier = parts.drop_last();
        parts_of_facts_add_up(earlier, facts_of, dates);
        more_facts(rows_of_items(earlier, facts_of), facts_of(parts.last()), dates);
    }
}

} // verus!
