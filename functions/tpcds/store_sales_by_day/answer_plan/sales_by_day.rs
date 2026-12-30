//! What the plan joins and sums up, as the plan says it: the stores with a time zone offset and
//! the dates of a year are kept, and each sale in one of these stores on one of these dates is a
//! row with the name and the id of the store, the price, and the name of the day. The sums of a
//! store are over these rows.

use planner::types::Type;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{
    project_both, project_each, projected_row_has_a_source,
};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, has_scale, is_null_or};
use sql_semantics::sql::aggregate::{AggregateFunction, evaluate_group_key};
use sql_semantics::sql::expression::{
    CompareType, Expression, choose_case, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::number::{NumberType, cast};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::arithmetic::power::{lemma_pow_adds, lemma_pow0, lemma_pow1, pow};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the row has the key of a store, its time zone offset, its name and its id.
pub open spec fn is_store_row(row: Row) -> bool {
    &&& row.len() == 4
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<Decimal>(row, 1)
    &&& has_scale(row, 1, 2)
    &&& is_null_or::<&[u8]>(row, 2)
    &&& is_null_or::<&[u8]>(row, 3)
}

pub open spec fn store_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 5, scale: 2 }, Type::Utf8, Type::Utf8]
}

/// Whether the row has the key of the date of a sale, the key of its store and its price.
pub open spec fn is_fact_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<Decimal>(row, 2)
    &&& has_scale(row, 2, 2)
}

pub open spec fn fact_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// Whether the row has the key of a date, its year and the name of its day.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<&[u8]>(row, 2)
}

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8]
}

/// Whether the row has what is kept of a store: its key, its name and its id.
pub open spec fn is_kept_store(row: Row) -> bool {
    &&& row.len() == 3
    &&& row[0] == Value::Null || row[0] is Integer
    &&& row[1] == Value::Null || row[1] is Text
    &&& row[2] == Value::Null || row[2] is Text
}

/// Whether the row has what is kept of a date: its key and the name of its day.
pub open spec fn is_kept_date(row: Row) -> bool {
    &&& row.len() == 2
    &&& row[0] == Value::Null || row[0] is Integer
    &&& row[1] == Value::Null || row[1] is Text
}

/// Whether the row has the name and the id of the store of a sale, its price and the name of the
/// day it was sold on.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 4
    &&& row[0] == Value::Null || row[0] is Text
    &&& row[1] == Value::Null || row[1] is Text
    &&& row[2] == Value::Null || (row[2] matches Value::Decimal { scale, .. } && scale == 2)
    &&& row[3] == Value::Null || row[3] is Text
}

/// What the offset of a store and the one that is asked for are compared as.
pub open spec fn offset_type() -> NumberType {
    NumberType::Decimal { precision: 12, scale: 2 }
}

/// The time zone offset of the store is `offset`.
pub open spec fn has_offset(offset: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast { input: Box::new(Expression::Column(1)), target: offset_type() },
            ),
            compare_type: CompareType::Equal,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Constant(offset)),
                    target: offset_type(),
                },
            ),
        },
    ]
}

pub open spec fn key_name_and_id() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// The key, the name and the id of the stores with the offset.
pub open spec fn stores_with_offset(stores: Rows, offset: Value) -> Rows {
    project(filter(stores, has_offset(offset)), key_name_and_id())
}

/// The date is in `year`.
pub open spec fn is_in_year(year: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(year)),
        },
    ]
}

pub open spec fn key_and_day() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The key and the name of the day of the dates in the year.
pub open spec fn dates_of_year(dates: Rows, year: Value) -> Rows {
    project(filter(dates, is_in_year(year)), key_and_day())
}

/// The key of the store is the one of the sale's store.
pub open spec fn is_sold_in_store() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(4)),
        },
    ]
}

pub open spec fn store_date_and_price() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The name and the id of the store, the key of the date and the price, for each sale and each
/// store with the key of its store.
pub open spec fn join_stores(stores: Rows, facts: Rows) -> Rows {
    project(join(stores, facts, is_sold_in_store()), store_date_and_price())
}

/// The key of the sale's date is the one of the date.
pub open spec fn is_sold_on_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(2)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(4)),
        },
    ]
}

pub open spec fn store_price_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The name and the id of the store, the price and the name of the day, for each sale that was
/// sold in one of the stores, and each of the dates with the key of its date.
pub open spec fn join_dates(sold: Rows, dates: Rows) -> Rows {
    project(join(sold, dates, is_sold_on_date()), store_price_and_day())
}

/// The rows that are summed up: one for each sale, each of the kept stores with the key of its
/// store, and each of the kept dates with the key of its date.
pub open spec fn join_sales(stores: Rows, facts: Rows, dates: Rows) -> Rows {
    join_dates(join_stores(stores, facts), dates)
}

/// What is known of a sale once its store is found.
pub open spec fn sold_in(store: Row, fact: Row) -> Row {
    seq![store[1], store[2], fact[0], fact[2]]
}

/// The row of a sale in a store on a date.
pub open spec fn sale_of(store: Row, fact: Row, date: Row) -> Row {
    seq![store[1], store[2], fact[2], date[1]]
}

/// `GROUP BY` the name and the id of the store.
pub open spec fn by_store() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

pub open spec fn price() -> Expression {
    Expression::Column(2)
}

/// `CASE WHEN day = name THEN price ELSE NULL END`
pub open spec fn price_on_day(name: Value) -> Expression {
    Expression::Case {
        conditions: seq![
            Expression::Compare {
                left: Box::new(Expression::Column(3)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Constant(name)),
            },
        ],
        results: seq![Expression::Column(2)],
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

/// The name and the id of the store are the key of a sale's group.
pub proof fn store_is_the_group_key(sale: Row)
    ensures
        evaluate_group_key(by_store(), sale) == seq![sale[0], sale[1]],
{
    assert(evaluate_group_key(by_store(), sale) =~= seq![sale[0], sale[1]]);
}

/// On a day with the name it is the price, and NULL on every other day.
pub proof fn price_on_day_is_the_price_or_null(name: Value, sale: Row)
    requires
        is_sale_row(sale),
        name is Text,
    ensures
        evaluate(price_on_day(name), sale) == if sale[3] == name {
            sale[2]
        } else {
            Value::Null
        },
        evaluate(price(), sale) == sale[2],
{
    reveal_with_fuel(evaluate, 4);
    reveal_with_fuel(evaluate_operands, 2);
    reveal_with_fuel(choose_case, 2);
    let is_day = Expression::Compare {
        left: Box::new(Expression::Column(3)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(name)),
    };
    let conditions = evaluate_operands(seq![is_day], sale);
    let results = evaluate_operands(seq![Expression::Column(2)], sale);
    assert(conditions.len() == 1);
    assert(conditions[0] == evaluate(is_day, sale));
    assert(results[0] == sale[2]);
    assert(conditions.drop_first().len() == 0);
    assert((conditions[0] == Value::Boolean(true)) == (sale[3] == name));
}

/// The powers of ten that casting to the type of an offset takes.
proof fn powers_of_ten()
    ensures
        pow(10, 0) == 1,
        pow(10, 2) == 100,
        pow(10, 12) == 1_000_000_000_000,
{
    lemma_pow0(10);
    lemma_pow1(10);
    lemma_pow_adds(10, 1, 1);
    assert(pow(10, 2) == 10 * 10);
    lemma_pow_adds(10, 2, 2);
    assert(pow(10, 4) == 100 * 100);
    lemma_pow_adds(10, 4, 4);
    assert(pow(10, 8) == 10_000 * 10_000);
    lemma_pow_adds(10, 8, 4);
    assert(pow(10, 12) == 100_000_000 * 10_000);
}

/// What an offset of a store and the one that is asked for are when they are cast to be compared.
proof fn offsets_are_cast(digits: int, hours: int)
    requires
        -1_000_000_000_000 < digits < 1_000_000_000_000,
        i32::MIN <= hours <= i32::MAX,
    ensures
        cast(Value::Decimal { digits, scale: 2 }, offset_type()) == (Value::Decimal {
            digits,
            scale: 2,
        }),
        cast(Value::Integer(hours), offset_type()) == (Value::Decimal {
            digits: hours * 100,
            scale: 2,
        }),
        cast(Value::Null, offset_type()) == Value::Null,
{
    powers_of_ten();
}

/// A store passes if its offset is the whole number that is asked for.
pub proof fn store_passes_with_its_offset(store: Row, offset: Value)
    requires
        is_store_row(store),
        offset == Value::Null || (offset matches Value::Integer(hours) && i32::MIN <= hours
            <= i32::MAX),
        store[1] matches Value::Decimal { digits, .. } ==> -1_000_000_000_000 < digits
            < 1_000_000_000_000,
    ensures
        passes_all(has_offset(offset), store) == (store[1] matches Value::Decimal { digits, .. }
            && offset matches Value::Integer(hours) && digits == hours * 100),
{
    let condition = has_offset(offset)[0];
    let of_store = Expression::Cast { input: Box::new(Expression::Column(1)), target: offset_type() };
    let asked_for = Expression::Cast {
        input: Box::new(Expression::Constant(offset)),
        target: offset_type(),
    };
    assert(store[1] == Value::Null || store[1] is Decimal);
    assert(evaluate(of_store, store) == cast(store[1], offset_type())) by {
        reveal_with_fuel(evaluate, 2);
    }
    assert(evaluate(asked_for, store) == cast(offset, offset_type())) by {
        reveal_with_fuel(evaluate, 2);
    }
    assert(evaluate(condition, store) == compare(
        evaluate(of_store, store),
        CompareType::Equal,
        evaluate(asked_for, store),
    ));
    let store_digits = match store[1] {
        Value::Decimal { digits, .. } => digits,
        _ => 0,
    };
    let hours = match offset {
        Value::Integer(hours) => hours,
        _ => 0,
    };
    offsets_are_cast(store_digits, hours);
    if store[1] is Decimal {
        assert(store[1] == Value::Decimal { digits: store_digits, scale: 2 });
    }
    assert(passes_all(has_offset(offset), store) == (evaluate(condition, store) == Value::Boolean(
        true,
    )));
}

/// A date passes if its year is the one that is asked for.
pub proof fn date_passes_in_its_year(date: Row, year: Value)
    requires
        is_date_row(date),
        year == Value::Null || year is Integer,
    ensures
        passes_all(is_in_year(year), date) == (date[1] != Value::Null && date[1] == year),
{
    let condition = is_in_year(year)[0];
    reveal_with_fuel(evaluate, 2);
    assert(date[1] == Value::Null || date[1] is Integer);
    assert(passes_all(is_in_year(year), date) == (evaluate(condition, date) == Value::Boolean(
        true,
    )));
}

/// What is kept of the stores with an offset is a key, a name and an id.
pub proof fn kept_stores_are_kept_store_rows(stores: Rows, offset: Value)
    requires
        forall|row: Row| #[trigger] stores.count(row) > 0 ==> is_store_row(row),
    ensures
        forall|row: Row| #[trigger]
            stores_with_offset(stores, offset).count(row) > 0 ==> is_kept_store(row),
{
    let passing = filter(stores, has_offset(offset));
    assert forall|row: Row| #[trigger]
        stores_with_offset(stores, offset).count(row) > 0 implies is_kept_store(row) by {
        projected_row_has_a_source(passing, key_name_and_id(), row);
        let source = choose|source: Row| #[trigger]
            passing.count(source) > 0 && evaluate_each(key_name_and_id(), source) == row;
        assert(stores.count(source) > 0);
        assert(row =~= seq![source[0], source[2], source[3]]);
    }
}

/// What is kept of the dates of a year is a key and the name of a day.
pub proof fn kept_dates_are_kept_date_rows(dates: Rows, year: Value)
    requires
        forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_date_row(row),
    ensures
        forall|row: Row| #[trigger] dates_of_year(dates, year).count(row) > 0 ==> is_kept_date(row),
{
    let passing = filter(dates, is_in_year(year));
    assert forall|row: Row| #[trigger] dates_of_year(dates, year).count(row) > 0 implies is_kept_date(
        row,
    ) by {
        projected_row_has_a_source(passing, key_and_day(), row);
        let source = choose|source: Row| #[trigger]
            passing.count(source) > 0 && evaluate_each(key_and_day(), source) == row;
        assert(dates.count(source) > 0);
        assert(row =~= seq![source[0], source[2]]);
    }
}

/// Of no rows, nothing is kept.
pub proof fn nothing_is_kept_of_no_rows(conditions: Seq<Expression>, kept: Seq<Expression>)
    ensures
        project(filter(Multiset::empty(), conditions), kept) == Multiset::<Row>::empty(),
{
    assert(filter(Multiset::<Row>::empty(), conditions) =~= Multiset::<Row>::empty());
}

/// What one more row adds to the rows that are kept of those that pass.
pub proof fn one_more_row_is_kept_if_it_passes(
    rows: Rows,
    row: Row,
    conditions: Seq<Expression>,
    kept: Seq<Expression>,
)
    ensures
        project(filter(rows.insert(row), conditions), kept) == if passes_all(conditions, row) {
            project(filter(rows, conditions), kept).insert(evaluate_each(kept, row))
        } else {
            project(filter(rows, conditions), kept)
        },
{
    let one = Multiset::singleton(row);
    let passing = filter(rows, conditions);
    if passes_all(conditions, row) {
        assert(filter(rows.insert(row), conditions) =~= passing.add(one));
        project_both(passing, one, kept);
        project_each(seq![row], kept);
        assert(seq![row].to_multiset() =~= one);
        assert(seq![row].map_values(|other: Row| evaluate_each(kept, other)) =~= seq![
            evaluate_each(kept, row),
        ]);
        assert(seq![evaluate_each(kept, row)].to_multiset() =~= Multiset::singleton(
            evaluate_each(kept, row),
        ));
        assert(project(passing, kept).add(Multiset::singleton(evaluate_each(kept, row)))
            =~= project(passing, kept).insert(evaluate_each(kept, row)));
    } else {
        assert(filter(rows.insert(row), conditions) =~= passing);
    }
}

proof fn a_store_and_a_fact_pass(store: Row, fact: Row)
    requires
        is_kept_store(store),
        is_fact_row(fact),
    ensures
        passes_all(is_sold_in_store(), store + fact) == (store[0] != Value::Null && store[0]
            == fact[1]),
{
    let pair = store + fact;
    assert(pair[0] == store[0]);
    assert(pair[4] == fact[1]);
    let condition = is_sold_in_store()[0];
    reveal_with_fuel(evaluate, 2);
    assert(fact[1] == Value::Null || fact[1] is Integer);
    assert(passes_all(is_sold_in_store(), pair) == (evaluate(condition, pair) == Value::Boolean(
        true,
    )));
}

proof fn a_sale_and_a_date_pass(sold: Row, date: Row)
    requires
        sold.len() == 4,
        sold[2] == Value::Null || sold[2] is Integer,
        is_kept_date(date),
    ensures
        passes_all(is_sold_on_date(), sold + date) == (sold[2] != Value::Null && sold[2]
            == date[0]),
{
    let pair = sold + date;
    assert(pair[2] == sold[2]);
    assert(pair[4] == date[0]);
    let condition = is_sold_on_date()[0];
    reveal_with_fuel(evaluate, 2);
    assert(passes_all(is_sold_on_date(), pair) == (evaluate(condition, pair) == Value::Boolean(
        true,
    )));
}

/// More facts add their sales.
pub proof fn more_facts(stores: Rows, first: Rows, second: Rows, dates: Rows)
    ensures
        join_sales(stores, first.add(second), dates) == join_sales(stores, first, dates).add(
            join_sales(stores, second, dates),
        ),
{
    join_both_right(stores, first, second, is_sold_in_store());
    project_both(
        join(stores, first, is_sold_in_store()),
        join(stores, second, is_sold_in_store()),
        store_date_and_price(),
    );
    let (sold_first, sold_second) = (join_stores(stores, first), join_stores(stores, second));
    join_both_left(sold_first, sold_second, dates, is_sold_on_date());
    project_both(
        join(sold_first, dates, is_sold_on_date()),
        join(sold_second, dates, is_sold_on_date()),
        store_price_and_day(),
    );
}

/// What was not sold in any store is no sale on any date.
proof fn nothing_sold_has_no_sales(dates: Rows)
    ensures
        join_dates(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    assert(!have_a_match(Multiset::<Row>::empty(), dates, is_sold_on_date()));
    nothing_matches(Multiset::empty(), dates, is_sold_on_date());
}

pub proof fn no_facts_have_no_sales(stores: Rows, dates: Rows)
    ensures
        join_sales(stores, Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    assert(!have_a_match(stores, Multiset::<Row>::empty(), is_sold_in_store()));
    nothing_matches(stores, Multiset::empty(), is_sold_in_store());
    nothing_sold_has_no_sales(dates);
}

pub proof fn no_stores_have_no_sales(facts: Rows, dates: Rows)
    ensures
        join_sales(Multiset::empty(), facts, dates) == Multiset::<Row>::empty(),
{
    assert(!have_a_match(Multiset::<Row>::empty(), facts, is_sold_in_store()));
    nothing_matches(Multiset::empty(), facts, is_sold_in_store());
    nothing_sold_has_no_sales(dates);
}

/// A fact whose store is NULL or the key of no kept store is no sale.
pub proof fn fact_without_store_is_no_sale(fact: Row, stores: Rows, dates: Rows)
    requires
        is_fact_row(fact),
        forall|store: Row| #[trigger]
            stores.count(store) > 0 ==> is_kept_store(store) && (fact[1] == Value::Null
                || store[0] != fact[1]),
    ensures
        join_sales(stores, Multiset::singleton(fact), dates) == Multiset::<Row>::empty(),
{
    let facts = Multiset::singleton(fact);
    assert forall|store: Row, row: Row|
        #![trigger stores.count(store), facts.count(row)]
        stores.count(store) > 0 && facts.count(row) > 0 implies !passes_all(
        is_sold_in_store(),
        store + row,
    ) by {
        assert(row == fact);
        a_store_and_a_fact_pass(store, row);
    }
    nothing_matches(stores, facts, is_sold_in_store());
    nothing_sold_has_no_sales(dates);
}

/// A pair of a row and the only row of the other side ends with that row.
proof fn a_pair_has_the_only_right_row(left: Rows, other: Row, pair: Row)
    requires
        product(left, Multiset::singleton(other)).count(pair) > 0,
    ensures
        exists|row: Row| #[trigger] left.count(row) > 0 && pair == row + other,
    decreases left.len(),
{
    let others = Multiset::singleton(other);
    if left.len() > 0 {
        let row = left.choose();
        assert(left.count(row) > 0);
        let chosen = others.choose();
        assert(others.len() > 0);
        assert(others.count(chosen) > 0);
        assert(chosen == other);
        assert(others.remove(other) =~= Multiset::<Row>::empty());
        assert(pair_with_each(row, others.remove(other)) =~= Multiset::<Row>::empty());
        assert(pair_with_each(row, others) =~= Multiset::singleton(row + other));
        if pair != row + other {
            assert(product(left.remove(row), others).count(pair) > 0);
            a_pair_has_the_only_right_row(left.remove(row), other, pair);
            let earlier = choose|earlier: Row| #[trigger]
                left.remove(row).count(earlier) > 0 && pair == earlier + other;
            assert(left.count(earlier) > 0);
        }
    }
}

/// A fact whose date is NULL or the key of no kept date is no sale.
pub proof fn fact_without_date_is_no_sale(fact: Row, stores: Rows, dates: Rows)
    requires
        is_fact_row(fact),
        forall|store: Row| #[trigger] stores.count(store) > 0 ==> is_kept_store(store),
        forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> is_kept_date(date) && (fact[0] == Value::Null || date[0]
                != fact[0]),
    ensures
        join_sales(stores, Multiset::singleton(fact), dates) == Multiset::<Row>::empty(),
{
    let facts = Multiset::singleton(fact);
    let pairs = join(stores, facts, is_sold_in_store());
    let sold = join_stores(stores, facts);
    assert forall|row: Row, date: Row|
        #![trigger sold.count(row), dates.count(date)]
        sold.count(row) > 0 && dates.count(date) > 0 implies !passes_all(
        is_sold_on_date(),
        row + date,
    ) by {
        projected_row_has_a_source(pairs, store_date_and_price(), row);
        let pair = choose|pair: Row| #[trigger]
            pairs.count(pair) > 0 && evaluate_each(store_date_and_price(), pair) == row;
        assert(product(stores, facts).count(pair) > 0);
        a_pair_has_the_only_right_row(stores, fact, pair);
        let store = choose|store: Row| #[trigger] stores.count(store) > 0 && pair == store + fact;
        assert(is_kept_store(store));
        assert(row.len() == 4);
        assert(row[2] == pair[3]);
        assert(pair[3] == fact[0]);
        assert(fact[0] == Value::Null || fact[0] is Integer);
        a_sale_and_a_date_pass(row, date);
    }
    nothing_matches(sold, dates, is_sold_on_date());
}

/// A fact whose store is the key of one kept store was sold in that store.
proof fn fact_is_sold_in_its_store(fact: Row, store: Row, stores: Rows)
    requires
        is_fact_row(fact),
        fact[1] != Value::Null,
        store[0] == fact[1],
        stores.count(store) == 1,
        forall|other: Row| #[trigger]
            stores.count(other) > 0 ==> is_kept_store(other) && (other[0] == fact[1] ==> other
                == store),
    ensures
        join_stores(stores, Multiset::singleton(fact)) == Multiset::singleton(sold_in(store, fact)),
{
    let conditions = is_sold_in_store();
    let facts = Multiset::singleton(fact);
    let one = Multiset::singleton(store);
    let others = stores.remove(store);
    assert(stores =~= one.add(others));
    assert forall|other: Row, row: Row|
        #![trigger others.count(other), facts.count(row)]
        others.count(other) > 0 && facts.count(row) > 0 implies !passes_all(
        conditions,
        other + row,
    ) by {
        assert(row == fact);
        assert(stores.count(other) > 0);
        assert(other != store);
        a_store_and_a_fact_pass(other, row);
    }
    nothing_matches(others, facts, conditions);
    join_both_left(one, others, facts, conditions);
    assert(stores.count(store) > 0);
    a_store_and_a_fact_pass(store, fact);
    join_two_rows(store, fact, conditions);
    let pair = store + fact;
    let sold = sold_in(store, fact);
    assert(join(stores, facts, conditions) =~= Multiset::singleton(pair));
    project_each(seq![pair], store_date_and_price());
    assert(evaluate_each(store_date_and_price(), pair) =~= sold);
    assert(seq![pair].map_values(|row: Row| evaluate_each(store_date_and_price(), row)) =~= seq![
        sold,
    ]);
    assert(seq![pair].to_multiset() =~= Multiset::singleton(pair));
    assert(seq![sold].to_multiset() =~= Multiset::singleton(sold));
}

/// A fact whose store is the key of one kept store, and whose date is the key of one kept date,
/// is one sale in that store on that date.
pub proof fn fact_with_store_and_date_is_one_sale(
    fact: Row,
    store: Row,
    date: Row,
    stores: Rows,
    dates: Rows,
)
    requires
        is_fact_row(fact),
        fact[1] != Value::Null,
        store[0] == fact[1],
        stores.count(store) == 1,
        forall|other: Row| #[trigger]
            stores.count(other) > 0 ==> is_kept_store(other) && (other[0] == fact[1] ==> other
                == store),
        fact[0] != Value::Null,
        date[0] == fact[0],
        dates.count(date) == 1,
        forall|other: Row| #[trigger]
            dates.count(other) > 0 ==> is_kept_date(other) && (other[0] == fact[0] ==> other
                == date),
    ensures
        join_sales(stores, Multiset::singleton(fact), dates) == Multiset::singleton(
            sale_of(store, fact, date),
        ),
{
    let conditions = is_sold_on_date();
    fact_is_sold_in_its_store(fact, store, stores);
    let sold = sold_in(store, fact);
    let all_sold = Multiset::singleton(sold);
    let one = Multiset::singleton(date);
    let others = dates.remove(date);
    assert(dates =~= one.add(others));
    assert(fact[0] == Value::Null || fact[0] is Integer);
    assert forall|row: Row, other: Row|
        #![trigger all_sold.count(row), others.count(other)]
        all_sold.count(row) > 0 && others.count(other) > 0 implies !passes_all(
        conditions,
        row + other,
    ) by {
        assert(row == sold);
        assert(dates.count(other) > 0);
        assert(other != date);
        a_sale_and_a_date_pass(row, other);
    }
    nothing_matches(all_sold, others, conditions);
    join_both_right(all_sold, one, others, conditions);
    assert(dates.count(date) > 0);
    a_sale_and_a_date_pass(sold, date);
    join_two_rows(sold, date, conditions);
    let pair = sold + date;
    let sale = sale_of(store, fact, date);
    assert(join(all_sold, dates, conditions) =~= Multiset::singleton(pair));
    project_each(seq![pair], store_price_and_day());
    assert(evaluate_each(store_price_and_day(), pair) =~= sale);
    assert(seq![pair].map_values(|row: Row| evaluate_each(store_price_and_day(), row)) =~= seq![
        sale,
    ]);
    assert(seq![pair].to_multiset() =~= Multiset::singleton(pair));
    assert(seq![sale].to_multiset() =~= Multiset::singleton(sale));
}

/// Facts whose date is NULL or the key of no kept date are no sales.
pub proof fn facts_without_date_are_no_sales(facts: Rows, stores: Rows, dates: Rows)
    requires
        forall|store: Row| #[trigger] stores.count(store) > 0 ==> is_kept_store(store),
        forall|date: Row| #[trigger] dates.count(date) > 0 ==> is_kept_date(date),
        forall|fact: Row| #[trigger] facts.count(fact) > 0 ==> is_fact_row(fact),
        forall|fact: Row, date: Row|
            #![trigger facts.count(fact), dates.count(date)]
            facts.count(fact) > 0 && dates.count(date) > 0 ==> fact[0] == Value::Null || date[0]
                != fact[0],
    ensures
        join_sales(stores, facts, dates) == Multiset::<Row>::empty(),
    decreases facts.len(),
{
    if facts.len() == 0 {
        assert(facts =~= Multiset::empty());
        no_facts_have_no_sales(stores, dates);
    } else {
        let fact = facts.choose();
        let others = facts.remove(fact);
        assert(facts.count(fact) > 0);
        assert(facts =~= others.add(Multiset::singleton(fact)));
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies is_fact_row(other) by {
            assert(facts.count(other) > 0);
        }
        assert forall|other: Row, date: Row|
            #![trigger others.count(other), dates.count(date)]
            others.count(other) > 0 && dates.count(date) > 0 implies other[0] == Value::Null
            || date[0] != other[0] by {
            assert(facts.count(other) > 0);
        }
        facts_without_date_are_no_sales(others, stores, dates);
        more_facts(stores, others, Multiset::singleton(fact), dates);
        fact_without_date_is_no_sale(fact, stores, dates);
    }
}

/// Looking up the facts of some items at a time finds the sales of all facts.
pub proof fn parts_of_facts_add_up<T>(
    parts: Seq<T>,
    facts_of: spec_fn(T) -> Rows,
    stores: Rows,
    dates: Rows,
)
    ensures
        rows_of_items(parts, |part: T| join_sales(stores, facts_of(part), dates)) == join_sales(
            stores,
            rows_of_items(parts, facts_of),
            dates,
        ),
    decreases parts.len(),
{
    if parts.len() == 0 {
        no_facts_have_no_sales(stores, dates);
    } else {
        let earlier = parts.drop_last();
        parts_of_facts_add_up(earlier, facts_of, stores, dates);
        more_facts(stores, rows_of_items(earlier, facts_of), facts_of(parts.last()), dates);
    }
}

} // verus!
