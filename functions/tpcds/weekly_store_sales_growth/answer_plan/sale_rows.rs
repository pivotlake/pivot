//! The rows of the two tables, the rows that the plan sums up, and what it sums up of each.

use sql_semantics::examples::scan_table::{rows_with_columns, scanned_rows_are_from_the_table};
use sql_semantics::facts::joined_rows::{
    join, join_both_left, join_both_right, join_two_rows, nothing_matches, product_with_nothing,
    have_a_match,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, has_scale, is_null_or};
use sql_semantics::sql::aggregate::{AggregateFunction, evaluate_group_key};
use sql_semantics::sql::expression::{
    CompareType, Expression, choose_case, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns of a date that are read: its key, its week and the name of its day.
pub open spec fn date_columns() -> Seq<usize> {
    seq![0usize, 4, 14]
}

/// The columns of a sale that are read: the key of its date, its store and its price.
pub open spec fn sale_columns() -> Seq<usize> {
    seq![0usize, 7, 13]
}

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8]
}

pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// Whether the row has the key, the week and the day name of a date, each of which can be NULL.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<&[u8]>(row, 2)
}

/// Whether the row has the date, the store and the price of a sale, each of which can be NULL.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<Decimal>(row, 2)
    &&& has_scale(row, 2, 2)
}

/// Whether the row has the week and the day name of a date, and the store and the price of a
/// sale on that date.
pub open spec fn is_sale_on_day(row: Row) -> bool {
    &&& row.len() == 4
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<&[u8]>(row, 1)
    &&& is_null_or::<i32>(row, 2)
    &&& is_null_or::<Decimal>(row, 3)
    &&& has_scale(row, 3, 2)
}

pub open spec fn are_date_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_date_row(row)
}

/// Whether pivot knows of every row of the table that the columns have what is read of them.
pub open spec fn has_rows_of(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    is_read_row: spec_fn(Row) -> bool,
) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> is_read_row(
            pick_columns(#[trigger] table[row_group][i], columns),
        )
}

pub proof fn scanned_rows_are_read_rows(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    is_read_row: spec_fn(Row) -> bool,
)
    requires
        has_rows_of(table, columns, is_read_row),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, columns).count(row) > 0 ==> is_read_row(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, columns).count(row) > 0 implies is_read_row(row) by {
        scanned_rows_are_from_the_table(table, columns, row);
    }
}

/// `d_date_sk = ss_sold_date_sk`, on a date followed by a sale.
pub open spec fn has_same_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(3)),
        },
    ]
}

/// The week, the day name, the store and the price of a date followed by a sale.
pub open spec fn sale_on_day_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// Each sale with the week and the day name of its date. A sale without a date is left out.
pub open spec fn sales_on_days(dates: Rows, sales: Rows) -> Rows {
    project(join(dates, sales, has_same_date()), sale_on_day_columns())
}

/// What a sale on a date becomes.
pub open spec fn sale_on_day(date: Row, sale: Row) -> Row {
    seq![date[1], date[2], sale[1], sale[2]]
}

/// `GROUP BY d_week_seq, ss_store_sk`
pub open spec fn by_week_and_store() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// `CASE WHEN d_day_name = day THEN ss_sales_price ELSE NULL END`
pub open spec fn price_on_day(day: Value) -> Expression {
    Expression::Case {
        conditions: seq![
            Expression::Compare {
                left: Box::new(Expression::Column(1)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Constant(day)),
            },
        ],
        results: seq![Expression::Column(3)],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

/// How many days have a sum.
pub const DAY_COUNT: usize = 7;

/// The sum of the prices on each of `days`.
pub open spec fn sums_by_day(days: Seq<Value>) -> Seq<AggregateFunction> {
    Seq::new(
        DAY_COUNT as nat,
        |k: int| AggregateFunction::SumOfDecimals { argument: price_on_day(days[k]), scale: 2 },
    )
}

/// Whether these are the names of the days that have a sum.
pub open spec fn are_day_names(days: Seq<Value>) -> bool {
    &&& days.len() == DAY_COUNT
    &&& forall|k: int| 0 <= k < DAY_COUNT ==> (#[trigger] days[k]) is Text
}

/// Whether `marks` has a mark for each of `days` that is `day`, and no other.
pub open spec fn marks_days(marks: u8, day: Value, days: Seq<Value>) -> bool {
    &&& forall|k: int| 0 <= k < DAY_COUNT ==> #[trigger] is_marked(marks, k) == (day == days[k])
    &&& !is_marked(marks, DAY_COUNT as int)
}

/// The price counts for a day if the sale was on it.
pub proof fn price_on_day_is_the_price(day: Value, row: Row)
    requires
        is_sale_on_day(row),
        day is Text,
    ensures
        evaluate(price_on_day(day), row) == if row[1] == day {
            row[3]
        } else {
            Value::Null
        },
{
    reveal_with_fuel(evaluate, 3);
    reveal_with_fuel(evaluate_operands, 3);
    reveal_with_fuel(choose_case, 2);
    let condition = Expression::Compare {
        left: Box::new(Expression::Column(1)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(day)),
    };
    let conditions = evaluate_operands(seq![condition], row);
    let results = evaluate_operands(seq![Expression::Column(3)], row);
    assert(conditions[0] == compare(row[1], CompareType::Equal, day));
    assert(results[0] == row[3]);
    assert(conditions.drop_first().len() == 0);
    assert(evaluate(price_on_day(day), row) == choose_case(conditions, results, Value::Null));
}

pub proof fn key_is_week_and_store(row: Row)
    ensures
        evaluate_group_key(by_week_and_store(), row) == seq![row[0], row[2]],
{
    assert(evaluate_group_key(by_week_and_store(), row) =~= seq![row[0], row[2]]);
}

/// A date and a sale are joined if both have the same key.
pub proof fn same_date_is_the_same_key(date: Row, sale: Row)
    requires
        is_date_row(date),
        is_sale_row(sale),
    ensures
        passes_all(has_same_date(), date + sale) == (date[0] != Value::Null && date[0] == sale[0]),
        evaluate_each(sale_on_day_columns(), date + sale) == sale_on_day(date, sale),
{
    reveal_with_fuel(evaluate, 2);
    let pair = date + sale;
    assert(pair[0] == date[0] && pair[3] == sale[0]);
    assert(evaluate(has_same_date()[0], pair) == compare(date[0], CompareType::Equal, sale[0]));
    assert(evaluate_each(sale_on_day_columns(), pair) =~= sale_on_day(date, sale));
}

/// Nothing comes of no sales.
pub proof fn no_sales_are_on_no_days(dates: Rows)
    ensures
        sales_on_days(dates, Multiset::empty()) == Multiset::<Row>::empty(),
{
    product_with_nothing(dates);
    assert(join(dates, Multiset::empty(), has_same_date()) =~= Multiset::<Row>::empty());
}

/// More sales add what comes of them.
pub proof fn more_sales_add_their_days(dates: Rows, sales: Rows, more: Rows)
    ensures
        sales_on_days(dates, sales.add(more)) == sales_on_days(dates, sales).add(
            sales_on_days(dates, more),
        ),
{
    join_both_right(dates, sales, more, has_same_date());
    project_both(
        join(dates, sales, has_same_date()),
        join(dates, more, has_same_date()),
        sale_on_day_columns(),
    );
}

/// What comes of the sales of each item is what comes of all sales.
pub proof fn sales_of_items_add_up<T>(items: Seq<T>, sales_of: spec_fn(T) -> Rows, dates: Rows)
    ensures
        rows_of_items(items, |item: T| sales_on_days(dates, sales_of(item))) == sales_on_days(
            dates,
            rows_of_items(items, sales_of),
        ),
    decreases items.len(),
{
    if items.len() == 0 {
        no_sales_are_on_no_days(dates);
    } else {
        sales_of_items_add_up(items.drop_last(), sales_of, dates);
        more_sales_add_their_days(
            dates,
            rows_of_items(items.drop_last(), sales_of),
            sales_of(items.last()),
        );
    }
}

/// A sale whose date no row of `dates` has is left out, like one without a date.
pub proof fn sale_without_date_is_left_out(dates: Rows, sale: Row)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> date[0] == Value::Null || date[0] != sale[0],
    ensures
        sales_on_days(dates, Multiset::singleton(sale)) == Multiset::<Row>::empty(),
{
    let sales = Multiset::singleton(sale);
    assert(!have_a_match(dates, sales, has_same_date())) by {
        assert forall|date: Row, other: Row|
            #![trigger dates.count(date), sales.count(other)]
            dates.count(date) > 0 && sales.count(other) > 0 implies !passes_all(
            has_same_date(),
            date + other,
        ) by {
            assert(other == sale);
            same_date_is_the_same_key(date, sale);
        }
    }
    nothing_matches(dates, sales, has_same_date());
}

/// Whether `date` is the only row of `dates` with the key `key`, which is not NULL.
pub open spec fn is_only_date_with(dates: Rows, date: Row, key: Value) -> bool {
    &&& key != Value::Null
    &&& dates.count(date) == 1
    &&& date[0] == key
    &&& forall|other: Row| #[trigger] dates.count(other) > 0 && other[0] == key ==> other == date
}

/// A sale on the only date with its key gives one row.
pub proof fn sale_is_on_its_date(dates: Rows, date: Row, sale: Row)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        is_only_date_with(dates, date, sale[0]),
    ensures
        sales_on_days(dates, Multiset::singleton(sale)) == Multiset::singleton(
            sale_on_day(date, sale),
        ),
{
    let sales = Multiset::singleton(sale);
    let others = dates.remove(date);
    let one = Multiset::singleton(date);
    let conditions = has_same_date();
    assert(dates =~= others.add(one));
    assert(!have_a_match(others, sales, conditions)) by {
        assert forall|row: Row, other: Row|
            #![trigger others.count(row), sales.count(other)]
            others.count(row) > 0 && sales.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(other == sale);
            assert(dates.count(row) > 0);
            same_date_is_the_same_key(row, sale);
        }
    }
    nothing_matches(others, sales, conditions);
    join_both_left(others, one, sales, conditions);
    join_two_rows(date, sale, conditions);
    same_date_is_the_same_key(date, sale);
    let pair = Multiset::singleton(date + sale);
    assert(join(dates, sales, conditions) =~= pair);
    project_adds_a_row(Multiset::empty(), sale_on_day_columns(), date + sale);
    assert(Multiset::<Row>::empty().insert(date + sale) =~= pair);
    assert(project(Multiset::<Row>::empty(), sale_on_day_columns()) =~= Multiset::<Row>::empty());
    assert(sales_on_days(dates, sales) =~= Multiset::singleton(sale_on_day(date, sale)));
}

/// What comes of a date and a sale has the values of both.
pub proof fn sale_on_day_has_its_values(date: Row, sale: Row)
    requires
        is_date_row(date),
        is_sale_row(sale),
    ensures
        is_sale_on_day(sale_on_day(date, sale)),
{
}

} // verus!
