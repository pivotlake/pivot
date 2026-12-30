//! The sales that the plan adds up: those on a date in one of some quarters of one year, each
//! with the key of the address, the price, the quarter and the year. This has what depends on the
//! columns of a sale.
//!
//! A sale is read as the key of its date, the key of its address and its price. A date is read
//! as its key, its quarter and its year.

use super::conditions::{
    column_is_compared_with_constant, columns_are_compared, equals, is_true,
    operands_are_evaluated, or_of_conditions,
};
use super::date_bounds::is_on_one_of;
use super::row_facts::find_rows_of_pair;
use planner::types::Type;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::column_value::{
    ColumnValue, Decimal, has_scale, is_null_or, value_or_null,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, compare, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// Whether the row has the key, the quarter and the year of a date, each of which can be NULL.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<i32>(row, 2)
}

/// Whether the row has the date, the address and the price of a sale, each of which can be
/// NULL.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<Decimal>(row, 2)
    &&& has_scale(row, 2, 2)
}

pub open spec fn are_date_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_date_row(row)
}

pub open spec fn are_sale_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_sale_row(row)
}

/// A year, and the quarters of it whose sums the plan reads, in the order of their sums.
pub ghost struct Quarters {
    pub year: Value,
    pub values: Seq<Value>,
}

/// The year and the quarters by which the dates of one kind of sale are chosen.
#[derive(Clone, Copy)]
pub struct QuarterChoice {
    /// The year, where `None` is NULL.
    pub year: Option<i32>,
    /// The quarters whose dates the plan joins the sales with.
    pub allowed: (i32, i32, i32),
    /// The quarters whose sums the plan reads, in the order of their sums.
    pub read: (i32, i32, i32),
}

impl QuarterChoice {
    pub open spec fn year_value(&self) -> Value {
        match self.year {
            Some(year) => Value::Integer(year as int),
            None => Value::Null,
        }
    }

    pub open spec fn allowed_values(&self) -> Seq<Value> {
        seq![
            Value::Integer(self.allowed.0 as int),
            Value::Integer(self.allowed.1 as int),
            Value::Integer(self.allowed.2 as int),
        ]
    }

    pub open spec fn read_values(&self) -> Seq<Value> {
        seq![
            Value::Integer(self.read.0 as int),
            Value::Integer(self.read.1 as int),
            Value::Integer(self.read.2 as int),
        ]
    }

    /// The year and the quarters whose sums are read.
    pub open spec fn quarters(&self) -> Quarters {
        Quarters { year: self.year_value(), values: self.read_values() }
    }

    /// Whether the three quarters whose sums are read are different ones.
    pub open spec fn reads_different_quarters(&self) -> bool {
        self.read.0 != self.read.1 && self.read.0 != self.read.2 && self.read.1 != self.read.2
    }

    /// Whether the three quarters whose sums are read are different ones.
    pub fn has_different_quarters(&self) -> (are_different: bool)
        ensures
            are_different == self.reads_different_quarters(),
    {
        self.read.0 != self.read.1 && self.read.0 != self.read.2 && self.read.1 != self.read.2
    }

    /// The dates that the plan joins the sales with.
    pub open spec fn allowed_dates(&self, dates: Rows) -> Rows {
        filter(dates, in_year_and_quarters(self.year_value(), self.allowed_values()))
    }

    /// The dates in the quarters whose sums are read, of those that the plan joins the sales
    /// with.
    pub open spec fn read_dates(&self, dates: Rows) -> Rows {
        self.allowed_dates(dates).filter(is_in_one_of(self.read_values()))
    }

    /// The other dates that the plan joins the sales with.
    pub open spec fn other_dates(&self, dates: Rows) -> Rows {
        self.allowed_dates(dates).filter(|date: Row| !is_in_one_of(self.read_values())(date))
    }
}

/// `d_year = year AND d_qoy IN (quarters)`, on a date. There are three quarters.
pub open spec fn in_year_and_quarters(year: Value, quarters: Seq<Value>) -> Seq<Expression> {
    seq![
        equals(Expression::Column(2), Expression::Constant(year)),
        Expression::Or(
            seq![
                equals(Expression::Column(1), Expression::Constant(quarters[0])),
                equals(Expression::Column(1), Expression::Constant(quarters[1])),
                equals(Expression::Column(1), Expression::Constant(quarters[2])),
            ],
        ),
    ]
}

/// Whether the quarter of a date is one of `quarters`.
pub open spec fn is_in_one_of(quarters: Seq<Value>) -> spec_fn(Row) -> bool {
    |date: Row| exists|i: int| 0 <= i < quarters.len() && date[1] == #[trigger] quarters[i]
}

/// `ss_sold_date_sk = d_date_sk`, on a sale followed by a date.
pub open spec fn has_same_date() -> Seq<Expression> {
    seq![equals(Expression::Column(0), Expression::Column(3))]
}

/// The address and the price of a sale followed by a date, and the quarter and the year of the
/// date.
pub open spec fn sale_in_quarter_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// Each sale on one of `dates`, with the quarter and the year of that date.
pub open spec fn sales_in_quarters(sales: Rows, dates: Rows) -> Rows {
    project(join(sales, dates, has_same_date()), sale_in_quarter_columns())
}

/// What a sale on a date becomes.
pub open spec fn sale_in_quarter(sale: Row, date: Row) -> Row {
    seq![sale[1], sale[2], date[1], date[2]]
}

/// A date is in the year and one of the three quarters if its year is that year, which is not
/// NULL then, and its quarter is one of them.
pub proof fn date_is_in_year_and_quarters(date: Row, year: Value, quarters: Seq<Value>)
    requires
        is_date_row(date),
        year == Value::Null || year is Integer,
        quarters.len() == 3,
        quarters[0] is Integer && quarters[1] is Integer && quarters[2] is Integer,
    ensures
        passes_all(in_year_and_quarters(year, quarters), date) == (year != Value::Null && date[2]
            == year && (date[1] == quarters[0] || date[1] == quarters[1] || date[1]
            == quarters[2])),
{
    let conditions = in_year_and_quarters(year, quarters);
    let operands = seq![
        equals(Expression::Column(1), Expression::Constant(quarters[0])),
        equals(Expression::Column(1), Expression::Constant(quarters[1])),
        equals(Expression::Column(1), Expression::Constant(quarters[2])),
    ];
    let values = evaluate_operands(operands, date);
    operands_are_evaluated(operands, date);
    column_is_compared_with_constant(2, CompareType::Equal, year, date);
    column_is_compared_with_constant(1, CompareType::Equal, quarters[0], date);
    column_is_compared_with_constant(1, CompareType::Equal, quarters[1], date);
    column_is_compared_with_constant(1, CompareType::Equal, quarters[2], date);
    assert(values[0] == compare(date[1], CompareType::Equal, quarters[0]));
    assert(values[1] == compare(date[1], CompareType::Equal, quarters[1]));
    assert(values[2] == compare(date[1], CompareType::Equal, quarters[2]));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
    or_of_conditions(values);
    assert(conditions[1] == Expression::Or(operands));
    assert(evaluate(conditions[1], date) == or(values));
    let in_quarters = date[1] == quarters[0] || date[1] == quarters[1] || date[1] == quarters[2];
    if in_quarters {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2);
    }
    assert(is_true(or(values)) == in_quarters);
    assert(is_true(evaluate(conditions[0], date)) == (year != Value::Null && date[2] == year));
    assert(passes_all(conditions, date) == (is_true(evaluate(conditions[0], date)) && is_true(
        evaluate(conditions[1], date),
    ))) by {
        if is_true(evaluate(conditions[0], date)) && is_true(evaluate(conditions[1], date)) {
            assert forall|i: int| 0 <= i < conditions.len() implies is_true(
                evaluate(#[trigger] conditions[i], date),
            ) by {
                assert(i == 0 || i == 1);
            }
        }
    }
}

/// A sale and a date are joined if the sale has the key of the date.
proof fn same_date_is_the_same_key(sale: Row, date: Row)
    requires
        is_sale_row(sale),
        is_date_row(date),
    ensures
        passes_all(has_same_date(), sale + date) == (sale[0] != Value::Null && sale[0] == date[0]),
        evaluate_each(sale_in_quarter_columns(), sale + date) == sale_in_quarter(sale, date),
{
    let pair = sale + date;
    assert(pair[0] == sale[0] && pair[1] == sale[1] && pair[2] == sale[2] && pair[3] == date[0]
        && pair[4] == date[1] && pair[5] == date[2]);
    columns_are_compared(0, 3, pair);
    assert(has_same_date()[0] == equals(Expression::Column(0), Expression::Column(3)));
    assert(evaluate_each(sale_in_quarter_columns(), pair) =~= sale_in_quarter(sale, date));
}

/// Nothing comes of no sales.
pub proof fn no_sales_are_in_no_quarters(dates: Rows)
    ensures
        sales_in_quarters(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    assert(product(nothing, dates) =~= nothing);
    assert(join(nothing, dates, has_same_date()) =~= nothing);
    assert(project(nothing, sale_in_quarter_columns()) =~= nothing);
}

/// More sales add what comes of them.
pub proof fn more_sales_add_theirs(sales: Rows, more: Rows, dates: Rows)
    ensures
        sales_in_quarters(sales.add(more), dates) == sales_in_quarters(sales, dates).add(
            sales_in_quarters(more, dates),
        ),
{
    join_both_left(sales, more, dates, has_same_date());
    project_both(
        join(sales, dates, has_same_date()),
        join(more, dates, has_same_date()),
        sale_in_quarter_columns(),
    );
}

/// What comes of the sales of each item is what comes of all sales.
pub proof fn sales_of_items_add_up<T>(items: Seq<T>, sales_of: spec_fn(T) -> Rows, dates: Rows)
    ensures
        rows_of_items(items, |item: T| sales_in_quarters(sales_of(item), dates)) == sales_in_quarters(
            rows_of_items(items, sales_of),
            dates,
        ),
    decreases items.len(),
{
    if items.len() == 0 {
        no_sales_are_in_no_quarters(dates);
    } else {
        sales_of_items_add_up(items.drop_last(), sales_of, dates);
        more_sales_add_theirs(
            rows_of_items(items.drop_last(), sales_of),
            sales_of(items.last()),
            dates,
        );
    }
}

/// A sale without a date is left out, like one whose date none of `dates` has.
pub proof fn sale_without_date_is_left_out(sale: Row, dates: Rows)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        sale[0] == Value::Null || forall|date: Row| #[trigger]
            dates.count(date) > 0 ==> date[0] != sale[0],
    ensures
        sales_in_quarters(Multiset::singleton(sale), dates) == Multiset::<Row>::empty(),
{
    let sales = Multiset::singleton(sale);
    let nothing = Multiset::<Row>::empty();
    assert(!have_a_match(sales, dates, has_same_date())) by {
        assert forall|row: Row, date: Row|
            #![trigger sales.count(row), dates.count(date)]
            sales.count(row) > 0 && dates.count(date) > 0 implies !passes_all(
            has_same_date(),
            row + date,
        ) by {
            assert(row == sale);
            same_date_is_the_same_key(sale, date);
        }
    }
    nothing_matches(sales, dates, has_same_date());
    assert(project(nothing, sale_in_quarter_columns()) =~= nothing);
}

/// Whether `date` is the only one of `dates` with the key `key`, which is not NULL.
pub open spec fn is_only_date_with(dates: Rows, date: Row, key: Value) -> bool {
    &&& key != Value::Null
    &&& dates.count(date) == 1
    &&& date[0] == key
    &&& forall|other: Row| #[trigger] dates.count(other) > 0 && other[0] == key ==> other == date
}

/// A sale on the only date with its key gives one row.
pub proof fn sale_is_on_its_date(sale: Row, dates: Rows, date: Row)
    requires
        are_date_rows(dates),
        is_sale_row(sale),
        is_only_date_with(dates, date, sale[0]),
    ensures
        sales_in_quarters(Multiset::singleton(sale), dates) == Multiset::singleton(
            sale_in_quarter(sale, date),
        ),
{
    let sales = Multiset::singleton(sale);
    let others = dates.remove(date);
    let one = Multiset::singleton(date);
    let nothing = Multiset::<Row>::empty();
    let conditions = has_same_date();
    assert(dates =~= others.add(one));
    assert(!have_a_match(sales, others, conditions)) by {
        assert forall|row: Row, other: Row|
            #![trigger sales.count(row), others.count(other)]
            sales.count(row) > 0 && others.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(row == sale);
            assert(dates.count(other) > 0);
            same_date_is_the_same_key(sale, other);
        }
    }
    nothing_matches(sales, others, conditions);
    join_both_right(sales, others, one, conditions);
    join_two_rows(sale, date, conditions);
    same_date_is_the_same_key(sale, date);
    let pair = Multiset::singleton(sale + date);
    assert(join(sales, dates, conditions) =~= pair);
    project_adds_a_row(nothing, sale_in_quarter_columns(), sale + date);
    assert(nothing.insert(sale + date) =~= pair);
    assert(project(nothing, sale_in_quarter_columns()) =~= nothing);
    assert(sales_in_quarters(sales, dates) =~= Multiset::singleton(sale_in_quarter(sale, date)));
}

/// What comes of the first rows with one more is what comes of them and of that one.
pub proof fn one_more_sale_is_read(dates: Rows, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
    ensures
        sales_in_quarters(rows.take(i + 1).to_multiset(), dates) == sales_in_quarters(
            rows.take(i).to_multiset(),
            dates,
        ).add(sales_in_quarters(Multiset::singleton(rows[i]), dates)),
{
    let earlier = rows.take(i).to_multiset();
    let only_sale = Multiset::singleton(rows[i]);
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    assert(rows.take(i + 1).to_multiset() =~= earlier.add(only_sale));
    more_sales_add_theirs(earlier, only_sale, dates);
}

/// The price of a sale whose digits are read as an integer.
pub open spec fn price_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// The digits of the price are what is read of it as an integer.
pub proof fn digits_are_the_price(row: Row, digits: Option<i64>)
    requires
        is_sale_row(row),
        value_or_null(digits) == reinterpret(row[2], sale_types()[2], Type::Int64),
    ensures
        row[2] == price_value(digits),
{
    if row[2] != Value::Null {
        let price = choose|price: Decimal| #[trigger] price.sql_value() == row[2];
        assert(row[2] == Value::Decimal { digits: price.digits as int, scale: 2 });
    }
}

/// Sales on none of the dates can be left out.
pub proof fn sales_on_other_dates_do_not_matter(read: Rows, all: Rows, dates: Rows)
    requires
        are_sale_rows(all),
        are_date_rows(dates),
        read.subset_of(all),
        all.filter(is_on_one_of(dates, 0)).subset_of(read),
    ensures
        sales_in_quarters(read, dates) == sales_in_quarters(all, dates),
{
    let others = all.sub(read);
    let nothing = Multiset::<Row>::empty();
    assert(all =~= read.add(others));
    more_sales_add_theirs(read, others, dates);
    assert(!have_a_match(others, dates, has_same_date())) by {
        assert forall|sale: Row, date: Row|
            #![trigger others.count(sale), dates.count(date)]
            others.count(sale) > 0 && dates.count(date) > 0 implies !passes_all(
            has_same_date(),
            sale + date,
        ) by {
            assert(all.count(sale) > 0);
            same_date_is_the_same_key(sale, date);
            if sale[0] != Value::Null && sale[0] == date[0] {
                assert(is_on_one_of(dates, 0)(sale));
                assert(all.filter(is_on_one_of(dates, 0)).count(sale) == all.count(sale));
            }
        }
    }
    nothing_matches(others, dates, has_same_date());
    assert(project(nothing, sale_in_quarter_columns()) =~= nothing);
    let found = sales_in_quarters(read, dates);
    assert(found.add(nothing) =~= found);
}

/// Whether each of `dates` is in the year of `quarters`, and in one of its quarters.
pub open spec fn are_dates_in(dates: Rows, quarters: Quarters) -> bool {
    forall|date: Row| #[trigger]
        dates.count(date) > 0 ==> {
            &&& is_date_row(date)
            &&& date[2] is Integer
            &&& date[2] == quarters.year
            &&& is_in_one_of(quarters.values)(date)
        }
}

impl QuarterChoice {
    /// The dates in the quarters whose sums are read are in the year and in one of those
    /// quarters.
    pub proof fn read_dates_are_known(&self, dates: Rows)
        requires
            are_date_rows(dates),
        ensures
            are_dates_in(self.read_dates(dates), self.quarters()),
            are_date_rows(self.read_dates(dates)),
            are_date_rows(self.other_dates(dates)),
            are_date_rows(self.allowed_dates(dates)),
    {
        let read = self.read_dates(dates);
        assert forall|date: Row| #[trigger] read.count(date) > 0 implies {
            &&& is_date_row(date)
            &&& date[2] is Integer
            &&& date[2] == self.quarters().year
            &&& is_in_one_of(self.quarters().values)(date)
        } by {
            assert(dates.count(date) > 0);
            date_is_in_year_and_quarters(date, self.year_value(), self.allowed_values());
        }
        assert forall|date: Row| #[trigger]
            self.other_dates(dates).count(date) > 0 implies is_date_row(date) by {
            assert(dates.count(date) > 0);
        }
        assert forall|date: Row| #[trigger]
            self.allowed_dates(dates).count(date) > 0 implies is_date_row(date) by {
            assert(dates.count(date) > 0);
        }
    }

    /// The sales that the plan adds up are those in the quarters whose sums are read, and those
    /// in the other quarters.
    pub proof fn sales_are_read_or_other(&self, sales: Rows, dates: Rows)
        ensures
            sales_in_quarters(sales, self.allowed_dates(dates)) == sales_in_quarters(
                sales,
                self.read_dates(dates),
            ).add(sales_in_quarters(sales, self.other_dates(dates))),
    {
        let (read, other) = (self.read_dates(dates), self.other_dates(dates));
        assert(self.allowed_dates(dates) =~= read.add(other));
        join_both_right(sales, read, other, has_same_date());
        project_both(
            join(sales, read, has_same_date()),
            join(sales, other, has_same_date()),
            sale_in_quarter_columns(),
        );
    }
}

/// Whether each row is the key of an address, a price, a quarter and a year, of which all but the
/// price are integers or NULL, and the last two are those of one of `dates`.
pub open spec fn are_sales_on(found: Rows, dates: Rows) -> bool {
    forall|row: Row| #[trigger]
        found.count(row) > 0 ==> {
            &&& row.len() == 4
            &&& row[0] is Integer || row[0] is Null
            &&& row[2] is Integer || row[2] is Null
            &&& row[3] is Integer || row[3] is Null
            &&& exists|date: Row| #[trigger]
                dates.count(date) > 0 && row[2] == date[1] && row[3] == date[2]
        }
}

/// What comes of sales and dates has the address and the price of a sale, and the quarter and
/// the year of one of the dates.
pub proof fn sales_in_quarters_are_sales(sales: Rows, dates: Rows)
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
    ensures
        are_sales_on(sales_in_quarters(sales, dates), dates),
{
    let found = sales_in_quarters(sales, dates);
    let joined = join(sales, dates, has_same_date());
    assert forall|row: Row| #[trigger] found.count(row) > 0 implies {
        &&& row.len() == 4
        &&& row[0] is Integer || row[0] is Null
        &&& row[2] is Integer || row[2] is Null
        &&& row[3] is Integer || row[3] is Null
        &&& exists|date: Row| #[trigger]
            dates.count(date) > 0 && row[2] == date[1] && row[3] == date[2]
    } by {
        projected_row_has_a_source(joined, sale_in_quarter_columns(), row);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_in_quarter_columns(), pair) == row;
        assert(product(sales, dates).count(pair) > 0);
        let (sale, date) = find_rows_of_pair(sales, dates, pair);
        same_date_is_the_same_key(sale, date);
        assert(row == sale_in_quarter(sale, date));
        assert(dates.count(date) > 0 && row[2] == date[1] && row[3] == date[2]);
    }
}

} // verus!
