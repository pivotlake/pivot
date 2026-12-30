//! The rows that the plan joins: for each sale that was shipped on one of the dates, from a
//! warehouse, with a ship mode and through a call center that are known, a row with the three
//! names and the days it took.

use super::keyed_rows::{
    creates_one_row, equal_columns, equal_columns_have_the_same_integer, has_key, is_keyed,
    is_row_with_key, look_up_on_the_left, look_up_on_the_right, one_row, project_no_rows,
    project_one_row, row_with_key, twice_itself_is_nothing,
};
use planner::types::Type;
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, nothing_matches,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::expression::{
    CompareType, Expression, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns that are read of a sale: its ship date, its warehouse, its ship mode, its call
/// center and its date.
pub open spec fn sale_columns() -> Seq<usize> {
    seq![2, 14, 13, 11, 0]
}

/// The types of the columns that are read of the sales.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

/// What the query reads of the tables that it looks the sales up in.
pub ghost struct Query {
    /// The name and the key of each warehouse.
    pub warehouses: Rows,
    /// The key of each date in the months.
    pub ship_dates: Rows,
    /// The key and the type of each ship mode.
    pub ship_modes: Rows,
    /// The key and the name of each call center.
    pub call_centers: Rows,
    pub constants: Row,
    /// What the query shows of the name of a warehouse.
    pub shorten: PivotFunction,
}

impl Query {
    pub open spec fn is_keyed(self) -> bool {
        &&& is_keyed(self.warehouses, 1, 2)
        &&& is_keyed(self.ship_dates, 0, 1)
        &&& is_keyed(self.ship_modes, 0, 2)
        &&& is_keyed(self.call_centers, 0, 2)
    }
}

/// Whether the row has the ship date, the warehouse, the ship mode, the call center and the date
/// of a sale, each of which can be NULL.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 5
    &&& forall|column: int|
        0 <= column < 5 ==> (#[trigger] row[column]) is Integer || row[column] == Value::Null
}

pub open spec fn are_sale_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_sale_row(row)
}

/// The last of the months of the query: the first one, which is the first constant, and as many
/// months more as the second constant says. It is NULL if the first month is.
pub open spec fn last_month_of(constants: Row) -> Value {
    calculate(
        constants[0],
        ArithmeticOperator::Add,
        constants[1],
        NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    )
}

/// The conditions on the month of a date, which is its first column.
pub open spec fn in_months(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(Expression::Constant(constants[0])),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[0])),
                    operator: ArithmeticOperator::Add,
                    right: Box::new(Expression::Constant(constants[1])),
                    result: NumberType::Integer {
                        smallest: i32::MIN as int,
                        largest: i32::MAX as int,
                    },
                },
            ),
        },
    ]
}

/// The keys of the dates in the months, of dates with their month and their key.
pub open spec fn dates_in_months(dates: Rows, constants: Row) -> Rows {
    project(filter(dates, in_months(constants)), seq![Expression::Column(1)])
}

/// Whether a month is one of those from the first to the last. No month is, if one of the two is
/// NULL.
pub open spec fn is_in_months(month: Value, first_month: Value, last_month: Value) -> bool {
    &&& month is Integer
    &&& first_month is Integer
    &&& last_month is Integer
    &&& first_month->Integer_0 <= month->Integer_0 <= last_month->Integer_0
}

/// With one more date, there is one more key if its month is one of the months.
pub proof fn one_more_date(dates: Rows, date: Row, constants: Row)
    requires
        date.len() == 2,
        date[0] is Integer || date[0] == Value::Null,
        constants[0] is Integer || constants[0] == Value::Null,
        constants[1] is Integer,
    ensures
        dates_in_months(dates.insert(date), constants) == if is_in_months(
            date[0],
            constants[0],
            last_month_of(constants),
        ) {
            dates_in_months(dates, constants).insert(seq![date[1]])
        } else {
            dates_in_months(dates, constants)
        },
{
    reveal_with_fuel(evaluate, 3);
    let conditions = in_months(constants);
    let key = seq![Expression::Column(1)];
    assert(evaluate(conditions[0], date) == compare(
        date[0],
        CompareType::GreaterEqual,
        constants[0],
    ));
    let last_month = last_month_of(constants);
    assert(last_month is Integer || last_month == Value::Null);
    assert(evaluate(conditions[1], date) == compare(date[0], CompareType::LessEqual, last_month));
    assert(passes_all(conditions, date) == is_in_months(date[0], constants[0], last_month));
    if is_in_months(date[0], constants[0], last_month) {
        assert(filter(dates.insert(date), conditions) =~= filter(dates, conditions).insert(date));
        project_adds_a_row(filter(dates, conditions), key, date);
        assert(evaluate_each(key, date) =~= seq![date[1]]);
    } else {
        assert(filter(dates.insert(date), conditions) =~= filter(dates, conditions));
    }
}

/// The sales that were shipped on one of the dates, with the key of that date.
pub open spec fn sales_on_dates(sales: Rows, dates: Rows) -> Rows {
    project(
        filter(product(sales, dates), equal_columns(0, 5)),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
        ],
    )
}

/// The sales from one of the warehouses, with its name in place of its key.
pub open spec fn sales_from_warehouses(warehouses: Rows, sales: Rows) -> Rows {
    project(
        filter(product(warehouses, sales), equal_columns(1, 3)),
        seq![
            Expression::Column(0),
            Expression::Column(2),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
        ],
    )
}

/// The sales whose third column is the key of one of `others`, with its name at the end in place
/// of the key.
pub open spec fn sales_with_names(sales: Rows, others: Rows) -> Rows {
    project(
        filter(product(sales, others), equal_columns(2, 5)),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(6),
        ],
    )
}

/// What the query shows of the name of a warehouse, in place of the name.
pub open spec fn with_short_names(sales: Rows, shorten: PivotFunction) -> Rows {
    project(
        sales,
        seq![
            Expression::Call { function: shorten, arguments: seq![Expression::Column(0)] },
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
        ],
    )
}

/// The three names of each sale, and the days from its date to its ship date.
pub open spec fn with_days(sales: Rows) -> Rows {
    project(
        sales,
        seq![
            Expression::Column(0),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Arithmetic {
                left: Box::new(Expression::Column(1)),
                operator: ArithmeticOperator::Subtract,
                right: Box::new(Expression::Column(2)),
                result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
            },
        ],
    )
}

/// The rows that the plan groups, for these sales.
pub open spec fn joined_delays(query: Query, sales: Rows) -> Rows {
    with_days(
        with_short_names(
            sales_with_names(
                sales_with_names(
                    sales_from_warehouses(
                        query.warehouses,
                        sales_on_dates(sales, query.ship_dates),
                    ),
                    query.ship_modes,
                ),
                query.call_centers,
            ),
            query.shorten,
        ),
    )
}

/// The days from the date of a sale to its ship date.
pub open spec fn days_of(sale: Row) -> Value {
    calculate(
        sale[0],
        ArithmeticOperator::Subtract,
        sale[4],
        NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    )
}

/// Whether the plan joins the sale with a row of each other table.
pub open spec fn is_joined(query: Query, sale: Row) -> bool {
    &&& sale[0] is Integer && has_key(query.ship_dates, 0, sale[0]->Integer_0)
    &&& sale[1] is Integer && has_key(query.warehouses, 1, sale[1]->Integer_0)
    &&& sale[2] is Integer && has_key(query.ship_modes, 0, sale[2]->Integer_0)
    &&& sale[3] is Integer && has_key(query.call_centers, 0, sale[3]->Integer_0)
}

/// The row that the plan groups for a sale, if it is joined.
pub open spec fn delay_row(query: Query, sale: Row) -> Option<Row> {
    if is_joined(query, sale) {
        Some(
            seq![
                query.shorten.call(
                    seq![row_with_key(query.warehouses, 1, sale[1]->Integer_0)[0]],
                ),
                row_with_key(query.ship_modes, 0, sale[2]->Integer_0)[1],
                row_with_key(query.call_centers, 0, sale[3]->Integer_0)[1],
                days_of(sale),
            ],
        )
    } else {
        None
    }
}

pub open spec fn make_delay_row(query: Query) -> spec_fn(Row) -> Option<Row> {
    |sale: Row| delay_row(query, sale)
}

/// The rows that the plan groups for a sale.
pub open spec fn delay_of(query: Query) -> spec_fn(Row) -> Rows {
    |sale: Row| one_row(delay_row(query, sale))
}

pub proof fn a_delay_is_one_row(query: Query)
    ensures
        creates_one_row(delay_of(query), make_delay_row(query)),
{
}

proof fn sales_of_both_on_dates(first: Rows, second: Rows, dates: Rows)
    ensures
        sales_on_dates(first.add(second), dates) == sales_on_dates(first, dates).add(
            sales_on_dates(second, dates),
        ),
{
    let conditions = equal_columns(0, 5);
    join_both_left(first, second, dates, conditions);
    project_both(
        join(first, dates, conditions),
        join(second, dates, conditions),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
        ],
    );
}

proof fn sales_of_both_from_warehouses(warehouses: Rows, first: Rows, second: Rows)
    ensures
        sales_from_warehouses(warehouses, first.add(second)) == sales_from_warehouses(
            warehouses,
            first,
        ).add(sales_from_warehouses(warehouses, second)),
{
    let conditions = equal_columns(1, 3);
    join_both_right(warehouses, first, second, conditions);
    project_both(
        join(warehouses, first, conditions),
        join(warehouses, second, conditions),
        seq![
            Expression::Column(0),
            Expression::Column(2),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
        ],
    );
}

proof fn sales_of_both_with_names(first: Rows, second: Rows, others: Rows)
    ensures
        sales_with_names(first.add(second), others) == sales_with_names(first, others).add(
            sales_with_names(second, others),
        ),
{
    let conditions = equal_columns(2, 5);
    join_both_left(first, second, others, conditions);
    project_both(
        join(first, others, conditions),
        join(second, others, conditions),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(6),
        ],
    );
}

/// The plan joins each of two lists of sales by itself.
proof fn delays_of_both(query: Query, first: Rows, second: Rows)
    ensures
        joined_delays(query, first.add(second)) == joined_delays(query, first).add(
            joined_delays(query, second),
        ),
{
    sales_of_both_on_dates(first, second, query.ship_dates);
    let (first, second) = (
        sales_on_dates(first, query.ship_dates),
        sales_on_dates(second, query.ship_dates),
    );
    sales_of_both_from_warehouses(query.warehouses, first, second);
    let (first, second) = (
        sales_from_warehouses(query.warehouses, first),
        sales_from_warehouses(query.warehouses, second),
    );
    sales_of_both_with_names(first, second, query.ship_modes);
    let (first, second) = (
        sales_with_names(first, query.ship_modes),
        sales_with_names(second, query.ship_modes),
    );
    sales_of_both_with_names(first, second, query.call_centers);
    let (first, second) = (
        sales_with_names(first, query.call_centers),
        sales_with_names(second, query.call_centers),
    );
    project_both(
        first,
        second,
        seq![
            Expression::Call { function: query.shorten, arguments: seq![Expression::Column(0)] },
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
        ],
    );
    let (first, second) = (
        with_short_names(first, query.shorten),
        with_short_names(second, query.shorten),
    );
    project_both(
        first,
        second,
        seq![
            Expression::Column(0),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Arithmetic {
                left: Box::new(Expression::Column(1)),
                operator: ArithmeticOperator::Subtract,
                right: Box::new(Expression::Column(2)),
                result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
            },
        ],
    );
}

proof fn no_sales_are_on_dates(dates: Rows)
    ensures
        sales_on_dates(Multiset::empty(), dates) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    sales_of_both_on_dates(nothing, nothing, dates);
    assert(nothing.add(nothing) =~= nothing);
    twice_itself_is_nothing(sales_on_dates(nothing, dates));
}

proof fn no_sales_are_from_warehouses(warehouses: Rows)
    ensures
        sales_from_warehouses(warehouses, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    sales_of_both_from_warehouses(warehouses, nothing, nothing);
    assert(nothing.add(nothing) =~= nothing);
    twice_itself_is_nothing(sales_from_warehouses(warehouses, nothing));
}

proof fn no_sales_have_names(others: Rows)
    ensures
        sales_with_names(Multiset::empty(), others) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    sales_of_both_with_names(nothing, nothing, others);
    assert(nothing.add(nothing) =~= nothing);
    twice_itself_is_nothing(sales_with_names(nothing, others));
}

/// What the plan has for one sale after its first join.
proof fn one_sale_on_dates(sale: Row, dates: Rows)
    requires
        is_sale_row(sale),
        is_keyed(dates, 0, 1),
    ensures
        sales_on_dates(Multiset::singleton(sale), dates) == if sale[0] is Integer && has_key(
            dates,
            0,
            sale[0]->Integer_0,
        ) {
            Multiset::singleton(sale.push(sale[0]))
        } else {
            Multiset::empty()
        },
{
    let all = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ];
    look_up_on_the_right(sale, dates, 0, 0, 1);
    if sale[0] is Integer && has_key(dates, 0, sale[0]->Integer_0) {
        let date = row_with_key(dates, 0, sale[0]->Integer_0);
        assert(dates.count(date) > 0 && date[0] == sale[0]);
        let pair = sale + date;
        project_one_row(pair, all);
        assert(evaluate_each(all, pair) =~= sale.push(sale[0]));
    } else {
        project_no_rows(all);
    }
}

/// The same after its second join, for a sale with the key of its ship date at the end.
proof fn one_sale_from_warehouses(warehouses: Rows, sale: Row)
    requires
        sale.len() == 6,
        sale[1] is Integer || sale[1] == Value::Null,
        is_keyed(warehouses, 1, 2),
    ensures
        sales_from_warehouses(warehouses, Multiset::singleton(sale)) == if sale[1] is Integer
            && has_key(warehouses, 1, sale[1]->Integer_0) {
            Multiset::singleton(
                seq![
                    row_with_key(warehouses, 1, sale[1]->Integer_0)[0],
                    sale[0],
                    sale[2],
                    sale[3],
                    sale[4],
                ],
            )
        } else {
            Multiset::empty()
        },
{
    let kept = seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ];
    look_up_on_the_left(warehouses, sale, 1, 1, 2);
    if sale[1] is Integer && has_key(warehouses, 1, sale[1]->Integer_0) {
        let warehouse = row_with_key(warehouses, 1, sale[1]->Integer_0);
        assert(warehouses.count(warehouse) > 0);
        let pair = warehouse + sale;
        project_one_row(pair, kept);
        assert(evaluate_each(kept, pair) =~= seq![warehouse[0], sale[0], sale[2], sale[3], sale[4]]);
    } else {
        project_no_rows(kept);
    }
}

/// The same after one of the last two joins.
proof fn one_sale_with_names(sale: Row, others: Rows)
    requires
        sale.len() == 5,
        sale[2] is Integer || sale[2] == Value::Null,
        is_keyed(others, 0, 2),
    ensures
        sales_with_names(Multiset::singleton(sale), others) == if sale[2] is Integer && has_key(
            others,
            0,
            sale[2]->Integer_0,
        ) {
            Multiset::singleton(
                seq![
                    sale[0],
                    sale[1],
                    sale[3],
                    sale[4],
                    row_with_key(others, 0, sale[2]->Integer_0)[1],
                ],
            )
        } else {
            Multiset::empty()
        },
{
    let kept = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
    ];
    look_up_on_the_right(sale, others, 2, 0, 2);
    if sale[2] is Integer && has_key(others, 0, sale[2]->Integer_0) {
        let other = row_with_key(others, 0, sale[2]->Integer_0);
        assert(others.count(other) > 0);
        let pair = sale + other;
        project_one_row(pair, kept);
        assert(evaluate_each(kept, pair) =~= seq![sale[0], sale[1], sale[3], sale[4], other[1]]);
    } else {
        project_no_rows(kept);
    }
}

/// What the last two steps make of one row with the name of the warehouse, the ship date, the
/// date and the two other names.
proof fn one_sale_with_days(sale: Row, shorten: PivotFunction)
    requires
        sale.len() == 5,
    ensures
        with_days(with_short_names(Multiset::singleton(sale), shorten)) == Multiset::singleton(
            seq![
                shorten.call(seq![sale[0]]),
                sale[3],
                sale[4],
                calculate(
                    sale[1],
                    ArithmeticOperator::Subtract,
                    sale[2],
                    NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
                ),
            ],
        ),
{
    reveal_with_fuel(evaluate, 3);
    reveal_with_fuel(evaluate_operands, 3);
    let call = Expression::Call { function: shorten, arguments: seq![Expression::Column(0)] };
    let shortened = seq![
        call,
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ];
    let days = Expression::Arithmetic {
        left: Box::new(Expression::Column(1)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Column(2)),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    };
    let shown = seq![Expression::Column(0), Expression::Column(3), Expression::Column(4), days];
    project_one_row(sale, shortened);
    assert(evaluate_operands(seq![Expression::Column(0)], sale) =~= seq![sale[0]]);
    assert(evaluate(call, sale) == shorten.call(seq![sale[0]]));
    let short = seq![shorten.call(seq![sale[0]]), sale[1], sale[2], sale[3], sale[4]];
    assert(evaluate_each(shortened, sale) =~= short);
    project_one_row(short, shown);
    assert(evaluate(days, short) == calculate(
        sale[1],
        ArithmeticOperator::Subtract,
        sale[2],
        NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    ));
    assert(evaluate_each(shown, short) =~= seq![
        shorten.call(seq![sale[0]]),
        sale[3],
        sale[4],
        calculate(
            sale[1],
            ArithmeticOperator::Subtract,
            sale[2],
            NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
        ),
    ]);
}

proof fn no_sales_have_days(shorten: PivotFunction)
    ensures
        with_days(with_short_names(Multiset::empty(), shorten)) == Multiset::<Row>::empty(),
{
}

/// The plan has one row for a sale that is joined, and none for another.
proof fn delay_of_one_sale(query: Query, sale: Row)
    requires
        query.is_keyed(),
        is_sale_row(sale),
    ensures
        joined_delays(query, Multiset::singleton(sale)) == one_row(delay_row(query, sale)),
{
    let nothing = Multiset::<Row>::empty();
    no_sales_are_from_warehouses(query.warehouses);
    no_sales_have_names(query.ship_modes);
    no_sales_have_names(query.call_centers);
    no_sales_have_days(query.shorten);
    one_sale_on_dates(sale, query.ship_dates);
    if sale[0] is Integer && has_key(query.ship_dates, 0, sale[0]->Integer_0) {
        let on_date = sale.push(sale[0]);
        one_sale_from_warehouses(query.warehouses, on_date);
        if sale[1] is Integer && has_key(query.warehouses, 1, sale[1]->Integer_0) {
            let name = row_with_key(query.warehouses, 1, sale[1]->Integer_0)[0];
            let from_warehouse = seq![name, sale[0], sale[2], sale[3], sale[4]];
            one_sale_with_names(from_warehouse, query.ship_modes);
            if sale[2] is Integer && has_key(query.ship_modes, 0, sale[2]->Integer_0) {
                let ship_mode = row_with_key(query.ship_modes, 0, sale[2]->Integer_0)[1];
                let with_ship_mode = seq![name, sale[0], sale[3], sale[4], ship_mode];
                one_sale_with_names(with_ship_mode, query.call_centers);
                if sale[3] is Integer && has_key(query.call_centers, 0, sale[3]->Integer_0) {
                    let call_center = row_with_key(query.call_centers, 0, sale[3]->Integer_0)[1];
                    let with_call_center = seq![name, sale[0], sale[4], ship_mode, call_center];
                    one_sale_with_days(with_call_center, query.shorten);
                }
            }
        }
    }
}

pub proof fn no_sales_have_no_delays(query: Query)
    ensures
        joined_delays(query, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    delays_of_both(query, nothing, nothing);
    assert(nothing.add(nothing) =~= nothing);
    twice_itself_is_nothing(joined_delays(query, nothing));
}

/// Whether a sale was shipped on one of the dates.
pub open spec fn is_shipped_on(dates: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| sale[0] is Integer && has_key(dates, 0, sale[0]->Integer_0)
}

/// Whether each of the dates is a key, which can be NULL.
pub open spec fn are_date_keys(dates: Rows) -> bool {
    forall|date: Row| #[trigger]
        dates.count(date) > 0 ==> date.len() == 1 && (date[0] is Integer || date[0] == Value::Null)
}

/// The plan has no rows for sales that were shipped on none of the dates.
proof fn sales_on_other_dates_have_no_delays(query: Query, sales: Rows)
    requires
        are_sale_rows(sales),
        are_date_keys(query.ship_dates),
        forall|sale: Row| #[trigger]
            sales.count(sale) > 0 ==> !is_shipped_on(query.ship_dates)(sale),
    ensures
        joined_delays(query, sales) == Multiset::<Row>::empty(),
{
    let dates = query.ship_dates;
    let conditions = equal_columns(0, 5);
    assert forall|sale: Row, date: Row|
        #![trigger sales.count(sale), dates.count(date)]
        sales.count(sale) > 0 && dates.count(date) > 0 implies !passes_all(
        conditions,
        sale + date,
    ) by {
        let pair = sale + date;
        assert(is_sale_row(sale));
        assert(pair[0] == sale[0] && pair[5] == date[0]);
        equal_columns_have_the_same_integer(pair, 0, 5);
        if passes_all(conditions, pair) {
            assert(is_row_with_key(dates, 0, sale[0]->Integer_0, date));
        }
    }
    nothing_matches(sales, dates, conditions);
    assert(sales_on_dates(sales, dates) == Multiset::<Row>::empty());
    no_sales_are_from_warehouses(query.warehouses);
    no_sales_have_names(query.ship_modes);
    no_sales_have_names(query.call_centers);
    no_sales_have_days(query.shorten);
}

/// The plan has the same rows without the sales that were shipped on none of the dates.
pub proof fn sales_on_other_dates_do_not_matter(query: Query, some: Rows, all: Rows)
    requires
        some.subset_of(all),
        all.filter(is_shipped_on(query.ship_dates)).subset_of(some),
        are_sale_rows(all),
        are_date_keys(query.ship_dates),
    ensures
        joined_delays(query, all) == joined_delays(query, some),
{
    let others = all.sub(some);
    assert(all =~= some.add(others));
    assert forall|sale: Row| #[trigger] others.count(sale) > 0 implies !is_shipped_on(
        query.ship_dates,
    )(sale) by {
        let shipped = all.filter(is_shipped_on(query.ship_dates));
        assert(shipped.count(sale) <= some.count(sale));
    }
    delays_of_both(query, some, others);
    sales_on_other_dates_have_no_delays(query, others);
    assert(joined_delays(query, some).add(Multiset::empty()) =~= joined_delays(query, some));
}

/// The plan groups the rows of all sales that are joined.
pub proof fn plan_joins_each_sale(query: Query, sales: Rows)
    requires
        query.is_keyed(),
        are_sale_rows(sales),
    ensures
        joined_delays(query, sales) == for_each_row(sales, delay_of(query)),
    decreases sales.len(),
{
    if sales.len() == 0 {
        assert(sales =~= Multiset::empty());
        no_sales_have_no_delays(query);
    } else {
        let sale = sales.choose();
        let others = sales.remove(sale);
        assert(sales.count(sale) > 0);
        assert(others.insert(sale) =~= sales);
        assert(others.add(Multiset::singleton(sale)) =~= sales);
        plan_joins_each_sale(query, others);
        for_each_row_adds_a_row(others, delay_of(query), sale);
        delays_of_both(query, others, Multiset::singleton(sale));
        delay_of_one_sale(query, sale);
    }
}

} // verus!
