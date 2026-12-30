//! The parts of the plan, as pivot wrote them in the definition of the query. The customers of
//! each kind of sale are an argument: the plan is the same with all customers and with some.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Column `index` of a row.
pub open spec fn c(index: int) -> Expression {
    Expression::Column(index)
}

/// Constant `index` of the query.
pub open spec fn k(constants: Row, index: int) -> Expression {
    Expression::Constant(constants[index])
}

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(c(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// Whether column `column` is greater than the value of `other`.
pub open spec fn is_greater(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(c(column)),
        compare_type: CompareType::Greater,
        right: Box::new(other),
    }
}

/// The first year, which is an argument, and a constant of the query added to it.
pub open spec fn year_after(constants: Row, step: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(k(constants, 0)),
        operator: ArithmeticOperator::Add,
        right: Box::new(k(constants, step)),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// What differs between the two kinds of sale: the tables, their columns, and the constants.
pub struct Kind {
    /// The tables of the sales and of the dates.
    pub sales: int,
    pub dates: int,
    /// The customer, the date, the list price and the discount, of a sale.
    pub sale_columns: Seq<Expression>,
    /// The constant with the name of the kind, and the one that the name is compared with.
    pub name: int,
    pub wanted_name: int,
    /// Which year totals are needed at all.
    pub wanted: Expression,
}

/// The sales in stores.
pub open spec fn store_kind(constants: Row) -> Kind {
    Kind {
        sales: 1,
        dates: 2,
        sale_columns: seq![c(3), c(0), c(17), c(14)],
        name: 1,
        wanted_name: 2,
        wanted: Expression::Or(
            seq![
                Expression::And(
                    seq![
                        is_equal(4, k(constants, 0)),
                        is_greater(5, k(constants, 3)),
                        is_equal(6, k(constants, 4)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(4, year_after(constants, 5)), is_equal(6, k(constants, 6))],
                ),
                Expression::And(
                    seq![
                        is_equal(4, k(constants, 0)),
                        is_greater(5, k(constants, 7)),
                        is_equal(6, k(constants, 8)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(4, year_after(constants, 9)), is_equal(6, k(constants, 10))],
                ),
            ],
        ),
    }
}

/// The sales on the web.
pub open spec fn web_kind(constants: Row) -> Kind {
    Kind {
        sales: 4,
        dates: 5,
        sale_columns: seq![c(4), c(0), c(25), c(22)],
        name: 11,
        wanted_name: 12,
        wanted: Expression::Or(
            seq![
                Expression::And(
                    seq![is_equal(4, year_after(constants, 13)), is_equal(6, k(constants, 14))],
                ),
                Expression::And(
                    seq![
                        is_equal(4, k(constants, 0)),
                        is_greater(5, k(constants, 15)),
                        is_equal(6, k(constants, 16)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(4, year_after(constants, 17)), is_equal(6, k(constants, 18))],
                ),
            ],
        ),
    }
}

/// The key, the id, the names, and four more columns of a customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(8), c(9), c(10), c(14), c(15), c(16)]
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![c(0), c(6)]
}

/// All days, with their years.
pub open spec fn days_with_years(tables: Seq<Rows>, kind: Kind) -> Rows {
    project(tables[kind.dates], key_and_year())
}

/// Whether a sale, which has four columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(1, c(4))]
}

/// The customer, the list price and the discount, of the sale, and the year of its day.
pub open spec fn customer_prices_and_year() -> Seq<Expression> {
    seq![c(0), c(2), c(3), c(5)]
}

/// The sales on some days, with the years of the days.
pub open spec fn sales_on_days(tables: Seq<Rows>, kind: Kind, days: Rows) -> Rows {
    project(
        filter(product(project(tables[kind.sales], kind.sale_columns), days), is_day_of_sale()),
        customer_prices_and_year(),
    )
}

/// The sales with their years.
pub open spec fn sales_with_years(tables: Seq<Rows>, kind: Kind) -> Rows {
    sales_on_days(tables, kind, days_with_years(tables, kind))
}

/// Whether a day is of the first year or of the one after it.
pub open spec fn is_in_two_years(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, k(constants, 0)),
                is_equal(
                    1,
                    Expression::Arithmetic {
                        left: Box::new(k(constants, 0)),
                        operator: ArithmeticOperator::Add,
                        right: Box::new(Expression::Constant(Value::Integer(1))),
                        result: NumberType::Integer {
                            smallest: i32::MIN as int,
                            largest: i32::MAX as int,
                        },
                    },
                ),
            ],
        ),
    ]
}

/// The days of the two years.
pub open spec fn days_of_two_years(tables: Seq<Rows>, constants: Row, kind: Kind) -> Rows {
    filter(days_with_years(tables, kind), is_in_two_years(constants))
}

/// The sales of the two years, with their years.
pub open spec fn sales_of_two_years(tables: Seq<Rows>, constants: Row, kind: Kind) -> Rows {
    sales_on_days(tables, kind, days_of_two_years(tables, constants, kind))
}

/// Whether a customer, who has eight columns, is the one of the sale after it.
pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![is_equal(0, c(8))]
}

/// The seven columns of the customer after the key, and the prices and the year of the sale.
pub open spec fn customer_and_sale() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(4), c(5), c(6), c(7), c(9), c(10), c(11)]
}

/// Those of `sales`, which have their years, that are to `customers`.
pub open spec fn sales_among(customers: Rows, sales: Rows) -> Rows {
    project(filter(product(customers, sales), is_customer_of_sale()), customer_and_sale())
}

/// The sales to `customers`.
pub open spec fn sales_to(customers: Rows, tables: Seq<Rows>, kind: Kind) -> Rows {
    sales_among(customers, sales_with_years(tables, kind))
}

/// The seven columns of the customer and the year: what the sales are grouped by.
pub open spec fn customer_and_year() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(9)]
}

/// What was paid: the list price without the discount.
pub open spec fn paid() -> Expression {
    Expression::Arithmetic {
        left: Box::new(c(7)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(c(8)),
        result: NumberType::Decimal { precision: 8, scale: 2 },
    }
}

/// The sum of what was paid.
pub open spec fn sum_of_paid() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: paid(), scale: 2 }]
}

/// The name of the kind, and then the id, the names, the flag, the year and the total.
pub open spec fn kind_and_sum(constants: Row, kind: Kind) -> Seq<Expression> {
    seq![k(constants, kind.name), c(0), c(1), c(2), c(3), c(7), c(8)]
}

/// Whether a sum is of the kind that it is named after.
pub open spec fn has_wanted_name(constants: Row, kind: Kind) -> Seq<Expression> {
    seq![is_equal(0, k(constants, kind.wanted_name))]
}

/// The six columns of a sum, and then the name of its kind.
pub open spec fn sum_and_kind() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(4), c(5), c(6), c(0)]
}

/// All seven columns of a year total.
pub open spec fn seven_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6)]
}

/// What `customers` paid in each year, by `sales` of one kind with their years: the id, the
/// names, the flag, the year, the total and the name of the kind.
pub open spec fn year_totals_from(customers: Rows, sales: Rows, constants: Row, kind: Kind) -> Rows {
    project(
        project(
            filter(
                project(
                    filter(
                        project(
                            aggregate(
                                sales_among(customers, sales),
                                customer_and_year(),
                                sum_of_paid(),
                            ),
                            kind_and_sum(constants, kind),
                        ),
                        has_wanted_name(constants, kind),
                    ),
                    sum_and_kind(),
                ),
                seq![kind.wanted],
            ),
            seven_columns(),
        ),
        seven_columns(),
    )
}

/// What `customers` paid in each year, for all sales of one kind.
pub open spec fn year_totals_of(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    kind: Kind,
) -> Rows {
    year_totals_from(customers, sales_with_years(tables, kind), constants, kind)
}

/// The year totals of both kinds, by sales of each kind with their years.
pub open spec fn year_totals_by(
    (store_customers, store_sales): (Rows, Rows),
    (web_customers, web_sales): (Rows, Rows),
    constants: Row,
) -> Rows {
    project(
        project(
            union_all(
                year_totals_from(store_customers, store_sales, constants, store_kind(constants)),
                year_totals_from(web_customers, web_sales, constants, web_kind(constants)),
            ),
            seven_columns(),
        ),
        seven_columns(),
    )
}

/// The year totals of both kinds.
pub open spec fn year_totals(
    store_customers: Rows,
    web_customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
) -> Rows {
    year_totals_by(
        (store_customers, sales_with_years(tables, store_kind(constants))),
        (web_customers, sales_with_years(tables, web_kind(constants))),
        constants,
    )
}

/// The year totals of both kinds, by the sales of the two years alone.
pub open spec fn year_totals_of_two_years(
    store_customers: Rows,
    web_customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
) -> Rows {
    year_totals_by(
        (store_customers, sales_of_two_years(tables, constants, store_kind(constants))),
        (web_customers, sales_of_two_years(tables, constants, web_kind(constants))),
        constants,
    )
}

/// Whether a year total is of the second year and of the kind with the name in `name`.
pub open spec fn is_of_second_year(constants: Row, step: int, name: int) -> Seq<Expression> {
    seq![is_equal(4, year_after(constants, step)), is_equal(6, k(constants, name))]
}

/// Whether a year total is of the first year, more than the constant `least`, and of the kind
/// with the name in `name`.
pub open spec fn is_of_first_year(constants: Row, least: int, name: int) -> Seq<Expression> {
    seq![
        is_equal(4, k(constants, 0)),
        is_greater(5, k(constants, least)),
        is_equal(6, k(constants, name)),
    ]
}

/// The id, the names, the flag and the total.
pub open spec fn names_and_total() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(5)]
}

/// The id and the total.
pub open spec fn id_and_total() -> Seq<Expression> {
    seq![c(0), c(5)]
}

/// The store totals of the second year with those of the first.
pub open spec fn store_totals(totals: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(
                project(filter(totals, is_of_second_year(constants, 19, 20)), names_and_total()),
                project(filter(totals, is_of_first_year(constants, 21, 22)), id_and_total()),
            ),
            seq![is_equal(0, c(5))],
        ),
        seq![c(0), c(1), c(2), c(3), c(4), c(6)],
    )
}

/// The store totals with the web total of the first year.
pub open spec fn with_first_web_total(totals: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(
                store_totals(totals, constants),
                project(filter(totals, is_of_first_year(constants, 23, 24)), id_and_total()),
            ),
            seq![is_equal(0, c(6))],
        ),
        seq![c(0), c(1), c(2), c(3), c(4), c(5), c(7)],
    )
}

/// The second total for each of the first, as a float, or the constant `otherwise` if the
/// first is not more than the constant `least`. The second total is first multiplied by the
/// constant `factor`.
pub open spec fn growth(
    constants: Row,
    (first, second): (int, int),
    (least, factor, otherwise): (int, int, int),
) -> Expression {
    Expression::Case {
        conditions: seq![is_greater(first, k(constants, least))],
        results: seq![
            Expression::Arithmetic {
                left: Box::new(
                    Expression::Cast {
                        input: Box::new(
                            Expression::Arithmetic {
                                left: Box::new(c(second)),
                                operator: ArithmeticOperator::Multiply,
                                right: Box::new(k(constants, factor)),
                                result: NumberType::Decimal { precision: 38, scale: 6 },
                            },
                        ),
                        target: NumberType::Double,
                    },
                ),
                operator: ArithmeticOperator::Divide,
                right: Box::new(
                    Expression::Cast { input: Box::new(c(first)), target: NumberType::Double },
                ),
                result: NumberType::Double,
            },
        ],
        otherwise: Box::new(k(constants, otherwise)),
    }
}

/// Whether the web total grew more than the store total.
pub open spec fn grew_more_on_web(constants: Row) -> Expression {
    Expression::Compare {
        left: Box::new(growth(constants, (6, 8), (27, 28, 29))),
        compare_type: CompareType::Greater,
        right: Box::new(growth(constants, (5, 4), (30, 31, 32))),
    }
}

/// Whether a row with all four totals has the second web total of its customer, and the web
/// total grew more.
pub open spec fn is_growing(constants: Row) -> Seq<Expression> {
    seq![is_equal(0, c(7)), grew_more_on_web(constants)]
}

/// The id, the names and the flag.
pub open spec fn four_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3)]
}

/// The id, the names, the flag, and the id and the total of the second web total.
pub open spec fn six_of_nine_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(7), c(8)]
}

/// The rows with all four totals of a customer, before the id, the names and the flag are
/// picked.
pub open spec fn rows_with_four_totals(totals: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(
                with_first_web_total(totals, constants),
                project(filter(totals, is_of_second_year(constants, 25, 26)), id_and_total()),
            ),
            is_growing(constants),
        ),
        six_of_nine_columns(),
    )
}

/// The customers whose web total grew more than their store total, by the year totals.
pub open spec fn growing_customers(totals: Rows, constants: Row) -> Rows {
    project(rows_with_four_totals(totals, constants), four_columns())
}

/// By the id, the names and the flag, with NULL first.
pub open spec fn by_names() -> Seq<SortKey> {
    seq![
        SortKey { expression: c(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: c(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: c(2), is_descending: false, has_nulls_first: true },
        SortKey { expression: c(3), is_descending: false, has_nulls_first: true },
    ]
}

/// The first of `rows`, as the query limits them.
pub open spec fn first_by_names(rows: Rows, constants: Row) -> Answers {
    project_in_order(limit(sort(rows, by_names()), constants[33], constants[34]), four_columns())
}

/// The customers of one kind of sale that the plan reads: all of them.
pub open spec fn all_customers(tables: Seq<Rows>, table: int) -> Rows {
    project(tables[table], customer_columns())
}

/// What the plan returns.
pub open spec fn first_growing_customers(tables: Seq<Rows>, constants: Row) -> Answers {
    first_by_names(
        growing_customers(
            year_totals(all_customers(tables, 0), all_customers(tables, 3), tables, constants),
            constants,
        ),
        constants,
    )
}

} // verus!
