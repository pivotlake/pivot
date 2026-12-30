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
    /// The customer, the date and what was paid, of a sale.
    pub sale_columns: Seq<Expression>,
    /// The constant that is added to the first year for the second.
    pub step: int,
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
        sale_columns: seq![c(3), c(0), c(20)],
        step: 1,
        name: 2,
        wanted_name: 3,
        wanted: Expression::Or(
            seq![
                Expression::And(
                    seq![
                        is_equal(3, k(constants, 0)),
                        is_greater(4, k(constants, 4)),
                        is_equal(5, k(constants, 5)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(3, year_after(constants, 6)), is_equal(5, k(constants, 7))],
                ),
                Expression::And(
                    seq![
                        is_equal(3, k(constants, 0)),
                        is_greater(4, k(constants, 8)),
                        is_equal(5, k(constants, 9)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(3, year_after(constants, 10)), is_equal(5, k(constants, 11))],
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
        sale_columns: seq![c(4), c(0), c(29)],
        step: 12,
        name: 13,
        wanted_name: 14,
        wanted: Expression::Or(
            seq![
                Expression::And(
                    seq![is_equal(3, year_after(constants, 15)), is_equal(5, k(constants, 16))],
                ),
                Expression::And(
                    seq![
                        is_equal(3, k(constants, 0)),
                        is_greater(4, k(constants, 17)),
                        is_equal(5, k(constants, 18)),
                    ],
                ),
                Expression::And(
                    seq![is_equal(3, year_after(constants, 19)), is_equal(5, k(constants, 20))],
                ),
            ],
        ),
    }
}

/// The key, the id and the names of a customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(8), c(9)]
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![c(0), c(6)]
}

/// Whether a day is in the first year or in the second.
pub open spec fn is_in_two_years(constants: Row, kind: Kind) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![is_equal(1, k(constants, 0)), is_equal(1, year_after(constants, kind.step))],
        ),
    ]
}

/// The days of the two years.
pub open spec fn days_of_years(tables: Seq<Rows>, constants: Row, kind: Kind) -> Rows {
    filter(project(tables[kind.dates], key_and_year()), is_in_two_years(constants, kind))
}

/// Whether a sale, which has three columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(1, c(3))]
}

/// The customer and what was paid, of the sale, and the year of its day.
pub open spec fn customer_paid_and_year() -> Seq<Expression> {
    seq![c(0), c(2), c(4)]
}

/// The sales of the two years.
pub open spec fn sales_in_years(tables: Seq<Rows>, constants: Row, kind: Kind) -> Rows {
    project(
        filter(
            product(
                project(tables[kind.sales], kind.sale_columns),
                days_of_years(tables, constants, kind),
            ),
            is_day_of_sale(),
        ),
        customer_paid_and_year(),
    )
}

/// Whether a customer, who has four columns, is the one of the sale after it.
pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![is_equal(0, c(4))]
}

/// The id and the names of the customer, and what was paid and the year of the sale.
pub open spec fn names_paid_and_year() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(5), c(6)]
}

/// The sales of the two years to `customers`.
pub open spec fn sales_to(customers: Rows, tables: Seq<Rows>, constants: Row, kind: Kind) -> Rows {
    project(
        filter(product(customers, sales_in_years(tables, constants, kind)), is_customer_of_sale()),
        names_paid_and_year(),
    )
}

/// The id, the names and the year: what the sales are grouped by.
pub open spec fn names_and_year() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(4)]
}

/// The sum of what was paid.
pub open spec fn sum_of_paid() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: c(3), scale: 2 }]
}

/// The name of the kind, and then the five columns of a sum.
pub open spec fn kind_and_sum(constants: Row, kind: Kind) -> Seq<Expression> {
    seq![k(constants, kind.name), c(0), c(1), c(2), c(3), c(4)]
}

/// Whether a sum is of the kind that it is named after.
pub open spec fn has_wanted_name(constants: Row, kind: Kind) -> Seq<Expression> {
    seq![is_equal(0, k(constants, kind.wanted_name))]
}

/// The five columns of a sum, and then the name of its kind.
pub open spec fn sum_and_kind() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(4), c(5), c(0)]
}

/// All six columns of a year total.
pub open spec fn six_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5)]
}

/// What `customers` paid in each of the two years, for sales of one kind: the id, the names,
/// the year, the total and the name of the kind.
pub open spec fn year_totals_of(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    kind: Kind,
) -> Rows {
    project(
        filter(
            project(
                filter(
                    project(
                        aggregate(
                            sales_to(customers, tables, constants, kind),
                            names_and_year(),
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
        six_columns(),
    )
}

/// The year totals of both kinds.
pub open spec fn year_totals(
    store_customers: Rows,
    web_customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
) -> Rows {
    project(
        union_all(
            year_totals_of(store_customers, tables, constants, store_kind(constants)),
            year_totals_of(web_customers, tables, constants, web_kind(constants)),
        ),
        six_columns(),
    )
}

/// Whether a year total is of the second year and of the kind with the name in `name`.
pub open spec fn is_of_second_year(constants: Row, step: int, name: int) -> Seq<Expression> {
    seq![is_equal(3, year_after(constants, step)), is_equal(5, k(constants, name))]
}

/// Whether a year total is of the first year, more than the constant `least`, and of the kind
/// with the name in `name`.
pub open spec fn is_of_first_year(constants: Row, least: int, name: int) -> Seq<Expression> {
    seq![is_equal(3, k(constants, 0)), is_greater(4, k(constants, least)), is_equal(5, k(constants, name))]
}

/// The id, the names and the total.
pub open spec fn names_and_total() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(4)]
}

/// The id and the total.
pub open spec fn id_and_total() -> Seq<Expression> {
    seq![c(0), c(4)]
}

/// The store totals of the second year with those of the first.
pub open spec fn store_totals(totals: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(
                project(filter(totals, is_of_second_year(constants, 21, 22)), names_and_total()),
                project(filter(totals, is_of_first_year(constants, 23, 24)), id_and_total()),
            ),
            seq![is_equal(0, c(4))],
        ),
        seq![c(0), c(1), c(2), c(3), c(5)],
    )
}

/// The store totals with the web total of the first year.
pub open spec fn with_first_web_total(totals: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(
                store_totals(totals, constants),
                project(filter(totals, is_of_first_year(constants, 25, 26)), id_and_total()),
            ),
            seq![is_equal(0, c(5))],
        ),
        seq![c(0), c(1), c(2), c(3), c(4), c(6)],
    )
}

/// The second total for each of the first, as a float, or NULL if the first is not more than
/// the constant `least`.
pub open spec fn growth(constants: Row, first: int, least: int, second: int) -> Expression {
    Expression::Case {
        conditions: seq![is_greater(first, k(constants, least))],
        results: seq![
            Expression::Arithmetic {
                left: Box::new(
                    Expression::Cast { input: Box::new(c(second)), target: NumberType::Double },
                ),
                operator: ArithmeticOperator::Divide,
                right: Box::new(
                    Expression::Cast { input: Box::new(c(first)), target: NumberType::Double },
                ),
                result: NumberType::Double,
            },
        ],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

/// Whether the web total grew more than the store total.
pub open spec fn grew_more_on_web(constants: Row) -> Expression {
    Expression::Compare {
        left: Box::new(growth(constants, 5, 29, 7)),
        compare_type: CompareType::Greater,
        right: Box::new(growth(constants, 4, 30, 3)),
    }
}

/// Whether a row with all four totals has the second web total of its customer, and the web
/// total grew more.
pub open spec fn is_growing(constants: Row) -> Seq<Expression> {
    seq![is_equal(0, c(6)), grew_more_on_web(constants)]
}

/// The id and the names.
pub open spec fn three_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2)]
}

/// The customers whose web total grew more than their store total, by the year totals.
pub open spec fn growing_customers(totals: Rows, constants: Row) -> Rows {
    project(
        project(
            filter(
                product(
                    with_first_web_total(totals, constants),
                    project(filter(totals, is_of_second_year(constants, 27, 28)), id_and_total()),
                ),
                is_growing(constants),
            ),
            seq![c(0), c(1), c(2), c(6), c(7)],
        ),
        three_columns(),
    )
}

/// By id, with NULL first.
pub open spec fn by_id() -> Seq<SortKey> {
    seq![SortKey { expression: c(0), is_descending: false, has_nulls_first: true }]
}

/// The first of `rows` by id, as the query limits them.
pub open spec fn first_by_id(rows: Rows, constants: Row) -> Answers {
    project_in_order(limit(sort(rows, by_id()), constants[31], constants[32]), three_columns())
}

/// The customers of one kind of sale that the plan reads: all of them.
pub open spec fn all_customers(tables: Seq<Rows>, table: int) -> Rows {
    project(tables[table], customer_columns())
}

/// What the plan returns.
pub open spec fn first_growing_customers(tables: Seq<Rows>, constants: Row) -> Answers {
    first_by_id(
        growing_customers(
            year_totals(all_customers(tables, 0), all_customers(tables, 3), tables, constants),
            constants,
        ),
        constants,
    )
}

} // verus!
