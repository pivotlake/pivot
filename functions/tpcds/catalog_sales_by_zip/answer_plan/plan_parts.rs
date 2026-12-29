//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{mark_join, product};
use sql_semantics::sql::operator::{filter, list_rows, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// The key, the zip and the state of an address.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(9), Expression::Column(8)]
}

/// The three columns of an address, and what `function` makes of its zip.
pub open spec fn address_and_start_of_zip(function: PivotFunction) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Call { function, arguments: seq![Expression::Column(1)] },
    ]
}

/// The starts of the zips that the query lists, each as a row.
pub open spec fn listed_starts(constants: Row) -> Seq<Seq<Expression>> {
    seq![
        seq![Expression::Constant(constants[2])],
        seq![Expression::Constant(constants[3])],
        seq![Expression::Constant(constants[4])],
        seq![Expression::Constant(constants[5])],
        seq![Expression::Constant(constants[6])],
        seq![Expression::Constant(constants[7])],
        seq![Expression::Constant(constants[8])],
        seq![Expression::Constant(constants[9])],
        seq![Expression::Constant(constants[10])],
    ]
}

/// The nine starts of zips that the query lists.
pub open spec fn starts_of_query(constants: Row) -> Seq<Value> {
    seq![
        constants[2],
        constants[3],
        constants[4],
        constants[5],
        constants[6],
        constants[7],
        constants[8],
        constants[9],
        constants[10],
    ]
}

/// Whether the start of the zip of an address is the listed start that comes after its four
/// columns.
pub open spec fn is_listed_start() -> Expression {
    is_equal(3, Expression::Column(4))
}

/// The key, the zip and the state of an address, and the mark that says whether the start of
/// its zip is listed.
pub open spec fn address_and_mark() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
    ]
}

/// The addresses with the mark that says whether the start of the zip is listed. `with_starts`
/// have the key, the zip, the state and the start of the zip.
pub open spec fn addresses_with_marks(with_starts: Rows, constants: Row) -> Rows {
    project(
        mark_join(with_starts, list_rows(listed_starts(constants)), is_listed_start()),
        address_and_mark(),
    )
}

/// The addresses with their marks. `addresses` have the key, the zip and the state.
pub open spec fn marked_addresses(addresses: Rows, constants: Row, function: PivotFunction) -> Rows {
    addresses_with_marks(project(addresses, address_and_start_of_zip(function)), constants)
}

/// The key, the quarter and the year of a day.
pub open spec fn day_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(10), Expression::Column(6)]
}

/// Whether a day is in the quarter of the year that is asked for.
pub open spec fn is_in_quarter(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[0])),
        is_equal(2, Expression::Constant(constants[1])),
    ]
}

/// The key of a day.
pub open spec fn key_of_day() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the days of the quarter. `days` have the key, the quarter and the year.
pub open spec fn days_of_quarter(days: Rows, constants: Row) -> Rows {
    project(filter(days, is_in_quarter(constants)), key_of_day())
}

/// The customer, the price and the day of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![Expression::Column(3), Expression::Column(21), Expression::Column(0)]
}

/// Whether a day, which comes after the three columns of a sale, is the day of the sale.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(3))]
}

/// The customer and the price of a sale, and the key of the day after its three columns.
pub open spec fn sale_and_day() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(3)]
}

/// The sales on the days.
pub open spec fn sales_on_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_and_day())
}

/// The key and the address of a customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(4)]
}

/// Whether a sale, which comes after the two columns of a customer, is one to the customer.
pub open spec fn is_sale_to_customer() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The address of a customer, and the price of a sale after the two columns of the customer.
pub open spec fn address_and_price() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3)]
}

/// The sales to the customers: for each, the address of the customer and the price.
pub open spec fn sales_to_customers(customers: Rows, sales: Rows) -> Rows {
    project(filter(product(customers, sales), is_sale_to_customer()), address_and_price())
}

/// Whether a sale, which comes after the four columns of an address, is one to a customer at
/// the address.
pub open spec fn is_sale_to_address() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The zip, the state and the mark of an address, and the price of a sale after the four
/// columns of the address.
pub open spec fn zip_state_mark_and_price() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The sales to the addresses: for each, the zip, the state and the mark of the address, and
/// the price.
pub open spec fn sales_to_addresses(addresses: Rows, sales: Rows) -> Rows {
    project(filter(product(addresses, sales), is_sale_to_address()), zip_state_mark_and_price())
}

/// The zip of an address and the price of a sale after the four columns of the address.
pub open spec fn zip_and_price_of_pair() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(5)]
}

/// The zips and the prices of the sales to the addresses.
pub open spec fn prices_to_addresses(addresses: Rows, sales: Rows) -> Rows {
    project(filter(product(addresses, sales), is_sale_to_address()), zip_and_price_of_pair())
}

/// The rows that the joins of the plan read: the addresses with their marks, the customers,
/// the sales, and the keys of the days of the quarter.
pub struct JoinedRows {
    pub addresses: Rows,
    pub customers: Rows,
    pub sales: Rows,
    pub days: Rows,
}

impl JoinedRows {
    /// The sales on the days, each with the address of its customer.
    pub open spec fn sales_to_customers(self) -> Rows {
        sales_to_customers(self.customers, sales_on_days(self.sales, self.days))
    }

    /// The sales on the days, each with the zip, the state and the mark of the address of its
    /// customer.
    pub open spec fn sales_to_addresses(self) -> Rows {
        sales_to_addresses(self.addresses, self.sales_to_customers())
    }
}

/// The rows that the joins of the plan read of the tables.
pub open spec fn rows_of_plan(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> JoinedRows {
    JoinedRows {
        addresses: marked_addresses(
            project(tables[0], address_columns()),
            constants,
            functions[0],
        ),
        customers: project(tables[1], customer_columns()),
        sales: project(tables[2], sale_columns()),
        days: days_of_quarter(project(tables[3], day_columns()), constants),
    }
}

/// Whether the state in `column` is one of the three that the query lists.
pub open spec fn is_listed_state(column: int, constants: Row) -> Expression {
    Expression::Or(
        seq![
            is_equal(column, Expression::Constant(constants[12])),
            is_equal(column, Expression::Constant(constants[13])),
            is_equal(column, Expression::Constant(constants[14])),
        ],
    )
}

/// Whether the price in `column` is above the one that the query gives.
pub open spec fn is_high_price(column: int, constants: Row) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Greater,
        right: Box::new(Expression::Constant(constants[11])),
    }
}

/// Whether a sale to an address counts: the start of the zip is listed, the price is high, or
/// the state is listed.
pub open spec fn is_counted(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![Expression::Column(2), is_high_price(3, constants), is_listed_state(1, constants)],
        ),
    ]
}

/// The zip and the price of a sale to an address.
pub open spec fn zip_and_price() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// The zip.
pub open spec fn zip_only() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The sum of the prices, which have two digits after the point.
pub open spec fn sum_of_prices() -> AggregateFunction {
    AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 }
}

/// The zip and the sum of a group.
pub open spec fn zip_and_sum() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The sum of the prices of the counted sales for each zip.
pub open spec fn sums_by_zip(counted: Rows) -> Rows {
    project(
        aggregate(project(counted, zip_and_price()), zip_only(), seq![sum_of_prices()]),
        zip_and_sum(),
    )
}

/// The order of the answer: by zip, with those that have none first.
pub open spec fn by_zip() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
    ]
}

/// The first zips with their sums, as many as the query asks for.
pub open spec fn first_sums_by_zip(counted: Rows, constants: Row) -> Answers {
    limit(sort(sums_by_zip(counted), by_zip()), constants[15], constants[16])
}

/// The whole plan.
pub open spec fn first_sums_of_plan(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Answers {
    first_sums_by_zip(
        filter(
            rows_of_plan(tables, constants, functions).sales_to_addresses(),
            is_counted(constants),
        ),
        constants,
    )
}

} // verus!
