//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// The value of a column.
pub open spec fn c(column: int) -> Expression {
    Expression::Column(column)
}

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// The key and the description of a reason.
pub open spec fn key_and_description() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// Whether a reason has the description that is asked for.
pub open spec fn has_description(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[0]))]
}

pub open spec fn key_only() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the reasons with the description.
pub open spec fn reasons_asked_for(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[2], key_and_description()), has_description(constants)),
        key_only(),
    )
}

/// The item, the ticket, the reason and the returned quantity of a return.
pub open spec fn return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(9),
        Expression::Column(8),
        Expression::Column(10),
    ]
}

/// Whether a return, which has four columns, has the reason after it.
pub open spec fn has_reason() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(4))]
}

/// The item, the ticket and the returned quantity of a return, and the key of its reason.
pub open spec fn return_and_reason() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The returns for a reason with the description.
pub open spec fn wanted_returns(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(project(tables[1], return_columns()), reasons_asked_for(tables, constants)),
            has_reason(),
        ),
        return_and_reason(),
    )
}

/// The item, the ticket, the customer, the quantity and the price of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(9),
        Expression::Column(3),
        Expression::Column(10),
        Expression::Column(13),
    ]
}

/// Whether a sale, which has five columns, is of the item and the ticket of the return after
/// it.
pub open spec fn is_returned_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(5)), is_equal(1, Expression::Column(6))]
}

/// The customer, the quantity and the price of a sale, and the quantity that was returned.
pub open spec fn customer_and_quantities() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(7),
    ]
}

/// The sales with a wanted return, once for each such return.
pub open spec fn returned_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(project(tables[0], sale_columns()), wanted_returns(tables, constants)),
            is_returned_sale(),
        ),
        customer_and_quantities(),
    )
}

/// The quantity in the column, as a decimal without digits after the point.
pub open spec fn quantity_as_decimal(quantity: Expression) -> Expression {
    Expression::Cast {
        input: Box::new(quantity),
        target: NumberType::Decimal { precision: 17, scale: 0 },
    }
}

/// What a quantity costs at the price of the sale.
pub open spec fn price_of_quantity(quantity: Expression) -> Expression {
    Expression::Arithmetic {
        left: Box::new(quantity_as_decimal(quantity)),
        operator: ArithmeticOperator::Multiply,
        right: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(2)),
                target: NumberType::Decimal { precision: 17, scale: 2 },
            },
        ),
        result: NumberType::Decimal { precision: 17, scale: 2 },
    }
}

/// The quantity that was sold and not returned.
pub open spec fn quantity_kept() -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(1)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Column(3)),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// The customer, and what the sale comes to after the return: the price of what was not
/// returned, or of everything if the returned quantity is not known.
pub open spec fn customer_and_sales() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Case {
            conditions: seq![
                Expression::Not(Box::new(Expression::IsNull(Box::new(Expression::Column(3))))),
            ],
            results: seq![price_of_quantity(quantity_kept())],
            otherwise: Box::new(price_of_quantity(Expression::Column(1))),
        },
    ]
}

/// What each returned sale comes to, with its customer.
pub open spec fn sales_after_returns(tables: Seq<Rows>, constants: Row) -> Rows {
    project(returned_sales(tables, constants), customer_and_sales())
}

pub open spec fn sum_of_sales() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 }]
}

/// The customer and the sum.
pub open spec fn customer_and_sum() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The sum of the returned sales of each customer.
pub open spec fn sums_of_customers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(sales_after_returns(tables, constants), key_only(), sum_of_sales()),
        customer_and_sum(),
    )
}

/// `ORDER BY sumsales NULLS FIRST, ss_customer_sk NULLS FIRST`
pub open spec fn by_sum_and_customer() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
    ]
}

/// The customers with the smallest sums.
pub open spec fn smallest_sums(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(
        sort(sums_of_customers(tables, constants), by_sum_and_customer()),
        constants[1],
        constants[2],
    )
}

} // verus!
