//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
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

/// The key, the zip, the market, the name and the state of a store.
pub open spec fn store_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(25),
        Expression::Column(10),
        Expression::Column(5),
        Expression::Column(24),
    ]
}

/// Whether a store is in the market that is asked for.
pub open spec fn is_in_market(constants: Row) -> Seq<Expression> {
    seq![is_equal(2, Expression::Constant(constants[0]))]
}

/// The key, the zip, the name and the state of a store, which has its market between them.
pub open spec fn store_without_market() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The stores of the market.
pub open spec fn stores_of_market(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[1], store_columns()), is_in_market(constants)),
        store_without_market(),
    )
}

/// The ticket, the item, the customer, the store and the paid amount of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(9),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(7),
        Expression::Column(20),
    ]
}

/// Whether a sale, which comes after the four columns of a store, is one of the store.
pub open spec fn is_sale_of_store() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(7))]
}

/// The zip, the name and the state of a store, and the ticket, the item, the customer and the
/// paid amount of a sale after its four columns.
pub open spec fn store_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(8),
    ]
}

/// The sales of the stores.
pub open spec fn sales_of_stores(stores: Rows, sales: Rows) -> Rows {
    project(filter(product(stores, sales), is_sale_of_store()), store_and_sale())
}

/// The ticket and the item of a return.
pub open spec fn return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(9),
        Expression::Column(2),
    ]
}

/// Whether a return, which comes after the seven columns of a sale, is of the item and the
/// ticket of the sale.
pub open spec fn is_return_of_sale() -> Seq<Expression> {
    seq![is_equal(4, Expression::Column(8)), is_equal(3, Expression::Column(7))]
}

/// A sale of a store without its ticket, and the ticket and the item of a return after its
/// seven columns.
pub open spec fn sale_and_return() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The sales that were returned, once for each return.
pub open spec fn returned_sales(sales: Rows, returns: Rows) -> Rows {
    project(filter(product(sales, returns), is_return_of_sale()), sale_and_return())
}

/// The key, the color, the price, the manager, the units and the size of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(17),
        Expression::Column(5),
        Expression::Column(20),
        Expression::Column(18),
        Expression::Column(15),
    ]
}

/// Whether a returned sale, which comes after the six columns of an item, is of the item.
pub open spec fn is_sale_of_item() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(9))]
}

/// An item without its key, and the zip, the name and the state of the store, the customer
/// and the paid amount of a returned sale after its six columns.
pub open spec fn item_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(10),
        Expression::Column(11),
    ]
}

/// The returned sales with their items.
pub open spec fn sales_with_items(items: Rows, sales: Rows) -> Rows {
    project(filter(product(items, sales), is_sale_of_item()), item_and_sale())
}

/// The key, the address, the country of birth, the last name and the first name of a
/// customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(14),
        Expression::Column(9),
        Expression::Column(8),
    ]
}

/// Whether a customer, who comes after the ten columns of a sale, is the customer of the sale.
pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![is_equal(8, Expression::Column(10))]
}

/// A sale with its item, without its customer, and the address, the country of birth and the
/// names of a customer after its ten columns.
pub open spec fn sale_and_customer() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
    ]
}

/// The sales with their customers.
pub open spec fn sales_with_customers(sales: Rows, customers: Rows) -> Rows {
    project(filter(product(sales, customers), is_customer_of_sale()), sale_and_customer())
}

/// The key, the country, the zip and the state of an address.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(10),
        Expression::Column(9),
        Expression::Column(8),
    ]
}

/// Whether an address, which comes after the thirteen columns of a sale, has the zip of the
/// store and is the address of the customer, who was born in another country than what
/// `function` makes of the country of the address.
pub open spec fn is_home_near_store(function: PivotFunction) -> Seq<Expression> {
    seq![
        is_equal(5, Expression::Column(15)),
        is_equal(9, Expression::Column(13)),
        Expression::Compare {
            left: Box::new(Expression::Column(10)),
            compare_type: CompareType::NotEqual,
            right: Box::new(
                Expression::Call { function, arguments: seq![Expression::Column(14)] },
            ),
        },
    ]
}

/// Of a sale with its customer: the five columns of the item, the name and the state of the
/// store, the paid amount and the names of the customer. Then the state of an address, which
/// comes after its thirteen columns.
pub open spec fn sale_and_state() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(16),
    ]
}

/// The sales to customers who live where the store is, and were born in another country.
pub open spec fn sales_near_home(sales: Rows, addresses: Rows, function: PivotFunction) -> Rows {
    project(filter(product(sales, addresses), is_home_near_store(function)), sale_and_state())
}

/// The rows that the joins of the plan are made of.
pub struct JoinedRows {
    pub stores: Rows,
    pub sales: Rows,
    pub returns: Rows,
    pub items: Rows,
    pub customers: Rows,
    pub addresses: Rows,
}

impl JoinedRows {
    /// The sales of the stores that were returned, with their items.
    pub open spec fn returned_sales_with_items(self) -> Rows {
        sales_with_items(
            self.items,
            returned_sales(sales_of_stores(self.stores, self.sales), self.returns),
        )
    }

    /// The returned sales of the stores to customers who live where the store is, and were born
    /// in another country.
    pub open spec fn returned_sales_near_home(self, function: PivotFunction) -> Rows {
        sales_near_home(
            sales_with_customers(self.returned_sales_with_items(), self.customers),
            self.addresses,
            function,
        )
    }
}

/// The rows that the plan joins: the stores of the market, and all rows of the other tables.
pub open spec fn rows_of_plan(tables: Seq<Rows>, constants: Row) -> JoinedRows {
    JoinedRows {
        stores: stores_of_market(tables, constants),
        sales: project(tables[2], sale_columns()),
        returns: project(tables[3], return_columns()),
        items: project(tables[0], item_columns()),
        customers: project(tables[4], customer_columns()),
        addresses: project(tables[5], address_columns()),
    }
}

/// What the sales are grouped by: the names of the customer, the name of the store, the state
/// of the address, the state of the store and the five columns of the item.
pub open spec fn customer_store_and_item() -> Seq<Expression> {
    seq![
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(5),
        Expression::Column(10),
        Expression::Column(6),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The sum of the decimals of a column, which have two digits after the point.
pub open spec fn sum_of_amounts(column: int) -> AggregateFunction {
    AggregateFunction::SumOfDecimals { argument: Expression::Column(column), scale: 2 }
}

/// The names of the customer, the name of the store, the color and the sum of a group.
pub open spec fn names_color_and_sum() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(5),
        Expression::Column(10),
    ]
}

/// All five columns.
pub open spec fn all_five_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// What each customer paid in each store for the items with the same color, price, manager,
/// units and size: the names of the customer and the store, the color and the sum.
pub open spec fn spending(sales: Rows) -> Rows {
    project(
        project(
            aggregate(sales, customer_store_and_item(), seq![sum_of_amounts(7)]),
            names_color_and_sum(),
        ),
        all_five_columns(),
    )
}

/// Whether the color is the one that is asked for.
pub open spec fn has_color(constants: Row) -> Seq<Expression> {
    seq![is_equal(3, Expression::Constant(constants[1]))]
}

/// The names of the customer and the name of the store.
pub open spec fn names_only() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
    ]
}

/// The column as a float.
pub open spec fn float_of(column: int) -> Expression {
    Expression::Cast { input: Box::new(Expression::Column(column)), target: NumberType::Double }
}

/// The names, the sum, and the sum as a float.
pub open spec fn names_sum_and_float() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        float_of(3),
    ]
}

/// What each customer paid in each store for the items of the color, with the sum as a float
/// at the end.
pub open spec fn spending_on_color(spending: Rows, constants: Row) -> Rows {
    project(
        aggregate(filter(spending, has_color(constants)), names_only(), seq![sum_of_amounts(4)]),
        names_sum_and_float(),
    )
}

/// The sum of the sums, and how many sums there are.
pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![sum_of_amounts(4), AggregateFunction::Count(Expression::Column(4))]
}

/// The sum divided by the count, as floats.
pub open spec fn average_of_sums() -> Seq<Expression> {
    seq![
        Expression::Arithmetic {
            left: Box::new(float_of(0)),
            operator: ArithmeticOperator::Divide,
            right: Box::new(float_of(1)),
            result: NumberType::Double,
        },
    ]
}

/// The share of the average that a sum has to be above.
pub open spec fn share_of_average(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Arithmetic {
            left: Box::new(Expression::Constant(constants[2])),
            operator: ArithmeticOperator::Multiply,
            right: Box::new(Expression::Column(0)),
            result: NumberType::Double,
        },
    ]
}

/// One row with the bound: the share of the average of all sums, of all colors.
pub open spec fn bound_of_sums(spending: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(spending, seq![], sum_and_count()), average_of_sums()),
        share_of_average(constants),
    )
}

/// Whether the sum as a float, which is the last of five columns, is above the bound after it.
pub open spec fn is_above_bound() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(4)),
            compare_type: CompareType::Greater,
            right: Box::new(Expression::Column(5)),
        },
    ]
}

/// The names, the sum and the bound that the sum is above, which comes after the sum as a
/// float.
pub open spec fn names_sum_and_bound() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The names and the sum.
pub open spec fn names_and_sum() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// The customers and stores whose sum for the color is above the bound.
pub open spec fn big_spenders(spending: Rows, constants: Row) -> Rows {
    project(
        project(
            filter(
                product(
                    spending_on_color(spending, constants),
                    bound_of_sums(spending, constants),
                ),
                is_above_bound(),
            ),
            names_sum_and_bound(),
        ),
        names_and_sum(),
    )
}

/// By the last name, the first name and the name of the store, with NULL at the end.
pub open spec fn by_names() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: false },
    ]
}

/// The big spenders in the order of their names.
pub open spec fn big_spenders_in_order(spending: Rows, constants: Row) -> Answers {
    project_in_order(sort(big_spenders(spending, constants), by_names()), names_and_sum())
}

/// What the plan returns.
pub open spec fn sorted_big_spenders(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Answers {
    let spending = spending(
        rows_of_plan(tables, constants).returned_sales_near_home(functions[0]),
    );
    big_spenders_in_order(spending, constants)
}

} // verus!
