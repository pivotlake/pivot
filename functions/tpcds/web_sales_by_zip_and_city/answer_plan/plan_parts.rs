//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{mark_join, product, semi_join};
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

/// The key, the zip and the city of an address.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(9), Expression::Column(6)]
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

/// Whether the start of the zip of an address is the listed start that comes after its four
/// columns.
pub open spec fn is_listed_start() -> Expression {
    is_equal(3, Expression::Column(4))
}

/// The key, the zip and the city of an address, and the mark that says whether the start of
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
/// have the key, the zip, the city and the start of the zip.
pub open spec fn addresses_with_marks(with_starts: Rows, constants: Row) -> Rows {
    project(
        mark_join(with_starts, list_rows(listed_starts(constants)), is_listed_start()),
        address_and_mark(),
    )
}

/// The addresses with their marks. `addresses` have the key, the zip and the city.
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

/// The first column only.
pub open spec fn first_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the days of the quarter. `days` have the key, the quarter and the year.
pub open spec fn days_of_quarter(days: Rows, constants: Row) -> Rows {
    project(filter(days, is_in_quarter(constants)), first_column())
}

/// The customer, the item, the day and the price of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(4),
        Expression::Column(3),
        Expression::Column(0),
        Expression::Column(21),
    ]
}

/// Whether a day, which comes after the four columns of a sale, is the day of the sale.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(4))]
}

/// The customer, the item and the price of a sale, and the key of the day after its four
/// columns.
pub open spec fn sale_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The sales on the days.
pub open spec fn sales_on_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_and_day())
}

/// The key and the address of a customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(4)]
}

/// Whether a customer, who comes after the four columns of a sale, is the customer of the sale.
pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The item and the price of a sale, and the address of the customer after its four columns.
pub open spec fn sale_and_address() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(5)]
}

/// The sales with the addresses of their customers.
pub open spec fn sales_with_customers(sales: Rows, customers: Rows) -> Rows {
    project(filter(product(sales, customers), is_customer_of_sale()), sale_and_address())
}

/// Whether a sale, which comes after the four columns of an address, is one to a customer at
/// the address.
pub open spec fn is_sale_to_address() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(6))]
}

/// The zip, the city and the mark of an address, and the item and the price of a sale after
/// the four columns of the address.
pub open spec fn address_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The sales to the addresses: the zip, the city and the mark of the address, the item and the
/// price.
pub open spec fn sales_to_addresses(addresses: Rows, sales: Rows) -> Rows {
    project(filter(product(addresses, sales), is_sale_to_address()), address_and_sale())
}

/// The key and the id of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The ten keys of items that the query lists.
pub open spec fn keys_of_query(constants: Row) -> Seq<Value> {
    seq![
        constants[11],
        constants[12],
        constants[13],
        constants[14],
        constants[15],
        constants[16],
        constants[17],
        constants[18],
        constants[19],
        constants[20],
    ]
}

/// The keys of items that the query lists, each as a row.
pub open spec fn listed_keys(constants: Row) -> Seq<Seq<Expression>> {
    seq![
        seq![Expression::Constant(constants[11])],
        seq![Expression::Constant(constants[12])],
        seq![Expression::Constant(constants[13])],
        seq![Expression::Constant(constants[14])],
        seq![Expression::Constant(constants[15])],
        seq![Expression::Constant(constants[16])],
        seq![Expression::Constant(constants[17])],
        seq![Expression::Constant(constants[18])],
        seq![Expression::Constant(constants[19])],
        seq![Expression::Constant(constants[20])],
    ]
}

/// Whether a listed key, which comes after the two columns of an item, is the key of the item.
pub open spec fn is_key_of_item() -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(2)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(0)),
    }
}

/// The second column only.
pub open spec fn second_column() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// The items with a listed key. `items` have the key and the id.
pub open spec fn items_with_listed_keys(items: Rows, constants: Row) -> Rows {
    semi_join(
        items,
        project(list_rows(listed_keys(constants)), first_column()),
        seq![is_key_of_item()],
    )
}

/// The ids of the items with a listed key.
pub open spec fn listed_ids(items: Rows, constants: Row) -> Rows {
    project(
        project(
            project(items_with_listed_keys(items, constants), second_column()),
            first_column(),
        ),
        first_column(),
    )
}

/// Whether an id, which comes after the two columns of an item, is the id of the item.
pub open spec fn is_id_of_item() -> Expression {
    is_equal(1, Expression::Column(2))
}

/// The key of an item, and the mark that comes after its two columns.
pub open spec fn key_and_mark() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The keys of the items, each with the mark that says whether the id of the item is one of
/// `ids`.
pub open spec fn marked_items(items: Rows, ids: Rows) -> Rows {
    project(mark_join(items, ids, is_id_of_item()), key_and_mark())
}

/// Whether an item, which comes after the five columns of a sale to an address, is the item of
/// the sale.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(3, Expression::Column(5))]
}

/// The zip, the city, the mark of the address and the price of a sale, and the mark of the
/// item after its five columns.
pub open spec fn sale_and_item_mark() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(6),
    ]
}

/// The sales with the marks of their items.
pub open spec fn sales_with_items(sales: Rows, items: Rows) -> Rows {
    project(filter(product(sales, items), is_item_of_sale()), sale_and_item_mark())
}

/// The zip, the city and the price of a sale to an address, which has five columns.
pub open spec fn zip_city_and_price_of_sale() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(4)]
}

/// The zip, the city and the price of each sale to an address whose item has one of `keys`,
/// once for each of them that has the key.
pub open spec fn sales_with_item_keys(sales: Rows, keys: Rows) -> Rows {
    project(filter(product(sales, keys), is_item_of_sale()), zip_city_and_price_of_sale())
}

/// The rows that the joins of the plan read: the addresses with their marks, the sales, the
/// keys of the days of the quarter, the customers, and the items with their marks.
pub struct JoinedRows {
    pub addresses: Rows,
    pub sales: Rows,
    pub days: Rows,
    pub customers: Rows,
    pub items: Rows,
}

impl JoinedRows {
    /// The sales on the days, each with the address of its customer.
    pub open spec fn sales_with_customers(self) -> Rows {
        sales_with_customers(sales_on_days(self.sales, self.days), self.customers)
    }

    /// The sales on the days, each with the zip, the city and the mark of the address of its
    /// customer.
    pub open spec fn sales_to_addresses(self) -> Rows {
        sales_to_addresses(self.addresses, self.sales_with_customers())
    }

    /// These sales with the marks of their items.
    pub open spec fn sales_with_items(self) -> Rows {
        sales_with_items(self.sales_to_addresses(), self.items)
    }
}

/// The ids that the items are marked with: those of the items with a listed key.
pub open spec fn ids_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    listed_ids(project(tables[5], item_columns()), constants)
}

/// The rows that the joins of the plan read of the tables.
pub open spec fn rows_of_plan(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> JoinedRows {
    JoinedRows {
        addresses: marked_addresses(
            project(tables[0], address_columns()),
            constants,
            functions[0],
        ),
        sales: project(tables[1], sale_columns()),
        days: days_of_quarter(project(tables[2], day_columns()), constants),
        customers: project(tables[3], customer_columns()),
        items: marked_items(project(tables[4], item_columns()), ids_of_plan(tables, constants)),
    }
}

/// Whether a sale counts: the mark of its address or the mark of its item is true.
pub open spec fn is_counted() -> Seq<Expression> {
    seq![Expression::Or(seq![Expression::Column(2), Expression::Column(4)])]
}

/// The zip, the city and the price of a sale.
pub open spec fn zip_city_and_price() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(3)]
}

/// The zip and the city.
pub open spec fn zip_and_city() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The sum of the prices, which have two digits after the point.
pub open spec fn sum_of_prices() -> AggregateFunction {
    AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }
}

/// The zip, the city and the sum of a group.
pub open spec fn all_three_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// The sum of the prices for each zip and city. `prices` have the zip, the city and the price
/// of each counted sale.
pub open spec fn sums_by_zip_and_city(prices: Rows) -> Rows {
    project(aggregate(prices, zip_and_city(), seq![sum_of_prices()]), all_three_columns())
}

/// The order of the answer: by zip and then by city, with those that have none last.
pub open spec fn by_zip_and_city() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: false },
    ]
}

/// The first zips and cities with their sums, as many as the query asks for.
pub open spec fn first_sums(prices: Rows, constants: Row) -> Answers {
    limit(sort(sums_by_zip_and_city(prices), by_zip_and_city()), constants[21], constants[22])
}

/// The zip, the city and the price of each counted sale of the plan.
pub open spec fn prices_of_plan(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Rows {
    project(
        filter(rows_of_plan(tables, constants, functions).sales_with_items(), is_counted()),
        zip_city_and_price(),
    )
}

/// The whole plan.
pub open spec fn first_sums_of_plan(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Answers {
    first_sums(prices_of_plan(tables, constants, functions), constants)
}

} // verus!
