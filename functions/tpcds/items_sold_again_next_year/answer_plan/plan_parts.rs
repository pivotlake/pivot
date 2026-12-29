//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with. A step takes the rows of the steps before it, so that the same
//! names say what a plan returns that reads only some rows of a table.

use super::kit_join::{equal_columns, joined_columns};
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::order::{Answers, SortKey, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// One column compared with another.
pub open spec fn compare_columns(column: int, compare_type: CompareType, other: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type,
        right: Box::new(Expression::Column(other)),
    }
}

/// The whole numbers of 32 bits.
pub open spec fn whole_numbers() -> NumberType {
    NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int }
}

/// The sum of two constants of the query.
pub open spec fn add_constants(given: Row, first: int, second: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Constant(given[first])),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Constant(given[second])),
        result: whole_numbers(),
    }
}

/// The key of an item, its color, its price and the name of its product.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(17),
        Expression::Column(5),
        Expression::Column(21),
    ]
}

/// Whether the color of an item is the one that is asked for at `index`.
pub open spec fn has_color(given: Row, index: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(1)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(given[index])),
    }
}

/// A price or a bound for one, as a decimal with two digits after the point.
pub open spec fn as_price(input: Expression) -> Expression {
    Expression::Cast {
        input: Box::new(input),
        target: NumberType::Decimal { precision: 12, scale: 2 },
    }
}

/// The price of an item compared with a bound.
pub open spec fn compare_price(compare_type: CompareType, bound: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(as_price(Expression::Column(2))),
        compare_type,
        right: Box::new(as_price(bound)),
    }
}

/// Whether an item has one of the six colors, and a price in both of the ranges that begin at
/// or after the lowest price.
pub open spec fn is_wanted_item(given: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                has_color(given, 0),
                has_color(given, 1),
                has_color(given, 2),
                has_color(given, 3),
                has_color(given, 4),
                has_color(given, 5),
            ],
        ),
        Expression::And(
            seq![
                compare_price(CompareType::GreaterEqual, Expression::Constant(given[6])),
                compare_price(CompareType::LessEqual, add_constants(given, 6, 8)),
            ],
        ),
        Expression::And(
            seq![
                compare_price(CompareType::GreaterEqual, add_constants(given, 6, 9)),
                compare_price(CompareType::LessEqual, add_constants(given, 6, 10)),
            ],
        ),
    ]
}

/// The key of an item and the name of its product.
pub open spec fn key_and_name() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// The wanted items of the table `items`: the key and the name of the product of each.
pub open spec fn wanted_items(items: Rows, given: Row) -> Rows {
    project(filter(project(items, item_columns()), is_wanted_item(given)), key_and_name())
}

/// The item and the order of a catalog return, and the three amounts that were given back.
pub open spec fn catalog_return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(16),
        Expression::Column(23),
        Expression::Column(24),
        Expression::Column(25),
    ]
}

/// The item, the order and the list price of a catalog sale.
pub open spec fn catalog_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(15), Expression::Column(17), Expression::Column(25)]
}

/// Whether a return and a sale are of the same item of the same order.
pub open spec fn is_of_same_order() -> Seq<Expression> {
    seq![compare_columns(0, CompareType::Equal, 5), compare_columns(1, CompareType::Equal, 6)]
}

/// The three amounts of a return, and the item and the list price of its sale.
pub open spec fn amounts_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

/// The catalog sales that were returned, once for each return, with the amounts of the return.
pub open spec fn returned_lines(catalog_returns: Rows, sales: Rows) -> Rows {
    project(filter(product(catalog_returns, sales), is_of_same_order()), amounts_and_sale())
}

/// What a return gave back: the sum of its three amounts.
pub open spec fn refund_of_line() -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Arithmetic {
                left: Box::new(Expression::Column(0)),
                operator: ArithmeticOperator::Add,
                right: Box::new(Expression::Column(1)),
                result: NumberType::Decimal { precision: 8, scale: 2 },
            },
        ),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Column(2)),
        result: NumberType::Decimal { precision: 9, scale: 2 },
    }
}

/// The item of a returned sale.
pub open spec fn item_of_line() -> Seq<Expression> {
    seq![Expression::Column(3)]
}

/// The sum of the list prices and the sum of what the returns gave back.
pub open spec fn sums_of_lines() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: refund_of_line(), scale: 2 },
    ]
}

/// The two sums of each item over its returned catalog sales.
pub open spec fn sums_of_items(lines: Rows) -> Rows {
    aggregate(lines, item_of_line(), sums_of_lines())
}

/// Whether the list prices of an item come to more than what the function makes of the sum
/// that was given back.
pub open spec fn is_sold_for_more(function: PivotFunction) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Greater,
            right: Box::new(
                Expression::Call { function, arguments: seq![Expression::Column(2)] },
            ),
        },
    ]
}

/// The first column only.
pub open spec fn key_only() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The items whose sums pass the comparison.
pub open spec fn items_sold_for_more(sums: Rows, function: PivotFunction) -> Rows {
    project(filter(sums, is_sold_for_more(function)), key_only())
}

/// The items that the catalog sold for more than it gave back, from the returns and the sales
/// of the catalog.
pub open spec fn catalog_items(
    catalog_returns: Rows,
    sales: Rows,
    function: PivotFunction,
) -> Rows {
    items_sold_for_more(sums_of_items(returned_lines(catalog_returns, sales)), function)
}

/// Whether a wanted item is one of the catalog.
pub open spec fn is_catalog_item() -> Seq<Expression> {
    seq![compare_columns(0, CompareType::Equal, 2)]
}

/// The name of the product of a wanted item, and its key as the catalog has it.
pub open spec fn name_and_key() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2)]
}

/// The wanted items that the catalog sold for more than it gave back.
pub open spec fn followed_items(wanted: Rows, of_catalog: Rows) -> Rows {
    project(filter(product(wanted, of_catalog), is_catalog_item()), name_and_key())
}

/// The item and the ticket of a store return.
pub open spec fn store_return_columns() -> Seq<Expression> {
    seq![Expression::Column(2), Expression::Column(9)]
}

/// Whether a store return is of the item.
pub open spec fn is_return_of_item() -> Seq<Expression> {
    seq![compare_columns(1, CompareType::Equal, 2)]
}

/// The name and the key of an item, and the ticket of a return of it.
pub open spec fn item_and_ticket() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(3)]
}

/// The store returns of the followed items: each item with the ticket of every return of it.
pub open spec fn returned_items(followed: Rows, store_returns: Rows) -> Rows {
    project(filter(product(followed, store_returns), is_return_of_item()), item_and_ticket())
}

/// The store, the day, the customer, the two kinds of demographics, the address, the item, the
/// ticket, the promotion and the three amounts of a store sale.
pub open spec fn store_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(7),
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(2),
        Expression::Column(9),
        Expression::Column(8),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(19),
    ]
}

/// Whether a store sale is the one that was returned: it has the item and the ticket.
pub open spec fn is_returned_sale() -> Seq<Expression> {
    seq![compare_columns(6, CompareType::Equal, 13), compare_columns(7, CompareType::Equal, 14)]
}

/// A store sale without its item and its ticket, and after it the name and the key of the item.
pub open spec fn sale_and_item() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
    ]
}

/// The store sales of the followed items that were returned, once for each return.
pub open spec fn returned_sales(store_sales: Rows, returned: Rows) -> Rows {
    project(filter(product(store_sales, returned), is_returned_sale()), sale_and_item())
}

/// Each of `rows`, which have `width` columns, with every row of `table` that has in column
/// `keys.1`, of its `columns`, what the row has in column `keys.0`: the columns `kept.0` of the
/// row, and the columns `kept.1` of the row of the table.
pub open spec fn joined_with_table(
    rows: Rows,
    table: Rows,
    columns: Seq<usize>,
    keys: (usize, usize),
    width: int,
    kept: (Seq<usize>, Seq<usize>),
) -> Rows {
    project(
        filter(
            product(rows, project(table, read_columns(columns))),
            equal_columns(seq![keys.0], width, seq![keys.1]),
        ),
        joined_columns(kept.0, width, kept.1),
    )
}

/// Whether the demographics of the customer are the ones of the row, and have another marital
/// status than those of the sale.
pub open spec fn has_other_status() -> Seq<Expression> {
    seq![
        compare_columns(11, CompareType::Equal, 17),
        compare_columns(16, CompareType::NotEqual, 18),
    ]
}

/// A sale without the demographics of its customer and the marital status of its own, and after
/// it the two columns of the demographics of the customer.
pub open spec fn sale_and_other_status() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// The key and the marital status of demographics.
pub open spec fn status_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The sales whose customer has another marital status than the sale, each with the demographics
/// of the customer.
pub open spec fn sales_with_other_status(sales: Rows, demographics: Rows) -> Rows {
    project(
        filter(product(sales, project(demographics, status_columns())), has_other_status()),
        sale_and_other_status(),
    )
}

/// Each returned sale with the year it was sold in, the name and the zip code of its store, and
/// what its customer has.
pub open spec fn sales_with_customers(returned: Rows, tables: Seq<Rows>) -> Rows {
    let with_year = joined_with_table(
        returned,
        tables[5],
        seq![0usize, 6],
        (1, 0),
        12,
        (seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize]),
    );
    let with_store = joined_with_table(
        with_year,
        tables[6],
        seq![0usize, 5, 25],
        (0, 0),
        12,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize, 2]),
    );
    joined_with_table(
        with_store,
        tables[7],
        seq![0usize, 2, 3, 4, 6, 5],
        (0, 0),
        13,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], seq![1usize, 2, 3, 4, 5]),
    )
}

/// Each of these sales with the years of the first sale and the first shipment to its customer,
/// and the marital status of the sale.
pub open spec fn sales_with_status(with_customers: Rows, tables: Seq<Rows>) -> Rows {
    let with_first_sale = joined_with_table(
        with_customers,
        tables[8],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    let with_first_shipment = joined_with_table(
        with_first_sale,
        tables[9],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    joined_with_table(
        with_first_shipment,
        tables[10],
        seq![0usize, 2],
        (0, 0),
        17,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize]),
    )
}

/// Each sale whose customer has another marital status, if it has a promotion, with the income
/// bands of the sale and of its customer.
pub open spec fn sales_with_incomes(with_status: Rows, tables: Seq<Rows>) -> Rows {
    let with_statuses = sales_with_other_status(with_status, tables[11]);
    let with_promotion = joined_with_table(
        with_statuses,
        tables[12],
        seq![0usize],
        (2, 0),
        17,
        (seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], seq![0usize]),
    );
    let with_income = joined_with_table(
        with_promotion,
        tables[13],
        seq![0usize, 1],
        (0, 0),
        15,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize]),
    );
    joined_with_table(
        with_income,
        tables[14],
        seq![0usize, 1],
        (9, 0),
        14,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13], seq![1usize]),
    )
}

/// Each of these sales with the address of the sale and the address of its customer, if both
/// have an income band.
pub open spec fn detailed_sales(with_incomes: Rows, tables: Seq<Rows>) -> Rows {
    let with_address = joined_with_table(
        with_incomes,
        tables[15],
        seq![0usize, 2, 3, 6, 9],
        (0, 0),
        14,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize, 2, 3, 4]),
    );
    let with_addresses = joined_with_table(
        with_address,
        tables[16],
        seq![0usize, 2, 3, 6, 9],
        (8, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize, 2, 3, 4]),
    );
    let with_band = joined_with_table(
        with_addresses,
        tables[17],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19], seq![0usize]),
    );
    joined_with_table(
        with_band,
        tables[18],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18], seq![0usize]),
    )
}

/// What the sales are grouped by: the name and the key of the item, the name and the zip code of
/// the store, the two addresses, and the three years.
pub open spec fn sale_group() -> Seq<Expression> {
    seq![
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(5),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// How many sales a group has, and the sums of their three amounts.
pub open spec fn count_and_sums() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::CountStar,
        AggregateFunction::SumOfDecimals { argument: Expression::Column(0), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 },
    ]
}

/// A group without the years of the first sale and the first shipment.
pub open spec fn group_and_sums() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// Whether column `column` holds the first year, and whether it holds the year after it.
pub open spec fn list_year_tests(given: Row, column: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(column)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(given[7])),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(column)),
            compare_type: CompareType::Equal,
            right: Box::new(add_constants(given, 7, 11)),
        },
    ]
}

/// Whether column `column` holds the first year or the year after it.
pub open spec fn is_either_year_in(given: Row, column: int) -> Seq<Expression> {
    seq![Expression::Or(list_year_tests(given, column))]
}

/// Whether a group is of the first year or of the year after it.
pub open spec fn is_of_either_year(given: Row) -> Seq<Expression> {
    is_either_year_in(given, 12)
}

/// All seventeen columns of a group.
pub open spec fn all_group_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
    ]
}

/// The count and the sums of each group of sales.
pub open spec fn groups_of_sales(detailed: Rows) -> Rows {
    project(aggregate(detailed, sale_group(), count_and_sums()), group_and_sums())
}

/// The groups of the two years.
pub open spec fn yearly_sales(detailed: Rows, given: Row) -> Rows {
    project(
        project(filter(groups_of_sales(detailed), is_of_either_year(given)), all_group_columns()),
        all_group_columns(),
    )
}

/// Whether a group is of the first year.
pub open spec fn is_of_first_year(given: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(12)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(given[7])),
        },
    ]
}

/// Whether a group is of the year after the first.
pub open spec fn is_of_next_year(given: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(12)),
            compare_type: CompareType::Equal,
            right: Box::new(add_constants(given, 7, 12)),
        },
    ]
}

/// The item, the name and the zip code of the store, the year, the count and the sums of a group.
pub open spec fn store_item_and_sums() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
    ]
}

/// Whether a group of the next year is of the same item and the same store, and has at most as
/// many sales.
pub open spec fn is_sold_again() -> Seq<Expression> {
    seq![
        compare_columns(1, CompareType::Equal, 17),
        compare_columns(2, CompareType::Equal, 18),
        compare_columns(3, CompareType::Equal, 19),
        compare_columns(13, CompareType::GreaterEqual, 21),
    ]
}

/// A group of the first year without the key of its item, and the year, the count and the sums
/// of the group of the next year.
pub open spec fn both_years() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(20),
        Expression::Column(21),
        Expression::Column(22),
        Expression::Column(23),
        Expression::Column(24),
    ]
}

/// The same with the sums of the next year before its year and its count.
pub open spec fn answer_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(18),
        Expression::Column(19),
        Expression::Column(20),
        Expression::Column(16),
        Expression::Column(17),
    ]
}

/// The groups of the first year, each with the groups of the next year that it was sold again in.
pub open spec fn groups_sold_again(yearly: Rows, given: Row) -> Rows {
    project(
        project(
            filter(
                product(
                    filter(yearly, is_of_first_year(given)),
                    project(filter(yearly, is_of_next_year(given)), store_item_and_sums()),
                ),
                is_sold_again(),
            ),
            both_years(),
        ),
        answer_columns(),
    )
}

/// By the name of the product, the name of the store, the count of the next year, and the first
/// sum of each year.
pub open spec fn answer_order() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: false },
        SortKey {
            expression: Expression::Column(20),
            is_descending: false,
            has_nulls_first: false,
        },
        SortKey {
            expression: Expression::Column(13),
            is_descending: false,
            has_nulls_first: false,
        },
        SortKey {
            expression: Expression::Column(16),
            is_descending: false,
            has_nulls_first: false,
        },
    ]
}

/// All twenty-one columns of an answer.
pub open spec fn all_answer_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
        Expression::Column(19),
        Expression::Column(20),
    ]
}

/// The answers of the plan, from the groups of the two years.
pub open spec fn answers_in_order(yearly: Rows, given: Row) -> Answers {
    project_in_order(sort(groups_sold_again(yearly, given), answer_order()), all_answer_columns())
}

/// Each followed item with the ticket of every store return of it, from the tables.
pub open spec fn returned_items_of_tables(
    tables: Seq<Rows>,
    given: Row,
    function: PivotFunction,
) -> Rows {
    let wanted = wanted_items(tables[1], given);
    let of_catalog = catalog_items(
        project(tables[2], catalog_return_columns()),
        project(tables[3], catalog_sale_columns()),
        function,
    );
    returned_items(followed_items(wanted, of_catalog), project(tables[4], store_return_columns()))
}

/// Returned sales with all that they are grouped by.
pub open spec fn details_of_sales(sales: Rows, tables: Seq<Rows>) -> Rows {
    let with_customers = sales_with_customers(sales, tables);
    let with_status = sales_with_status(with_customers, tables);
    let with_incomes = sales_with_incomes(with_status, tables);
    detailed_sales(with_incomes, tables)
}

/// The sales with all that they are grouped by, from the tables. A proof that has to know the
/// steps reveals them.
#[verifier::opaque]
pub open spec fn detailed_sales_of_tables(
    tables: Seq<Rows>,
    given: Row,
    function: PivotFunction,
) -> Rows {
    details_of_sales(
        returned_sales(
            project(tables[0], store_sale_columns()),
            returned_items_of_tables(tables, given, function),
        ),
        tables,
    )
}

/// The groups of the two years, from the tables.
pub open spec fn yearly_sales_of_tables(
    tables: Seq<Rows>,
    given: Row,
    function: PivotFunction,
) -> Rows {
    yearly_sales(detailed_sales_of_tables(tables, given, function), given)
}

} // verus!
