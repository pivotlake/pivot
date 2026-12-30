//! The parts of the plan, as pivot wrote them in the definition of the query, with names: the
//! details of the sales of each kind, the sums of the details that differ, and the brands that
//! sold less in the later of two years.

use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether two columns of a row have the same value.
pub open spec fn are_equal(left: int, right: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(left)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(right)),
    }
}

/// Whether a column of a row has the value of an expression.
pub open spec fn is_value_of(column: int, value: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(value),
    }
}

/// The whole numbers of 32 bits.
pub open spec fn int32_numbers() -> NumberType {
    NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int }
}

/// What is read of a sale in the catalog: its item, the key of its date, its order, its quantity and its price.
pub open spec fn catalog_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(15),
        Expression::Column(0),
        Expression::Column(17),
        Expression::Column(18),
        Expression::Column(23),
    ]
}

/// The same of a sale in a store.
pub open spec fn store_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(0),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(15),
    ]
}

/// The same of a sale on the web.
pub open spec fn web_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(3),
        Expression::Column(0),
        Expression::Column(17),
        Expression::Column(18),
        Expression::Column(23),
    ]
}

/// What is read of an item: its key, its category, and the ids of its brand, its class, its category and its manufacturer.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(12),
        Expression::Column(7),
        Expression::Column(9),
        Expression::Column(11),
        Expression::Column(13),
    ]
}

/// What is read of a date: its key and its year.
pub open spec fn date_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(6),
    ]
}

/// What is read of a return in the catalog: its order, its item, its quantity and its amount.
pub open spec fn catalog_return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(16),
        Expression::Column(2),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// The same of a return in a store.
pub open spec fn store_return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(9),
        Expression::Column(2),
        Expression::Column(10),
        Expression::Column(11),
    ]
}

/// The same of a return on the web.
pub open spec fn web_return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(13),
        Expression::Column(2),
        Expression::Column(14),
        Expression::Column(15),
    ]
}

/// Whether an item is in the category.
pub open spec fn is_in_category(category: Value) -> Seq<Expression> {
    seq![is_value_of(1, Expression::Constant(category))]
}

/// The key and the four ids of an item.
pub open spec fn key_and_ids() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The items of the category, each with its key and its four ids.
pub open spec fn items_in_category(items: Rows, category: Value) -> Rows {
    project(filter(items, is_in_category(category)), key_and_ids())
}

/// Whether a sale is of the item after it.
pub open spec fn is_sale_of_item() -> Seq<Expression> {
    seq![are_equal(0, 5)]
}

/// A sale, and the four ids of its item.
pub open spec fn sale_with_ids() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// The sales of items of the category, each with the four ids of its item.
pub open spec fn sales_of_items(sales: Rows, items: Rows, category: Value) -> Rows {
    project(
        filter(product(sales, items_in_category(items, category)), is_sale_of_item()),
        sale_with_ids(),
    )
}

/// Whether a sale was on the date after it.
pub open spec fn is_sold_on_date() -> Seq<Expression> {
    seq![are_equal(1, 9)]
}

/// The item, the order, the quantity and the price of a sale, the four ids of its item, and the year of its date.
pub open spec fn sale_with_year() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(10),
    ]
}

/// The sales of items of the category on a date, each with the ids of its item and its year.
pub open spec fn sales_with_years(sales: Rows, items: Rows, dates: Rows, category: Value) -> Rows {
    project(
        filter(product(sales_of_items(sales, items, category), dates), is_sold_on_date()),
        sale_with_year(),
    )
}

/// Whether the return after a sale has its order and its item.
pub open spec fn is_return_of_sale() -> Seq<Expression> {
    seq![are_equal(1, 9), are_equal(0, 10)]
}

/// The quantity and the price of a sale, the four ids of its item, its year, and the quantity and the amount of the return after it.
pub open spec fn sale_with_returned() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(11),
        Expression::Column(12),
    ]
}

/// A value less what was returned, which is `nothing` if there is no return or the return does
/// not say.
pub open spec fn less_returned(
    value: int,
    returned: int,
    nothing: Value,
    result: NumberType,
) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(value)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(
            Expression::Coalesce(seq![Expression::Column(returned), Expression::Constant(nothing)]),
        ),
        result,
    }
}

/// The year of a sale, the four ids of its item, and the quantity and the price that were not
/// returned.
pub open spec fn detail_columns(no_quantity: Value, no_amount: Value) -> Seq<Expression> {
    seq![
        Expression::Column(6),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        less_returned(0, 7, no_quantity, int32_numbers()),
        less_returned(1, 8, no_amount, NumberType::Decimal { precision: 8, scale: 2 }),
    ]
}

/// The details of the sales of one kind: for each sale of an item of the category on a date and
/// each of its returns, or once if it has none, the year, the ids, and what was not returned.
pub open spec fn details_of_kind(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    no_quantity: Value,
    no_amount: Value,
) -> Rows {
    project(
        project(
            left_join(
                sales_with_years(sales, items, dates, category),
                returns,
                is_return_of_sale(),
                4,
            ),
            sale_with_returned(),
        ),
        detail_columns(no_quantity, no_amount),
    )
}

/// The details of the sales of the three kinds.
pub open spec fn details_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    union_all(
        union_all(
            details_of_kind(
                project(tables[0], catalog_sale_columns()),
                project(tables[1], item_columns()),
                project(tables[2], date_columns()),
                project(tables[3], catalog_return_columns()),
                constants[0],
                constants[2],
                constants[3],
            ),
            details_of_kind(
                project(tables[4], store_sale_columns()),
                project(tables[5], item_columns()),
                project(tables[6], date_columns()),
                project(tables[7], store_return_columns()),
                constants[0],
                constants[4],
                constants[5],
            ),
        ),
        details_of_kind(
            project(tables[8], web_sale_columns()),
            project(tables[9], item_columns()),
            project(tables[10], date_columns()),
            project(tables[11], web_return_columns()),
            constants[0],
            constants[6],
            constants[7],
        ),
    )
}

/// All columns of a detail, and of the sums of a year and four ids.
pub open spec fn seven_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ]
}

/// The year and the four ids of a detail.
pub open spec fn year_and_ids() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The sum of the quantities and the sum of the amounts of some details.
pub open spec fn sums_of_details() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(Expression::Column(5)),
        AggregateFunction::SumOfDecimals { argument: Expression::Column(6), scale: 2 },
    ]
}

/// The details without those that are the same as another one.
pub open spec fn distinct_details(details: Rows) -> Rows {
    project(aggregate(details, seven_columns(), seq![]), seven_columns())
}

/// For each year and four ids, the sums over the details that differ.
pub open spec fn summed_details(details: Rows) -> Rows {
    project(
        aggregate(distinct_details(details), year_and_ids(), sums_of_details()),
        seven_columns(),
    )
}

/// The year that is `step` before `later`.
pub open spec fn year_before(later: Value, step: Value) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Constant(later)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Constant(step)),
        result: int32_numbers(),
    }
}

/// Whether sums are of the later year or of the one before it.
pub open spec fn is_in_years(later: Value, step: Value) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_value_of(0, Expression::Constant(later)),
                is_value_of(0, year_before(later, step)),
            ],
        ),
    ]
}

/// The sums of the two years.
pub open spec fn sums_of_years(details: Rows, later: Value, step: Value) -> Rows {
    project(filter(summed_details(details), is_in_years(later, step)), seven_columns())
}

pub open spec fn is_later_year(later: Value) -> Seq<Expression> {
    seq![is_value_of(0, Expression::Constant(later))]
}

pub open spec fn is_earlier_year(later: Value, step: Value) -> Seq<Expression> {
    seq![is_value_of(0, year_before(later, step))]
}

/// A sum of quantities as a float, by way of a decimal.
pub open spec fn count_as_float(column: int) -> Expression {
    Expression::Cast {
        input: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(column)),
                target: NumberType::Decimal { precision: 17, scale: 2 },
            },
        ),
        target: NumberType::Double,
    }
}

/// The quantity of the later year divided by that of the earlier one.
pub open spec fn ratio_of_counts() -> Expression {
    Expression::Arithmetic {
        left: Box::new(count_as_float(5)),
        operator: ArithmeticOperator::Divide,
        right: Box::new(count_as_float(12)),
        result: NumberType::Double,
    }
}

/// Whether the sums of the later year and those of the earlier one after them are for the same
/// four ids, and the ratio of the quantities is below `bound`.
pub open spec fn sells_less(bound: Value) -> Seq<Expression> {
    seq![
        are_equal(1, 8),
        are_equal(2, 9),
        are_equal(3, 10),
        are_equal(4, 11),
        Expression::Compare {
            left: Box::new(ratio_of_counts()),
            compare_type: CompareType::Less,
            right: Box::new(Expression::Constant(bound)),
        },
    ]
}

/// The sums of the later year, and the earlier year with its sums.
pub open spec fn both_years() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(12),
        Expression::Column(13),
    ]
}

/// The two years, the four ids, the two quantities, and how much the quantity and the amount
/// changed.
pub open spec fn compared_columns() -> Seq<Expression> {
    seq![
        Expression::Column(7),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(8),
        Expression::Column(5),
        Expression::Arithmetic {
            left: Box::new(Expression::Column(5)),
            operator: ArithmeticOperator::Subtract,
            right: Box::new(Expression::Column(8)),
            result: NumberType::HugeInteger,
        },
        Expression::Arithmetic {
            left: Box::new(Expression::Column(6)),
            operator: ArithmeticOperator::Subtract,
            right: Box::new(Expression::Column(9)),
            result: NumberType::Decimal { precision: 38, scale: 2 },
        },
    ]
}

/// What comes of the sums of the later year and those of the earlier one.
pub open spec fn compared_sums(later_sums: Rows, earlier_sums: Rows, bound: Value) -> Rows {
    project(
        project(filter(product(later_sums, earlier_sums), sells_less(bound)), both_years()),
        compared_columns(),
    )
}

/// The brands that sold less in the later year: the sums of the two years, compared.
pub open spec fn compared_years(sums: Rows, later: Value, step: Value, bound: Value) -> Rows {
    compared_sums(
        filter(sums, is_later_year(later)),
        filter(sums, is_earlier_year(later, step)),
        bound,
    )
}

/// The order of the answer: by the change of the quantity, and then by that of the amount.
pub open spec fn order_of_answer() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(8), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(9), is_descending: false, has_nulls_first: false },
    ]
}

/// All columns of the answer.
pub open spec fn ten_columns() -> Seq<Expression> {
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
    ]
}

/// The rows that are sorted for the answer.
pub open spec fn compared_rows(tables: Seq<Rows>, constants: Row) -> Rows {
    compared_years(
        sums_of_years(details_of_plan(tables, constants), constants[1], constants[8]),
        constants[1],
        constants[9],
        constants[10],
    )
}

/// What the plan makes of the rows that it sorts.
pub open spec fn answers_of(compared: Rows, constants: Row) -> Answers {
    project_in_order(
        limit(sort(compared, order_of_answer()), constants[11], constants[12]),
        ten_columns(),
    )
}

/// The plan is its parts.
pub proof fn plan_is_its_parts(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_of(
            compared_rows(tables, constants),
            constants,
        ),
{
}

} // verus!
