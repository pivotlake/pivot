//! The customers that the plan returns: those whose sales on the web grew more from the first year
//! to the second than their sales in stores. This has what depends on the kinds of sale and on
//! the conditions of the query.

use super::conditions::{
    column_is_compared_with_constant, equals, exceeds, exceeds_value, is_condition, is_true, operands_are_evaluated,
    or_of_conditions, year_after, year_after_is_the_following,
};
use super::customer_codes::is_code_of;
use super::keyed_rows::{
    Family, filter_one_family, optional_rows, project_optional_rows, rows_of_families,
};
use super::year_rows::{
    all_seven_columns, first_year_conditions_are, has_same_code, has_year_row, in_first_year,
    in_second_year, is_total, is_year_row, join_on_code_and_read, rows_of_type,
    rows_of_type_by_key, second_year_conditions_are, seven_columns_are_the_row, starts_with_code,
    year_row_of,
};
use super::totals_by_year::{
    are_customers, are_sales, customer_is_alone, customer_of, has_customer, has_year_total,
    key_count, sales_of, total_of, year_totals,
};
use sql_semantics::facts::joined_rows::join;
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, choose_case, compare, evaluate, evaluate_operands,
    or,
};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, cast};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::join::product;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The customers and the sales of each kind. The sales are those of the two years.
pub struct Sources {
    pub store_customers: Rows,
    pub store_sales: Rows,
    pub web_customers: Rows,
    pub web_sales: Rows,
}

/// Whether the value is an amount of money to compare a total with.
pub open spec fn is_floor(value: Value) -> bool {
    value matches Value::Decimal { scale, .. } && scale == 2
}

/// Whether the value is what a total is multiplied by before it is divided.
pub open spec fn is_factor(value: Value) -> bool {
    value matches Value::Decimal { scale, .. } && scale == 4
}

/// What pivot says about the constants of the plan, without the last two.
pub open spec fn are_plan_constants(constants: Row) -> bool {
    &&& constants.len() == 35
    &&& constants[0] == Value::Null || constants[0] is Integer
    &&& constants[0] matches Value::Integer(year) ==> i32::MIN <= year <= i32::MAX
    &&& constants[5] is Integer && constants[9] is Integer && constants[13] is Integer
    &&& constants[17] is Integer && constants[19] is Integer && constants[25] is Integer
    &&& is_factor(constants[28]) && is_factor(constants[31])
    &&& constants[29] is Float && constants[32] is Float
    &&& constants[1] is Text && constants[2] is Text && constants[4] is Text
    &&& constants[6] is Text && constants[8] is Text && constants[10] is Text
    &&& constants[11] is Text && constants[12] is Text && constants[14] is Text
    &&& constants[16] is Text && constants[18] is Text && constants[20] is Text
    &&& constants[22] is Text && constants[24] is Text && constants[26] is Text
    &&& is_floor(constants[3]) && is_floor(constants[7]) && is_floor(constants[15])
    &&& is_floor(constants[21]) && is_floor(constants[23]) && is_floor(constants[27])
    &&& is_floor(constants[30])
}

/// Whether the constants are as the query writes them, where the plan has to have them so: the
/// second year is the one after the first, the rows of each kind of sale are kept for their
/// kind, the four totals that are compared are two of each kind, and the two kinds differ.
pub open spec fn constants_fit(constants: Row) -> bool {
    &&& steps_fit(constants)
    &&& kinds_fit(constants)
}

/// Whether the plan adds one to the first year wherever it adds to it.
pub open spec fn steps_fit(constants: Row) -> bool {
    let one = Value::Integer(1);
    &&& constants[5] == one && constants[9] == one && constants[13] == one
    &&& constants[17] == one && constants[19] == one && constants[25] == one
}

/// Whether the kinds of sale are where the query has them.
pub open spec fn kinds_fit(constants: Row) -> bool {
    let (store, web) = (constants[1], constants[11]);
    &&& constants[2] == store && constants[20] == store && constants[22] == store
    &&& constants[12] == web && constants[24] == web && constants[26] == web
    &&& store != web
}

pub open spec fn second_year(constants: Row) -> Value {
    year_after(constants[0], Value::Integer(1))
}

pub open spec fn are_sources(sources: Sources, constants: Row) -> bool {
    &&& are_plan_constants(constants)
    &&& constants_fit(constants)
    &&& are_customers(sources.store_customers)
    &&& are_customers(sources.web_customers)
    &&& are_sales(sources.store_sales, constants[0], second_year(constants))
    &&& are_sales(sources.web_sales, constants[0], second_year(constants))
}

/// Which rows of the sales in stores the plan needs.
pub open spec fn store_needed(constants: Row) -> Expression {
    Expression::Or(
        seq![
            Expression::And(in_first_year(constants[0], constants[3], constants[4])),
            Expression::And(in_second_year(constants[0], constants[5], constants[6])),
            Expression::And(in_first_year(constants[0], constants[7], constants[8])),
            Expression::And(in_second_year(constants[0], constants[9], constants[10])),
        ],
    )
}

/// Which rows of the sales on the web the plan needs.
pub open spec fn web_needed(constants: Row) -> Expression {
    Expression::Or(
        seq![
            Expression::And(in_second_year(constants[0], constants[13], constants[14])),
            Expression::And(in_first_year(constants[0], constants[15], constants[16])),
            Expression::And(in_second_year(constants[0], constants[17], constants[18])),
        ],
    )
}

/// The rows of both kinds of sale: for each customer and year, the code, the names and the flag,
/// the year, the total and the kind.
pub open spec fn year_rows(sources: Sources, constants: Row) -> Rows {
    project(project(year_rows_of_kinds(sources, constants), all_seven_columns()), all_seven_columns())
}

/// The same rows before the plan reads all of their columns twice.
pub open spec fn year_rows_of_kinds(sources: Sources, constants: Row) -> Rows {
        union_all(
            rows_of_type(
                year_totals(sources.store_customers, sources.store_sales),
                constants[1],
                constants[2],
                store_needed(constants),
            ),
            rows_of_type(
                year_totals(sources.web_customers, sources.web_sales),
                constants[11],
                constants[12],
                web_needed(constants),
            ),
        )
}

/// Whether the plan keeps a total of the first year in stores: one of the two conditions on
/// that year is for sales in stores, and the total is above its floor.
pub open spec fn is_store_total_needed(constants: Row) -> spec_fn(Value) -> bool {
    |total: Value|
        (constants[4] == constants[1] && exceeds_value(total, constants[3])) || (constants[8]
            == constants[1] && exceeds_value(total, constants[7]))
}

/// Whether the plan keeps the totals of the second year in stores: one of the two conditions on
/// that year is for sales in stores.
pub open spec fn is_later_store_total_needed(constants: Row) -> spec_fn(Value) -> bool {
    |total: Value| constants[6] == constants[1] || constants[10] == constants[1]
}

/// Whether the plan keeps a total of the first year on the web.
pub open spec fn is_web_total_needed(constants: Row) -> spec_fn(Value) -> bool {
    |total: Value| constants[16] == constants[11] && exceeds_value(total, constants[15])
}

/// Whether the plan keeps the totals of the second year on the web.
pub open spec fn is_later_web_total_needed(constants: Row) -> spec_fn(Value) -> bool {
    |total: Value| constants[14] == constants[11] || constants[18] == constants[11]
}

/// The rows of the first year in stores.
pub open spec fn store_first(sources: Sources, constants: Row) -> Family {
    Family {
        is_present: has_year_row(
            sources.store_customers,
            sources.store_sales,
            constants[0],
            is_store_total_needed(constants),
        ),
        row_of: year_row_of(
            sources.store_customers,
            sources.store_sales,
            constants[0],
            constants[1],
        ),
    }
}

/// The rows of the second year in stores.
pub open spec fn store_second(sources: Sources, constants: Row) -> Family {
    Family {
        is_present: has_year_row(
            sources.store_customers,
            sources.store_sales,
            second_year(constants),
            is_later_store_total_needed(constants),
        ),
        row_of: year_row_of(
            sources.store_customers,
            sources.store_sales,
            second_year(constants),
            constants[1],
        ),
    }
}

/// The rows of the first year on the web.
pub open spec fn web_first(sources: Sources, constants: Row) -> Family {
    Family {
        is_present: has_year_row(
            sources.web_customers,
            sources.web_sales,
            constants[0],
            is_web_total_needed(constants),
        ),
        row_of: year_row_of(sources.web_customers, sources.web_sales, constants[0], constants[11]),
    }
}

/// The rows of the second year on the web.
pub open spec fn web_second(sources: Sources, constants: Row) -> Family {
    Family {
        is_present: has_year_row(
            sources.web_customers,
            sources.web_sales,
            second_year(constants),
            is_later_web_total_needed(constants),
        ),
        row_of: year_row_of(
            sources.web_customers,
            sources.web_sales,
            second_year(constants),
            constants[11],
        ),
    }
}

pub open spec fn families_of(sources: Sources, constants: Row) -> Seq<Family> {
    seq![
        store_first(sources, constants),
        store_second(sources, constants),
        web_first(sources, constants),
        web_second(sources, constants),
    ]
}

/// If there is a sale, then the two years are known, and they are not the same.
pub proof fn sales_have_years(sales: Rows, constants: Row, key: int, year: Value)
    requires
        are_plan_constants(constants),
        are_sales(sales, constants[0], second_year(constants)),
        sales_of(sales, key, year).len() > 0,
    ensures
        constants[0] is Integer,
        second_year(constants) is Integer,
        constants[0] != second_year(constants),
        year is Integer,
{
    let found = sales_of(sales, key, year);
    let sale = found.choose();
    assert(found.count(sale) > 0);
    assert(sales.count(sale) > 0);
    assert(constants[0] is Integer);
    let first = constants[0]->Integer_0;
    year_after_is_the_following(first as i32);
}

/// The second year is an integer if the first one is, and otherwise NULL like it.
pub proof fn second_year_is_a_year_or_null(constants: Row)
    requires
        are_plan_constants(constants),
    ensures
        constants[0] is Integer ==> second_year(constants) is Integer,
        constants[0] == Value::Null ==> second_year(constants) == Value::Null,
{
}

/// What the conditions on the sales in stores are for a row of them.
pub proof fn store_needed_is(row: Row, constants: Row)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        is_year_row(row),
        row[6] == constants[1],
    ensures
        passes_all(seq![store_needed(constants)], row) == ((constants[0] is Integer && row[4]
            == constants[0] && is_store_total_needed(constants)(row[5])) || (second_year(
            constants,
        ) is Integer && row[4] == second_year(constants) && is_later_store_total_needed(constants)(
            row[5],
        ))),
{
    let operands = seq![
        Expression::And(in_first_year(constants[0], constants[3], constants[4])),
        Expression::And(in_second_year(constants[0], constants[5], constants[6])),
        Expression::And(in_first_year(constants[0], constants[7], constants[8])),
        Expression::And(in_second_year(constants[0], constants[9], constants[10])),
    ];
    let values = evaluate_operands(operands, row);
    operands_are_evaluated(operands, row);
    second_year_is_a_year_or_null(constants);
    first_year_conditions_are(row, constants[0], constants[3], constants[4]);
    second_year_conditions_are(row, constants[0], constants[5], constants[6]);
    first_year_conditions_are(row, constants[0], constants[7], constants[8]);
    second_year_conditions_are(row, constants[0], constants[9], constants[10]);
    assert(values[0] == evaluate(operands[0], row));
    assert(values[1] == evaluate(operands[1], row));
    assert(values[2] == evaluate(operands[2], row));
    assert(values[3] == evaluate(operands[3], row));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2 || i == 3);
        }
    }
    or_of_conditions(values);
    let holds = (constants[0] is Integer && row[4] == constants[0] && is_store_total_needed(
        constants,
    )(row[5])) || (second_year(constants) is Integer && row[4] == second_year(constants)
        && is_later_store_total_needed(constants)(row[5]));
    assert(seq![store_needed(constants)][0] == store_needed(constants));
    assert(passes_all(seq![store_needed(constants)], row) == is_true(or(values)));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]) || is_true(values[3]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2 || i == 3);
    }
}

/// What the conditions on the sales on the web are for a row of them.
pub proof fn web_needed_is(row: Row, constants: Row)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        is_year_row(row),
        row[6] == constants[11],
    ensures
        passes_all(seq![web_needed(constants)], row) == ((constants[0] is Integer && row[4]
            == constants[0] && is_web_total_needed(constants)(row[5])) || (second_year(
            constants,
        ) is Integer && row[4] == second_year(constants) && is_later_web_total_needed(constants)(
            row[5],
        ))),
{
    let operands = seq![
        Expression::And(in_second_year(constants[0], constants[13], constants[14])),
        Expression::And(in_first_year(constants[0], constants[15], constants[16])),
        Expression::And(in_second_year(constants[0], constants[17], constants[18])),
    ];
    let values = evaluate_operands(operands, row);
    operands_are_evaluated(operands, row);
    second_year_is_a_year_or_null(constants);
    second_year_conditions_are(row, constants[0], constants[13], constants[14]);
    first_year_conditions_are(row, constants[0], constants[15], constants[16]);
    second_year_conditions_are(row, constants[0], constants[17], constants[18]);
    assert(values[0] == evaluate(operands[0], row));
    assert(values[1] == evaluate(operands[1], row));
    assert(values[2] == evaluate(operands[2], row));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
    or_of_conditions(values);
    let holds = (constants[0] is Integer && row[4] == constants[0] && is_web_total_needed(
        constants,
    )(row[5])) || (second_year(constants) is Integer && row[4] == second_year(constants)
        && is_later_web_total_needed(constants)(row[5]));
    assert(seq![web_needed(constants)][0] == web_needed(constants));
    assert(passes_all(seq![web_needed(constants)], row) == is_true(or(values)));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2);
    }
}

/// A total is NULL or an amount of money.
pub proof fn total_is_a_total(sales: Rows)
    ensures
        is_total(total_of(sales)),
{
}

/// What is known of a row of one kind and year that a customer has.
pub proof fn year_row_is_known(
    customers: Rows,
    sales: Rows,
    constants: Row,
    year: Value,
    sale_type: Value,
    key: int,
)
    requires
        are_plan_constants(constants),
        are_customers(customers),
        are_sales(sales, constants[0], second_year(constants)),
        sale_type is Text,
        0 <= key < key_count(),
        has_year_total(customers, sales, year)(key),
    ensures
        constants[0] is Integer,
        second_year(constants) is Integer,
        constants[0] != second_year(constants),
        ({
            let row = year_row_of(customers, sales, year, sale_type)(key);
            let customer = customer_of(customers, key);
            &&& is_year_row(row)
            &&& row[4] is Integer
            &&& row[4] == year
            &&& row[5] == total_of(sales_of(sales, key, year))
            &&& row[6] == sale_type
            &&& row[0] == customer[1] && row[1] == customer[2] && row[2] == customer[3]
            &&& row[3] == customer[4]
            &&& customer.len() == 8
            &&& row[0] matches Value::Text(code) && is_code_of(code, key)
        }),
{
    sales_have_years(sales, constants, key, year);
    customer_is_alone(customers, key);
}

/// The rows of the sales in stores are one row for each customer and year that is needed.
proof fn store_rows_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        rows_of_type(
            year_totals(sources.store_customers, sources.store_sales),
            constants[1],
            constants[2],
            store_needed(constants),
        ) == optional_rows(
            key_count(),
            store_first(sources, constants).is_present,
            store_first(sources, constants).row_of,
        ).add(
            optional_rows(
                key_count(),
                store_second(sources, constants).is_present,
                store_second(sources, constants).row_of,
            ),
        ),
{
    let (customers, sales) = (sources.store_customers, sources.store_sales);
    let (first_year, later_year) = (constants[0], second_year(constants));
    let (sale_type, needed) = (constants[1], store_needed(constants));
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, sales, first_year)(
            key,
        ) implies passes_all(seq![needed], year_row_of(customers, sales, first_year, sale_type)(key))
        == is_store_total_needed(constants)(total_of(sales_of(sales, key, first_year))) by {
        year_row_is_known(customers, sales, constants, first_year, sale_type, key);
        store_needed_is(year_row_of(customers, sales, first_year, sale_type)(key), constants);
    }
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, sales, later_year)(
            key,
        ) implies passes_all(seq![needed], year_row_of(customers, sales, later_year, sale_type)(key))
        == is_later_store_total_needed(constants)(total_of(sales_of(sales, key, later_year))) by {
        year_row_is_known(customers, sales, constants, later_year, sale_type, key);
        store_needed_is(year_row_of(customers, sales, later_year, sale_type)(key), constants);
    }
    rows_of_type_by_key(
        customers,
        sales,
        first_year,
        later_year,
        sale_type,
        needed,
        is_store_total_needed(constants),
        is_later_store_total_needed(constants),
    );
}

/// The rows of the sales on the web are one row for each customer and year that is needed.
proof fn web_rows_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        rows_of_type(
            year_totals(sources.web_customers, sources.web_sales),
            constants[11],
            constants[12],
            web_needed(constants),
        ) == optional_rows(
            key_count(),
            web_first(sources, constants).is_present,
            web_first(sources, constants).row_of,
        ).add(
            optional_rows(
                key_count(),
                web_second(sources, constants).is_present,
                web_second(sources, constants).row_of,
            ),
        ),
{
    let (customers, sales) = (sources.web_customers, sources.web_sales);
    let (first_year, later_year) = (constants[0], second_year(constants));
    let (sale_type, needed) = (constants[11], web_needed(constants));
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, sales, first_year)(
            key,
        ) implies passes_all(seq![needed], year_row_of(customers, sales, first_year, sale_type)(key))
        == is_web_total_needed(constants)(total_of(sales_of(sales, key, first_year))) by {
        year_row_is_known(customers, sales, constants, first_year, sale_type, key);
        web_needed_is(year_row_of(customers, sales, first_year, sale_type)(key), constants);
    }
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, sales, later_year)(
            key,
        ) implies passes_all(seq![needed], year_row_of(customers, sales, later_year, sale_type)(key))
        == is_later_web_total_needed(constants)(total_of(sales_of(sales, key, later_year))) by {
        year_row_is_known(customers, sales, constants, later_year, sale_type, key);
        web_needed_is(year_row_of(customers, sales, later_year, sale_type)(key), constants);
    }
    rows_of_type_by_key(
        customers,
        sales,
        first_year,
        later_year,
        sale_type,
        needed,
        is_web_total_needed(constants),
        is_later_web_total_needed(constants),
    );
}

/// The rows of four families, written out.
proof fn rows_of_four_families(count: nat, families: Seq<Family>)
    requires
        families.len() == 4,
    ensures
        rows_of_families(count, families) == optional_rows(
            count,
            families[0].is_present,
            families[0].row_of,
        ).add(optional_rows(count, families[1].is_present, families[1].row_of)).add(
            optional_rows(count, families[2].is_present, families[2].row_of).add(
                optional_rows(count, families[3].is_present, families[3].row_of),
            ),
        ),
{
    let three = families.drop_last();
    let two = three.drop_last();
    let one = two.drop_last();
    assert(one.drop_last().len() == 0);
    assert(rows_of_families(count, one.drop_last()) =~= Multiset::<Row>::empty());
    assert(rows_of_families(count, one) =~= optional_rows(
        count,
        families[0].is_present,
        families[0].row_of,
    ));
    assert(rows_of_families(count, two) == rows_of_families(count, one).add(
        optional_rows(count, families[1].is_present, families[1].row_of),
    ));
    assert(rows_of_families(count, three) == rows_of_families(count, two).add(
        optional_rows(count, families[2].is_present, families[2].row_of),
    ));
    assert(rows_of_families(count, families) == rows_of_families(count, three).add(
        optional_rows(count, families[3].is_present, families[3].row_of),
    ));
    assert(rows_of_families(count, families) =~= optional_rows(
        count,
        families[0].is_present,
        families[0].row_of,
    ).add(optional_rows(count, families[1].is_present, families[1].row_of)).add(
        optional_rows(count, families[2].is_present, families[2].row_of).add(
            optional_rows(count, families[3].is_present, families[3].row_of),
        ),
    ));
}

/// What a customer has in all: whether it is known for each kind of sale, and its totals.
pub struct CustomerTotals {
    pub has_store_customer: bool,
    pub has_web_customer: bool,
    pub store_first: YearTotal,
    pub store_second: YearTotal,
    pub web_first: YearTotal,
    pub web_second: YearTotal,
}

/// The total of one kind of sale in one year, which is only there if there are sales.
pub struct YearTotal {
    pub has_sales: bool,
    pub total: Value,
}

pub open spec fn year_total(sales: Rows, key: int, year: Value) -> YearTotal {
    YearTotal {
        has_sales: sales_of(sales, key, year).len() > 0,
        total: total_of(sales_of(sales, key, year)),
    }
}

pub open spec fn totals_of(sources: Sources, constants: Row, key: int) -> CustomerTotals {
    CustomerTotals {
        has_store_customer: has_customer(sources.store_customers, key),
        has_web_customer: has_customer(sources.web_customers, key),
        store_first: year_total(sources.store_sales, key, constants[0]),
        store_second: year_total(sources.store_sales, key, second_year(constants)),
        web_first: year_total(sources.web_sales, key, constants[0]),
        web_second: year_total(sources.web_sales, key, second_year(constants)),
    }
}

/// What is known of a row that a customer has in one of the four families.
pub proof fn family_row_is_known(sources: Sources, constants: Row, family: int, key: int)
    requires
        are_sources(sources, constants),
        0 <= family < 4,
        0 <= key < key_count(),
        (families_of(sources, constants)[family].is_present)(key),
    ensures
        constants[0] is Integer,
        second_year(constants) is Integer,
        constants[0] != second_year(constants),
        ({
            let row = (families_of(sources, constants)[family].row_of)(key);
            let totals = totals_of(sources, constants, key);
            let customer = if family < 2 {
                customer_of(sources.store_customers, key)
            } else {
                customer_of(sources.web_customers, key)
            };
            &&& is_year_row(row)
            &&& row[4] == if family == 0 || family == 2 {
                constants[0]
            } else {
                second_year(constants)
            }
            &&& row[6] == if family < 2 {
                constants[1]
            } else {
                constants[11]
            }
            &&& row[5] == if family == 0 {
                totals.store_first.total
            } else if family == 1 {
                totals.store_second.total
            } else if family == 2 {
                totals.web_first.total
            } else {
                totals.web_second.total
            }
            &&& row[0] == customer[1] && row[1] == customer[2] && row[2] == customer[3]
            &&& row[3] == customer[4]
            &&& customer.len() == 8
            &&& row[0] matches Value::Text(code) && is_code_of(code, key)
        }),
{
    let (first_year, later_year) = (constants[0], second_year(constants));
    if family == 0 {
        year_row_is_known(
            sources.store_customers,
            sources.store_sales,
            constants,
            first_year,
            constants[1],
            key,
        );
    } else if family == 1 {
        year_row_is_known(
            sources.store_customers,
            sources.store_sales,
            constants,
            later_year,
            constants[1],
            key,
        );
    } else if family == 2 {
        year_row_is_known(
            sources.web_customers,
            sources.web_sales,
            constants,
            first_year,
            constants[11],
            key,
        );
    } else {
        year_row_is_known(
            sources.web_customers,
            sources.web_sales,
            constants,
            later_year,
            constants[11],
            key,
        );
    }
}

/// The rows of both kinds of sale are the rows of the four families.
pub proof fn year_rows_are_families(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        year_rows(sources, constants) == rows_of_families(
            key_count(),
            families_of(sources, constants),
        ),
{
    let count = key_count();
    let families = families_of(sources, constants);
    let columns = all_seven_columns();
    store_rows_by_key(sources, constants);
    web_rows_by_key(sources, constants);
    let rows_of = |family: int|
        optional_rows(count, families[family].is_present, families[family].row_of);
    assert forall|family: int| 0 <= family < 4 implies project(#[trigger] rows_of(family), columns)
        == rows_of(family) by {
        let (is_present, row_of) = (families[family].is_present, families[family].row_of);
        assert forall|key: int| 0 <= key < count && #[trigger] is_present(key) implies row_of(key)
            == evaluate_each(columns, row_of(key)) by {
            family_row_is_known(sources, constants, family, key);
            seven_columns_are_the_row(row_of(key));
        }
        project_optional_rows(count, is_present, row_of, columns, row_of);
    }
    assert(project(rows_of(0), columns) == rows_of(0));
    assert(project(rows_of(1), columns) == rows_of(1));
    assert(project(rows_of(2), columns) == rows_of(2));
    assert(project(rows_of(3), columns) == rows_of(3));
    project_both(rows_of(0).add(rows_of(1)), rows_of(2).add(rows_of(3)), columns);
    project_both(rows_of(0), rows_of(1), columns);
    project_both(rows_of(2), rows_of(3), columns);
    rows_of_four_families(count, families);
    let all = rows_of(0).add(rows_of(1)).add(rows_of(2).add(rows_of(3)));
    assert(year_rows_of_kinds(sources, constants) == all);
    assert(project(all, columns) == all);
}

/// The rows of the second year of one kind of sale are those of one family.
proof fn second_year_rows_of_family(
    sources: Sources,
    constants: Row,
    family: int,
    step: Value,
    sale_type: Value,
)
    requires
        are_sources(sources, constants),
        family == 1 || family == 3,
        step == Value::Integer(1),
        sale_type == if family == 1 {
            constants[1]
        } else {
            constants[11]
        },
    ensures
        filter(
            year_rows(sources, constants),
            in_second_year(constants[0], step, sale_type),
        ) == optional_rows(
            key_count(),
            families_of(sources, constants)[family].is_present,
            families_of(sources, constants)[family].row_of,
        ),
{
    let families = families_of(sources, constants);
    let conditions = in_second_year(constants[0], step, sale_type);
    year_rows_are_families(sources, constants);
    assert forall|other: int, key: int|
        #![trigger (families[other].is_present)(key)]
        0 <= other < families.len() && other != family && 0 <= key < key_count() && (
        families[other].is_present)(key) implies !passes_all(
        conditions,
        (families[other].row_of)(key),
    ) by {
        family_row_is_known(sources, constants, other, key);
        second_year_conditions_are((families[other].row_of)(key), constants[0], step, sale_type);
    }
    let passes = families[family].is_present;
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    families[family].is_present)(key) && passes_all(conditions, (families[family].row_of)(key))) by {
        if passes(key) {
            family_row_is_known(sources, constants, family, key);
            second_year_conditions_are(
                (families[family].row_of)(key),
                constants[0],
                step,
                sale_type,
            );
        }
    }
    filter_one_family(key_count(), families, conditions, family, passes);
}

/// The rows of the first year of one kind of sale with a total above `floor` are those of one
/// family with such a total.
proof fn first_year_rows_of_family(
    sources: Sources,
    constants: Row,
    family: int,
    floor: Value,
    sale_type: Value,
    passes: spec_fn(int) -> bool,
)
    requires
        are_sources(sources, constants),
        family == 0 || family == 2,
        is_floor(floor),
        sale_type == if family == 0 {
            constants[1]
        } else {
            constants[11]
        },
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] passes(key) == ((families_of(
                sources,
                constants,
            )[family].is_present)(key) && exceeds_value(
                (families_of(sources, constants)[family].row_of)(key)[5],
                floor,
            )),
    ensures
        filter(
            year_rows(sources, constants),
            in_first_year(constants[0], floor, sale_type),
        ) == optional_rows(key_count(), passes, families_of(sources, constants)[family].row_of),
{
    let families = families_of(sources, constants);
    let conditions = in_first_year(constants[0], floor, sale_type);
    year_rows_are_families(sources, constants);
    assert forall|other: int, key: int|
        #![trigger (families[other].is_present)(key)]
        0 <= other < families.len() && other != family && 0 <= key < key_count() && (
        families[other].is_present)(key) implies !passes_all(
        conditions,
        (families[other].row_of)(key),
    ) by {
        family_row_is_known(sources, constants, other, key);
        first_year_conditions_are((families[other].row_of)(key), constants[0], floor, sale_type);
    }
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    families[family].is_present)(key) && passes_all(conditions, (families[family].row_of)(key))) by {
        if (families[family].is_present)(key) {
            family_row_is_known(sources, constants, family, key);
            first_year_conditions_are(
                (families[family].row_of)(key),
                constants[0],
                floor,
                sale_type,
            );
        }
    }
    filter_one_family(key_count(), families, conditions, family, passes);
}

/// The code, the names, the flag and the total.
pub open spec fn later_store_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

pub open spec fn code_and_total() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(5)]
}

/// The code, the names, the flag and the totals of both years in stores.
pub open spec fn store_pair_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
    ]
}

/// The same, and the total of the first year on the web.
pub open spec fn three_total_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

pub open spec fn last_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

pub open spec fn name_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// `CASE WHEN first > floor THEN (later * factor) / first ELSE otherwise END`, where the
/// product and the first total are divided as floats.
pub open spec fn growth(
    first_column: int,
    later_column: int,
    floor: Value,
    factor: Value,
    otherwise: Value,
) -> Expression {
    Expression::Case {
        conditions: seq![
            exceeds(Expression::Column(first_column), Expression::Constant(floor)),
        ],
        results: seq![quotient(later_column, factor, first_column)],
        otherwise: Box::new(Expression::Constant(otherwise)),
    }
}

/// Whether the sales on the web grew more than those in stores.
pub open spec fn grows_more(constants: Row) -> Expression {
    Expression::Compare {
        left: Box::new(growth(6, 8, constants[27], constants[28], constants[29])),
        compare_type: CompareType::Greater,
        right: Box::new(growth(5, 4, constants[30], constants[31], constants[32])),
    }
}

/// The customers that the plan returns, given the rows of both kinds of sale.
pub open spec fn growing_customers(year_rows: Rows, constants: Row) -> Rows {
    let later_store = project(
        filter(year_rows, in_second_year(constants[0], constants[19], constants[20])),
        later_store_columns(),
    );
    let first_store = project(
        filter(year_rows, in_first_year(constants[0], constants[21], constants[22])),
        code_and_total(),
    );
    let first_web = project(
        filter(year_rows, in_first_year(constants[0], constants[23], constants[24])),
        code_and_total(),
    );
    let later_web = project(
        filter(year_rows, in_second_year(constants[0], constants[25], constants[26])),
        code_and_total(),
    );
    let store_pairs = project(
        filter(product(later_store, first_store), seq![has_same_code(5)]),
        store_pair_columns(),
    );
    let three_totals = project(
        filter(product(store_pairs, first_web), seq![has_same_code(6)]),
        three_total_columns(),
    );
    project(
        project(
            filter(
                product(three_totals, later_web),
                seq![has_same_code(7), grows_more(constants)],
            ),
            last_columns(),
        ),
        name_columns(),
    )
}

/// The later total times `factor`, as the plan calculates it.
pub open spec fn scaled_total(later: Value, factor: Value) -> Value {
    calculate(
        later,
        ArithmeticOperator::Multiply,
        factor,
        NumberType::Decimal { precision: 38, scale: 6 },
    )
}

/// How much the total grew from the first year, or `otherwise` if the first total is not above
/// `floor`.
pub open spec fn growth_of(
    later: Value,
    first: Value,
    floor: Value,
    factor: Value,
    otherwise: Value,
) -> Value {
    if exceeds_value(first, floor) {
        calculate(
            cast(scaled_total(later, factor), NumberType::Double),
            ArithmeticOperator::Divide,
            cast(first, NumberType::Double),
            NumberType::Double,
        )
    } else {
        otherwise
    }
}

/// Whether the plan returns a customer with these totals.
pub open spec fn is_growing(totals: CustomerTotals, constants: Row) -> bool {
    let (store_first, store_second) = (totals.store_first.total, totals.store_second.total);
    let (web_first, web_second) = (totals.web_first.total, totals.web_second.total);
    &&& totals.has_store_customer && totals.has_web_customer
    &&& totals.store_first.has_sales && totals.store_second.has_sales
    &&& totals.web_first.has_sales && totals.web_second.has_sales
    &&& is_store_total_needed(constants)(store_first)
    &&& is_later_store_total_needed(constants)(store_second)
    &&& is_web_total_needed(constants)(web_first)
    &&& is_later_web_total_needed(constants)(web_second)
    &&& exceeds_value(store_first, constants[21])
    &&& exceeds_value(web_first, constants[23])
    &&& is_true(
        compare(
            growth_of(web_second, web_first, constants[27], constants[28], constants[29]),
            CompareType::Greater,
            growth_of(store_second, store_first, constants[30], constants[31], constants[32]),
        ),
    )
}

pub open spec fn is_growing_key(sources: Sources, constants: Row) -> spec_fn(int) -> bool {
    |key: int| is_growing(totals_of(sources, constants, key), constants)
}

/// The code, the names and the flag of each customer.
pub open spec fn name_of(customers: Rows) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(customers, key);
            seq![customer[1], customer[2], customer[3], customer[4]]
        }
}

/// One total times `factor`, divided by another, both as floats.
pub open spec fn quotient(later_column: int, factor: Value, first_column: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast {
                input: Box::new(
                    Expression::Arithmetic {
                        left: Box::new(Expression::Column(later_column)),
                        operator: ArithmeticOperator::Multiply,
                        right: Box::new(Expression::Constant(factor)),
                        result: NumberType::Decimal { precision: 38, scale: 6 },
                    },
                ),
                target: NumberType::Double,
            },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(first_column)),
                target: NumberType::Double,
            },
        ),
        result: NumberType::Double,
    }
}

proof fn column_is_cast(row: Row, column: int)
    ensures
        evaluate(
            Expression::Cast {
                input: Box::new(Expression::Column(column)),
                target: NumberType::Double,
            },
            row,
        ) == cast(row[column], NumberType::Double),
{
    reveal_with_fuel(evaluate, 2);
}

proof fn scaled_column_is_cast(row: Row, column: int, factor: Value)
    ensures
        evaluate(
            Expression::Cast {
                input: Box::new(
                    Expression::Arithmetic {
                        left: Box::new(Expression::Column(column)),
                        operator: ArithmeticOperator::Multiply,
                        right: Box::new(Expression::Constant(factor)),
                        result: NumberType::Decimal { precision: 38, scale: 6 },
                    },
                ),
                target: NumberType::Double,
            },
            row,
        ) == cast(scaled_total(row[column], factor), NumberType::Double),
{
    reveal_with_fuel(evaluate, 3);
}

proof fn quotient_is(row: Row, later_column: int, factor: Value, first_column: int)
    ensures
        evaluate(quotient(later_column, factor, first_column), row) == calculate(
            cast(scaled_total(row[later_column], factor), NumberType::Double),
            ArithmeticOperator::Divide,
            cast(row[first_column], NumberType::Double),
            NumberType::Double,
        ),
{
    scaled_column_is_cast(row, later_column, factor);
    column_is_cast(row, first_column);
}

proof fn one_case_is_chosen(condition: Value, result: Value, otherwise: Value)
    ensures
        choose_case(seq![condition], seq![result], otherwise) == if condition == Value::Boolean(
            true,
        ) {
            result
        } else {
            otherwise
        },
{
    reveal_with_fuel(choose_case, 2);
    assert(seq![condition].drop_first().len() == 0);
    assert(seq![condition][0] == condition);
    assert(seq![result][0] == result);
}

pub proof fn growth_is(
    row: Row,
    first_column: int,
    later_column: int,
    floor: Value,
    factor: Value,
    otherwise_value: Value,
)
    ensures
        evaluate(
            growth(first_column, later_column, floor, factor, otherwise_value),
            row,
        ) == growth_of(row[later_column], row[first_column], floor, factor, otherwise_value),
{
    let condition = exceeds(Expression::Column(first_column), Expression::Constant(floor));
    let result = quotient(later_column, factor, first_column);
    let otherwise = Expression::Constant(otherwise_value);
    let conditions = evaluate_operands(seq![condition], row);
    let results = evaluate_operands(seq![result], row);
    operands_are_evaluated(seq![condition], row);
    operands_are_evaluated(seq![result], row);
    column_is_compared_with_constant(first_column, CompareType::Greater, floor, row);
    quotient_is(row, later_column, factor, first_column);
    assert(seq![condition][0] == condition);
    assert(seq![result][0] == result);
    assert(conditions =~= seq![compare(row[first_column], CompareType::Greater, floor)]);
    assert(results =~= seq![evaluate(result, row)]);
    assert(evaluate(otherwise, row) == otherwise_value);
    one_case_is_chosen(conditions[0], results[0], otherwise_value);
    assert(growth(first_column, later_column, floor, factor, otherwise_value) == Expression::Case {
        conditions: seq![condition],
        results: seq![result],
        otherwise: Box::new(otherwise),
    });
    assert(evaluate(
        growth(first_column, later_column, floor, factor, otherwise_value),
        row,
    ) == choose_case(conditions, results, evaluate(otherwise, row)));
}

/// What the last join of the plan checks on a row with all totals.
proof fn grows_more_is(row: Row, constants: Row)
    ensures
        evaluate(grows_more(constants), row) == compare(
            growth_of(row[8], row[6], constants[27], constants[28], constants[29]),
            CompareType::Greater,
            growth_of(row[4], row[5], constants[30], constants[31], constants[32]),
        ),
{
    growth_is(row, 6, 8, constants[27], constants[28], constants[29]);
    growth_is(row, 5, 4, constants[30], constants[31], constants[32]);
}

/// The code, the names, the flag and the total of the second year in stores.
pub open spec fn later_store_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.store_customers, key);
            let totals = totals_of(sources, constants, key);
            seq![customer[1], customer[2], customer[3], customer[4], totals.store_second.total]
        }
}

/// The code and the total of the first year in stores.
pub open spec fn first_store_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.store_customers, key);
            seq![customer[1], totals_of(sources, constants, key).store_first.total]
        }
}

pub open spec fn has_first_store(sources: Sources, constants: Row) -> spec_fn(int) -> bool {
    |key: int|
        (store_first(sources, constants).is_present)(key) && exceeds_value(
            totals_of(sources, constants, key).store_first.total,
            constants[21],
        )
}

/// The code and the total of the first year on the web.
pub open spec fn first_web_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.web_customers, key);
            seq![customer[1], totals_of(sources, constants, key).web_first.total]
        }
}

pub open spec fn has_first_web(sources: Sources, constants: Row) -> spec_fn(int) -> bool {
    |key: int|
        (web_first(sources, constants).is_present)(key) && exceeds_value(
            totals_of(sources, constants, key).web_first.total,
            constants[23],
        )
}

/// The code and the total of the second year on the web.
pub open spec fn later_web_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.web_customers, key);
            seq![customer[1], totals_of(sources, constants, key).web_second.total]
        }
}

proof fn later_store_columns_are_read(row: Row)
    requires
        row.len() == 7,
    ensures
        evaluate_each(later_store_columns(), row) == seq![row[0], row[1], row[2], row[3], row[5]],
{
    assert(evaluate_each(later_store_columns(), row) =~= seq![
        row[0],
        row[1],
        row[2],
        row[3],
        row[5],
    ]);
}

proof fn code_and_total_are_read(row: Row)
    requires
        row.len() == 7,
    ensures
        evaluate_each(code_and_total(), row) == seq![row[0], row[5]],
{
    assert(evaluate_each(code_and_total(), row) =~= seq![row[0], row[5]]);
}

/// The rows of the second year in stores that the plan joins.
proof fn later_store_rows(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            filter(
                year_rows(sources, constants),
                in_second_year(constants[0], constants[19], constants[20]),
            ),
            later_store_columns(),
        ) == optional_rows(
            key_count(),
            store_second(sources, constants).is_present,
            later_store_of(sources, constants),
        ),
{
    let family = store_second(sources, constants);
    let read_of = later_store_of(sources, constants);
    assert(families_of(sources, constants)[1] == family);
    second_year_rows_of_family(sources, constants, 1, constants[19], constants[20]);
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] (family.is_present)(key) implies read_of(key)
        == evaluate_each(later_store_columns(), (family.row_of)(key)) by {
        family_row_is_known(sources, constants, 1, key);
        later_store_columns_are_read((family.row_of)(key));
    }
    project_optional_rows(
        key_count(),
        family.is_present,
        family.row_of,
        later_store_columns(),
        read_of,
    );
}

/// The rows of the second year on the web that the plan joins.
proof fn later_web_rows(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            filter(
                year_rows(sources, constants),
                in_second_year(constants[0], constants[25], constants[26]),
            ),
            code_and_total(),
        ) == optional_rows(
            key_count(),
            web_second(sources, constants).is_present,
            later_web_of(sources, constants),
        ),
{
    let family = web_second(sources, constants);
    let read_of = later_web_of(sources, constants);
    assert(families_of(sources, constants)[3] == family);
    second_year_rows_of_family(sources, constants, 3, constants[25], constants[26]);
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] (family.is_present)(key) implies read_of(key)
        == evaluate_each(code_and_total(), (family.row_of)(key)) by {
        family_row_is_known(sources, constants, 3, key);
        code_and_total_are_read((family.row_of)(key));
    }
    project_optional_rows(key_count(), family.is_present, family.row_of, code_and_total(), read_of);
}

/// The rows of the first year in stores that the plan joins.
proof fn first_store_rows(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            filter(
                year_rows(sources, constants),
                in_first_year(constants[0], constants[21], constants[22]),
            ),
            code_and_total(),
        ) == optional_rows(
            key_count(),
            has_first_store(sources, constants),
            first_store_of(sources, constants),
        ),
{
    let family = store_first(sources, constants);
    let passes = has_first_store(sources, constants);
    let read_of = first_store_of(sources, constants);
    assert(families_of(sources, constants)[0] == family);
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    family.is_present)(key) && exceeds_value((family.row_of)(key)[5], constants[21])) by {
        if (family.is_present)(key) {
            family_row_is_known(sources, constants, 0, key);
        }
    }
    first_year_rows_of_family(sources, constants, 0, constants[21], constants[22], passes);
    assert forall|key: int| 0 <= key < key_count() && #[trigger] passes(key) implies read_of(key)
        == evaluate_each(code_and_total(), (family.row_of)(key)) by {
        family_row_is_known(sources, constants, 0, key);
        code_and_total_are_read((family.row_of)(key));
    }
    project_optional_rows(key_count(), passes, family.row_of, code_and_total(), read_of);
}

/// The rows of the first year on the web that the plan joins.
proof fn first_web_rows(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            filter(
                year_rows(sources, constants),
                in_first_year(constants[0], constants[23], constants[24]),
            ),
            code_and_total(),
        ) == optional_rows(
            key_count(),
            has_first_web(sources, constants),
            first_web_of(sources, constants),
        ),
{
    let family = web_first(sources, constants);
    let passes = has_first_web(sources, constants);
    let read_of = first_web_of(sources, constants);
    assert(families_of(sources, constants)[2] == family);
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    family.is_present)(key) && exceeds_value((family.row_of)(key)[5], constants[23])) by {
        if (family.is_present)(key) {
            family_row_is_known(sources, constants, 2, key);
        }
    }
    first_year_rows_of_family(sources, constants, 2, constants[23], constants[24], passes);
    assert forall|key: int| 0 <= key < key_count() && #[trigger] passes(key) implies read_of(key)
        == evaluate_each(code_and_total(), (family.row_of)(key)) by {
        family_row_is_known(sources, constants, 2, key);
        code_and_total_are_read((family.row_of)(key));
    }
    project_optional_rows(key_count(), passes, family.row_of, code_and_total(), read_of);
}

pub open spec fn has_store_pair(sources: Sources, constants: Row) -> spec_fn(int) -> bool {
    |key: int|
        (store_second(sources, constants).is_present)(key) && has_first_store(sources, constants)(
            key,
        )
}

/// The code, the names, the flag and both totals in stores.
pub open spec fn store_pair_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.store_customers, key);
            let totals = totals_of(sources, constants, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                totals.store_second.total,
                totals.store_first.total,
            ]
        }
}

pub open spec fn has_three_totals(sources: Sources, constants: Row) -> spec_fn(int) -> bool {
    |key: int| has_store_pair(sources, constants)(key) && has_first_web(sources, constants)(key)
}

/// The same, and the total of the first year on the web.
pub open spec fn three_totals_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(sources.store_customers, key);
            let totals = totals_of(sources, constants, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                totals.store_second.total,
                totals.store_first.total,
                totals.web_first.total,
            ]
        }
}

proof fn store_pair_is_read(left: Row, right: Row)
    requires
        left.len() == 5,
        right.len() == 2,
    ensures
        evaluate_each(store_pair_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[4] == left[4] && pair[6] == right[1]);
    assert(evaluate_each(store_pair_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        right[1],
    ]);
}

proof fn three_totals_are_read(left: Row, right: Row)
    requires
        left.len() == 6,
        right.len() == 2,
    ensures
        evaluate_each(three_total_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            left[5],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[4] == left[4] && pair[5] == left[5] && pair[7] == right[1]);
    assert(evaluate_each(three_total_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        right[1],
    ]);
}

proof fn names_are_read(left: Row, right: Row)
    requires
        left.len() == 7,
        right.len() == 2,
    ensures
        evaluate_each(
            name_columns(),
            evaluate_each(last_columns(), left + right),
        ) == seq![left[0], left[1], left[2], left[3]],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[7] == right[0] && pair[8] == right[1]);
    let last = evaluate_each(last_columns(), pair);
    assert(last =~= seq![left[0], left[1], left[2], left[3], right[0], right[1]]);
    assert(evaluate_each(name_columns(), last) =~= seq![left[0], left[1], left[2], left[3]]);
}

/// A row that passes the only condition of a list passes the list.
proof fn passes_one_condition(condition: Expression, row: Row)
    ensures
        passes_all(seq![condition], row) == is_true(evaluate(condition, row)),
{
    assert(seq![condition][0] == condition);
}

/// The rows of a customer of the sales in stores start with its code.
proof fn store_rows_have_the_code(sources: Sources, constants: Row, key: int)
    requires
        are_customers(sources.store_customers),
        0 <= key < key_count(),
        has_customer(sources.store_customers, key),
    ensures
        later_store_of(sources, constants)(key).len() == 5,
        starts_with_code(later_store_of(sources, constants)(key), key),
        first_store_of(sources, constants)(key).len() == 2,
        starts_with_code(first_store_of(sources, constants)(key), key),
{
    customer_is_alone(sources.store_customers, key);
}

/// The rows of a customer of the sales on the web start with its code.
proof fn web_rows_have_the_code(sources: Sources, constants: Row, key: int)
    requires
        are_customers(sources.web_customers),
        0 <= key < key_count(),
        has_customer(sources.web_customers, key),
    ensures
        first_web_of(sources, constants)(key).len() == 2,
        starts_with_code(first_web_of(sources, constants)(key), key),
        later_web_of(sources, constants)(key).len() == 2,
        starts_with_code(later_web_of(sources, constants)(key), key),
{
    customer_is_alone(sources.web_customers, key);
}

/// What is known of the rows of a customer that the plan joins.
proof fn joined_rows_are_known(sources: Sources, constants: Row, key: int)
    requires
        are_sources(sources, constants),
        0 <= key < key_count(),
    ensures
        (store_second(sources, constants).is_present)(key) ==> {
            let row = later_store_of(sources, constants)(key);
            row.len() == 5 && starts_with_code(row, key)
        },
        has_first_store(sources, constants)(key) ==> {
            let row = first_store_of(sources, constants)(key);
            row.len() == 2 && starts_with_code(row, key)
        },
        has_first_web(sources, constants)(key) ==> {
            let row = first_web_of(sources, constants)(key);
            row.len() == 2 && starts_with_code(row, key)
        },
        (web_second(sources, constants).is_present)(key) ==> {
            let row = later_web_of(sources, constants)(key);
            row.len() == 2 && starts_with_code(row, key)
        },
{
    if (store_second(sources, constants).is_present)(key) || has_first_store(sources, constants)(
        key,
    ) {
        assert(has_customer(sources.store_customers, key));
        store_rows_have_the_code(sources, constants, key);
    }
    if has_first_web(sources, constants)(key) || (web_second(sources, constants).is_present)(key) {
        assert(has_customer(sources.web_customers, key));
        web_rows_have_the_code(sources, constants, key);
    }
}

/// What the plan reads of the two rows that a customer has for stores.
proof fn store_pair_is_known(sources: Sources, constants: Row, key: int)
    requires
        are_sources(sources, constants),
        0 <= key < key_count(),
        has_store_pair(sources, constants)(key),
    ensures
        ({
            let row = store_pair_of(sources, constants)(key);
            &&& row.len() == 6
            &&& starts_with_code(row, key)
            &&& row == evaluate_each(
                store_pair_columns(),
                later_store_of(sources, constants)(key) + first_store_of(sources, constants)(key),
            )
        }),
{
    let (left, right) = (
        later_store_of(sources, constants)(key),
        first_store_of(sources, constants)(key),
    );
    let row = store_pair_of(sources, constants)(key);
    assert(has_customer(sources.store_customers, key));
    store_rows_have_the_code(sources, constants, key);
    store_pair_is_read(left, right);
    assert(row =~= seq![left[0], left[1], left[2], left[3], left[4], right[1]]);
    assert(row[0] == left[0]);
}

/// What the plan reads of the three rows that a customer has for stores and for the first year on
/// the web.
proof fn three_totals_are_known(sources: Sources, constants: Row, key: int)
    requires
        are_sources(sources, constants),
        0 <= key < key_count(),
        has_three_totals(sources, constants)(key),
    ensures
        ({
            let row = three_totals_of(sources, constants)(key);
            &&& row.len() == 7
            &&& starts_with_code(row, key)
            &&& row == evaluate_each(
                three_total_columns(),
                store_pair_of(sources, constants)(key) + first_web_of(sources, constants)(key),
            )
        }),
{
    let (left, right) = (
        store_pair_of(sources, constants)(key),
        first_web_of(sources, constants)(key),
    );
    store_pair_is_known(sources, constants, key);
    three_totals_are_two_rows(sources, constants, key);
}

/// The row with three totals of a customer is what the plan reads of two rows.
proof fn three_totals_are_two_rows(sources: Sources, constants: Row, key: int)
    ensures
        ({
            let (left, right) = (
                store_pair_of(sources, constants)(key),
                first_web_of(sources, constants)(key),
            );
            let row = three_totals_of(sources, constants)(key);
            &&& row.len() == 7
            &&& row[0] == left[0]
            &&& row == evaluate_each(three_total_columns(), left + right)
        }),
{
    let (left, right) = (
        store_pair_of(sources, constants)(key),
        first_web_of(sources, constants)(key),
    );
    let row = three_totals_of(sources, constants)(key);
    assert(left.len() == 6 && right.len() == 2);
    three_totals_are_read(left, right);
    assert(row =~= seq![left[0], left[1], left[2], left[3], left[4], left[5], right[1]]);
}

/// The row with all totals of a customer.
pub open spec fn all_totals_of(sources: Sources, constants: Row) -> spec_fn(int) -> Row {
    |key: int| three_totals_of(sources, constants)(key) + later_web_of(sources, constants)(key)
}

/// What the plan checks on the row with all totals of a customer.
proof fn all_totals_are_checked(sources: Sources, constants: Row, key: int)
    requires
        are_sources(sources, constants),
        0 <= key < key_count(),
        has_three_totals(sources, constants)(key),
        (web_second(sources, constants).is_present)(key),
    ensures
        is_growing_key(sources, constants)(key) == passes_all(
            seq![grows_more(constants)],
            all_totals_of(sources, constants)(key),
        ),
{
    let (left, right) = (
        three_totals_of(sources, constants)(key),
        later_web_of(sources, constants)(key),
    );
    let row = left + right;
    grows_more_is(row, constants);
    passes_one_condition(grows_more(constants), row);
    assert(left.len() == 7 && right.len() == 2);
    assert(row[4] == left[4] && row[5] == left[5] && row[6] == left[6] && row[8] == right[1]);
}

/// What the plan reads of the row with all totals of a customer.
proof fn all_totals_are_read(sources: Sources, constants: Row, key: int)
    ensures
        name_of(sources.store_customers)(key) == evaluate_each(
            name_columns(),
            evaluate_each(last_columns(), all_totals_of(sources, constants)(key)),
        ),
{
    let (left, right) = (
        three_totals_of(sources, constants)(key),
        later_web_of(sources, constants)(key),
    );
    assert(left.len() == 7 && right.len() == 2);
    names_are_read(left, right);
}

/// What the plan checks and reads of the row with all totals of a customer.
proof fn all_totals_are_known(sources: Sources, constants: Row, key: int)
    requires
        are_sources(sources, constants),
        0 <= key < key_count(),
        has_three_totals(sources, constants)(key),
        (web_second(sources, constants).is_present)(key),
    ensures
        ({
            let row = all_totals_of(sources, constants)(key);
            &&& is_growing_key(sources, constants)(key) == passes_all(
                seq![grows_more(constants)],
                row,
            )
            &&& name_of(sources.store_customers)(key) == evaluate_each(
                name_columns(),
                evaluate_each(last_columns(), row),
            )
        }),
{
    all_totals_are_checked(sources, constants, key);
    all_totals_are_read(sources, constants, key);
}

/// The customers with a row for both years in stores.
proof fn store_pairs_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            join(
                optional_rows(
                    key_count(),
                    store_second(sources, constants).is_present,
                    later_store_of(sources, constants),
                ),
                optional_rows(
                    key_count(),
                    has_first_store(sources, constants),
                    first_store_of(sources, constants),
                ),
                seq![has_same_code(5)],
            ),
            store_pair_columns(),
        ) == optional_rows(
            key_count(),
            has_store_pair(sources, constants),
            store_pair_of(sources, constants),
        ),
{
    let count = key_count();
    let (left_has, left_of) = (
        store_second(sources, constants).is_present,
        later_store_of(sources, constants),
    );
    let (right_has, right_of) = (
        has_first_store(sources, constants),
        first_store_of(sources, constants),
    );
    let joined_has = has_store_pair(sources, constants);
    let read_of = store_pair_of(sources, constants);
    let others = Seq::<Expression>::empty();
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 5 && starts_with_code(left_of(key), key) by {
        joined_rows_are_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        joined_rows_are_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(store_pair_columns(), left_of(key) + right_of(key)) by {
        store_pair_is_known(sources, constants, key);
    }
    join_on_code_and_read(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        5,
        others,
        joined_has,
        store_pair_columns(),
        read_of,
    );
    assert(seq![has_same_code(5)] + others =~= seq![has_same_code(5)]);
}

/// The customers that also have a row for the first year on the web.
proof fn three_totals_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            join(
                optional_rows(
                    key_count(),
                    has_store_pair(sources, constants),
                    store_pair_of(sources, constants),
                ),
                optional_rows(
                    key_count(),
                    has_first_web(sources, constants),
                    first_web_of(sources, constants),
                ),
                seq![has_same_code(6)],
            ),
            three_total_columns(),
        ) == optional_rows(
            key_count(),
            has_three_totals(sources, constants),
            three_totals_of(sources, constants),
        ),
{
    let count = key_count();
    let (left_has, left_of) = (
        has_store_pair(sources, constants),
        store_pair_of(sources, constants),
    );
    let (right_has, right_of) = (
        has_first_web(sources, constants),
        first_web_of(sources, constants),
    );
    let joined_has = has_three_totals(sources, constants);
    let read_of = three_totals_of(sources, constants);
    let others = Seq::<Expression>::empty();
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 6 && starts_with_code(left_of(key), key) by {
        store_pair_is_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        joined_rows_are_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(three_total_columns(), left_of(key) + right_of(key)) by {
        three_totals_are_known(sources, constants, key);
    }
    join_on_code_and_read(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        6,
        others,
        joined_has,
        three_total_columns(),
        read_of,
    );
    assert(seq![has_same_code(6)] + others =~= seq![has_same_code(6)]);
}

/// The customers that the plan returns of those with all four rows.
proof fn names_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        project(
            project(
                join(
                    optional_rows(
                        key_count(),
                        has_three_totals(sources, constants),
                        three_totals_of(sources, constants),
                    ),
                    optional_rows(
                        key_count(),
                        web_second(sources, constants).is_present,
                        later_web_of(sources, constants),
                    ),
                    seq![has_same_code(7), grows_more(constants)],
                ),
                last_columns(),
            ),
            name_columns(),
        ) == optional_rows(
            key_count(),
            is_growing_key(sources, constants),
            name_of(sources.store_customers),
        ),
{
    let count = key_count();
    let (left_has, left_of) = (
        has_three_totals(sources, constants),
        three_totals_of(sources, constants),
    );
    let (right_has, right_of) = (
        web_second(sources, constants).is_present,
        later_web_of(sources, constants),
    );
    let joined_has = is_growing_key(sources, constants);
    let others = seq![grows_more(constants)];
    let last_of = |key: int| evaluate_each(last_columns(), left_of(key) + right_of(key));
    let read_of = name_of(sources.store_customers);
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 7 && starts_with_code(left_of(key), key) by {
        three_totals_are_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        joined_rows_are_known(sources, constants, key);
    }
    assert forall|key: int| 0 <= key < count implies #[trigger] joined_has(key) == (left_has(key)
        && right_has(key) && passes_all(others, left_of(key) + right_of(key))) by {
        if left_has(key) && right_has(key) {
            all_totals_are_known(sources, constants, key);
        } else {
            growing_key_has_all_rows(sources, constants, key);
        }
    }
    join_on_code_and_read(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        7,
        others,
        joined_has,
        last_columns(),
        last_of,
    );
    assert(seq![has_same_code(7)] + others =~= seq![has_same_code(7), grows_more(constants)]);
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(name_columns(), last_of(key)) by {
        growing_key_has_all_rows(sources, constants, key);
        all_totals_are_known(sources, constants, key);
    }
    project_optional_rows(count, joined_has, last_of, name_columns(), read_of);
}

/// A customer that the plan returns has all four rows.
proof fn growing_key_has_all_rows(sources: Sources, constants: Row, key: int)
    ensures
        is_growing_key(sources, constants)(key) ==> has_three_totals(sources, constants)(key) && (
        web_second(sources, constants).is_present)(key),
{
}

/// The customers that the plan returns are the growing ones, each with its code, names and
/// flag.
pub proof fn growing_customers_by_key(sources: Sources, constants: Row)
    requires
        are_sources(sources, constants),
    ensures
        growing_customers(year_rows(sources, constants), constants) == optional_rows(
            key_count(),
            is_growing_key(sources, constants),
            name_of(sources.store_customers),
        ),
{
    later_store_rows(sources, constants);
    first_store_rows(sources, constants);
    first_web_rows(sources, constants);
    later_web_rows(sources, constants);
    store_pairs_by_key(sources, constants);
    three_totals_by_key(sources, constants);
    names_by_key(sources, constants);
}

} // verus!
