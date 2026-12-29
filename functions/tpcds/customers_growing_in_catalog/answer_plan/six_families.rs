//! The rows that the plan compares: for each of the three kinds of sale and each of the two years,
//! one row for each customer with sales, which has the total. These are six families of rows.
//! This has what depends on the constants of the plan and on its conditions for each kind.

use super::conditions::{
    exceeds_value, is_condition, is_true, operands_are_evaluated, or_of_conditions, year_after,
    year_after_is_the_following,
};
use super::customer_codes::is_code_of;
use super::keyed_rows::{
    Family, filter_one_family, optional_rows, project_optional_rows, rows_of_families,
};
use super::possible_totals::is_right_output;
use super::year_rows::{
    all_seven_columns, first_year_conditions_are, has_year_row, in_first_year, in_second_year,
    is_total, is_year, is_year_row, rows_of_type, rows_of_type_by_key,
    second_year_conditions_are, seven_columns_are_the_row, year_row_of, year_row_of_total,
};
use super::year_totals::{
    YearTotal, are_customers, are_other_sales, are_sales, by_customer_and_year,
    customer_is_alone, customer_of, customer_sales, find_year_totals, half_sums, has_customer,
    has_year_total, is_other_total, is_right_total, is_wanted_year, key_count, sales_of,
    value_rows, year_total_of, year_with_sales_is_wanted,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::sql::expression::{Expression, are_conditions, evaluate, evaluate_operands, or};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The totals of one customer: for each kind of sale, that of the first year and that of the
/// second.
pub struct CustomerTotals {
    pub store_first: YearTotal,
    pub store_second: YearTotal,
    pub catalog_first: YearTotal,
    pub catalog_second: YearTotal,
    pub web_first: YearTotal,
    pub web_second: YearTotal,
}

/// What the facts here are about: the customers, the sales of each kind in the two years and in
/// other years, the constants of the plan, and the totals that are taken for each customer.
pub struct Inputs {
    pub customers: Rows,
    pub sales: Seq<Rows>,
    pub other_sales: Seq<Rows>,
    pub constants: Row,
    pub totals_of: spec_fn(int) -> CustomerTotals,
}

/// What pivot says about the constants of the plan, without the last two.
pub open spec fn are_plan_constants(constants: Row) -> bool {
    &&& constants.len() == 60
    &&& constants[0] == Value::Null || constants[0] is Integer
    &&& constants[0] matches Value::Integer(year) ==> i32::MIN <= year <= i32::MAX
    &&& constants[1] is Float && constants[16] is Float && constants[29] is Float
    &&& constants[4] is Float && constants[8] is Float && constants[12] is Float
    &&& constants[21] is Float && constants[25] is Float && constants[34] is Float
    &&& constants[38] is Float && constants[44] is Float && constants[46] is Float
    &&& constants[50] is Float && constants[51] is Float && constants[52] is Float
    &&& constants[56] is Float && constants[57] is Float
    &&& constants[6] is Integer && constants[10] is Integer && constants[14] is Integer
    &&& constants[19] is Integer && constants[23] is Integer && constants[27] is Integer
    &&& constants[32] is Integer && constants[36] is Integer && constants[40] is Integer
    &&& constants[42] is Integer && constants[48] is Integer && constants[54] is Integer
    &&& constants[2] is Text && constants[3] is Text && constants[5] is Text
    &&& constants[7] is Text && constants[9] is Text && constants[11] is Text
    &&& constants[13] is Text && constants[15] is Text && constants[17] is Text
    &&& constants[18] is Text && constants[20] is Text && constants[22] is Text
    &&& constants[24] is Text && constants[26] is Text && constants[28] is Text
    &&& constants[30] is Text && constants[31] is Text && constants[33] is Text
    &&& constants[35] is Text && constants[37] is Text && constants[39] is Text
    &&& constants[41] is Text && constants[43] is Text && constants[45] is Text
    &&& constants[47] is Text && constants[49] is Text && constants[53] is Text
    &&& constants[55] is Text
}

/// Whether the constants are as the query writes them, where the plan has to have them so: the
/// second year is the one after the first, the rows of each kind of sale are kept for their
/// kind, the six totals that are compared are two of each kind, and the three kinds differ.
pub open spec fn constants_fit(constants: Row) -> bool {
    &&& steps_fit(constants)
    &&& kinds_fit(constants)
}

/// Whether the plan adds one to the first year wherever it adds to it.
pub open spec fn steps_fit(constants: Row) -> bool {
    let one = Value::Integer(1);
    &&& constants[6] == one && constants[10] == one && constants[14] == one
    &&& constants[19] == one && constants[23] == one && constants[27] == one
    &&& constants[32] == one && constants[36] == one && constants[40] == one
    &&& constants[42] == one && constants[48] == one && constants[54] == one
}

/// Whether the kinds of sale are where the query has them.
pub open spec fn kinds_fit(constants: Row) -> bool {
    let (store, catalog, web) = (constants[2], constants[17], constants[30]);
    &&& constants[3] == store && constants[43] == store && constants[45] == store
    &&& constants[18] == catalog && constants[47] == catalog && constants[49] == catalog
    &&& constants[31] == web && constants[53] == web && constants[55] == web
    &&& store != catalog && store != web && catalog != web
}

pub open spec fn second_year(constants: Row) -> Value {
    year_after(constants[0], Value::Integer(1))
}

/// The kind of sale of a family: 0 for stores, 1 for the catalog and 2 for the web.
pub open spec fn kind_of(family: int) -> int {
    if family < 2 {
        0
    } else if family < 4 {
        1
    } else {
        2
    }
}

/// Whether a family is of the first year.
pub open spec fn is_of_first_year(family: int) -> bool {
    family == 0 || family == 2 || family == 4
}

/// The year of a family.
pub open spec fn year_of(constants: Row, family: int) -> Value {
    if is_of_first_year(family) {
        constants[0]
    } else {
        second_year(constants)
    }
}

/// What the plan writes into the rows of a kind of sale.
pub open spec fn type_of(constants: Row, kind: int) -> Value {
    if kind == 0 {
        constants[2]
    } else if kind == 1 {
        constants[17]
    } else {
        constants[30]
    }
}

/// What the plan keeps the rows of a kind of sale for.
pub open spec fn checked_type_of(constants: Row, kind: int) -> Value {
    if kind == 0 {
        constants[3]
    } else if kind == 1 {
        constants[18]
    } else {
        constants[31]
    }
}

/// What the plan divides the amounts of a kind of sale by.
pub open spec fn divisor_of(constants: Row, kind: int) -> Value {
    if kind == 0 {
        constants[1]
    } else if kind == 1 {
        constants[16]
    } else {
        constants[29]
    }
}

/// The total of a customer in a family.
pub open spec fn year_total(totals: CustomerTotals, family: int) -> YearTotal {
    if family == 0 {
        totals.store_first
    } else if family == 1 {
        totals.store_second
    } else if family == 2 {
        totals.catalog_first
    } else if family == 3 {
        totals.catalog_second
    } else if family == 4 {
        totals.web_first
    } else {
        totals.web_second
    }
}

/// The totals of all customers in a family.
pub open spec fn family_total(inputs: Inputs, family: int) -> spec_fn(int) -> YearTotal {
    |key: int| year_total((inputs.totals_of)(key), family)
}

/// The half amounts that a total of a family is of.
pub open spec fn values_of(inputs: Inputs, family: int, key: int) -> Rows {
    sales_of(
        value_rows(
            inputs.sales[kind_of(family)],
            divisor_of(inputs.constants, kind_of(family)),
        ),
        key,
        year_of(inputs.constants, family),
    )
}

/// Whether the totals of every customer are right ones for the sales.
pub open spec fn are_right_totals(inputs: Inputs) -> bool {
    forall|key: int, family: int|
        0 <= key < key_count() && 0 <= family < 6 ==> is_right_total(
            #[trigger] year_total((inputs.totals_of)(key), family),
            values_of(inputs, family, key),
        )
}

pub open spec fn are_inputs(inputs: Inputs) -> bool {
    let (first_year, later_year) = (inputs.constants[0], second_year(inputs.constants));
    &&& are_plan_constants(inputs.constants)
    &&& constants_fit(inputs.constants)
    &&& are_customers(inputs.customers)
    &&& inputs.sales.len() == 3
    &&& inputs.other_sales.len() == 3
    &&& are_sales(inputs.sales[0], first_year, later_year)
    &&& are_sales(inputs.sales[1], first_year, later_year)
    &&& are_sales(inputs.sales[2], first_year, later_year)
    &&& are_other_sales(inputs.other_sales[0], first_year, later_year)
    &&& are_other_sales(inputs.other_sales[1], first_year, later_year)
    &&& are_other_sales(inputs.other_sales[2], first_year, later_year)
    &&& are_right_totals(inputs)
}

/// Which rows of the sales in stores the plan needs.
pub open spec fn store_needed(constants: Row) -> Expression {
    Expression::Or(
        seq![
            Expression::And(in_first_year(constants[0], constants[4], constants[5])),
            Expression::And(in_second_year(constants[0], constants[6], constants[7])),
            Expression::And(in_first_year(constants[0], constants[8], constants[9])),
            Expression::And(in_second_year(constants[0], constants[10], constants[11])),
            Expression::And(in_first_year(constants[0], constants[12], constants[13])),
            Expression::And(in_second_year(constants[0], constants[14], constants[15])),
        ],
    )
}

/// Which rows of the sales by catalog the plan needs.
pub open spec fn catalog_needed(constants: Row) -> Expression {
    Expression::Or(
        seq![
            Expression::And(in_second_year(constants[0], constants[19], constants[20])),
            Expression::And(in_first_year(constants[0], constants[21], constants[22])),
            Expression::And(in_second_year(constants[0], constants[23], constants[24])),
            Expression::And(in_first_year(constants[0], constants[25], constants[26])),
            Expression::And(in_second_year(constants[0], constants[27], constants[28])),
        ],
    )
}

/// Which rows of the sales on the web the plan needs.
pub open spec fn web_needed(constants: Row) -> Expression {
    Expression::Or(
        seq![
            Expression::And(in_second_year(constants[0], constants[32], constants[33])),
            Expression::And(in_first_year(constants[0], constants[34], constants[35])),
            Expression::And(in_second_year(constants[0], constants[36], constants[37])),
            Expression::And(in_first_year(constants[0], constants[38], constants[39])),
            Expression::And(in_second_year(constants[0], constants[40], constants[41])),
        ],
    )
}

/// Which rows of a kind of sale the plan needs.
pub open spec fn needed(constants: Row, kind: int) -> Expression {
    if kind == 0 {
        store_needed(constants)
    } else if kind == 1 {
        catalog_needed(constants)
    } else {
        web_needed(constants)
    }
}

/// Whether the plan keeps a total of a family: one of its conditions on the year of the family is
/// for this kind of sale, and for the first year the total is above the floor of that condition.
pub open spec fn is_needed(constants: Row, family: int) -> spec_fn(Value) -> bool {
    |total: Value|
        if family == 0 {
            ||| constants[5] == constants[2] && exceeds_value(total, constants[4])
            ||| constants[9] == constants[2] && exceeds_value(total, constants[8])
            ||| constants[13] == constants[2] && exceeds_value(total, constants[12])
        } else if family == 1 {
            constants[7] == constants[2] || constants[11] == constants[2] || constants[15]
                == constants[2]
        } else if family == 2 {
            ||| constants[22] == constants[17] && exceeds_value(total, constants[21])
            ||| constants[26] == constants[17] && exceeds_value(total, constants[25])
        } else if family == 3 {
            constants[20] == constants[17] || constants[24] == constants[17] || constants[28]
                == constants[17]
        } else if family == 4 {
            ||| constants[35] == constants[30] && exceeds_value(total, constants[34])
            ||| constants[39] == constants[30] && exceeds_value(total, constants[38])
        } else {
            constants[33] == constants[30] || constants[37] == constants[30] || constants[41]
                == constants[30]
        }
}

/// The rows of one kind of sale in one year.
pub open spec fn family_of(inputs: Inputs, family: int) -> Family {
    Family {
        is_present: has_year_row(
            inputs.customers,
            family_total(inputs, family),
            is_needed(inputs.constants, family),
        ),
        row_of: year_row_of(
            inputs.customers,
            year_of(inputs.constants, family),
            family_total(inputs, family),
            type_of(inputs.constants, kind_of(family)),
        ),
    }
}

pub open spec fn families_of(inputs: Inputs) -> Seq<Family> {
    seq![
        family_of(inputs, 0),
        family_of(inputs, 1),
        family_of(inputs, 2),
        family_of(inputs, 3),
        family_of(inputs, 4),
        family_of(inputs, 5),
    ]
}

/// The rows of all three kinds of sale, given the totals of each kind: for each customer and
/// year, the code, the names and the flag, the year, the total and the kind.
pub open spec fn year_rows(totals: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            union_all(
                union_all(
                    rows_of_type(totals[0], constants[2], constants[3], store_needed(constants)),
                    rows_of_type(
                        totals[1],
                        constants[17],
                        constants[18],
                        catalog_needed(constants),
                    ),
                ),
                rows_of_type(totals[2], constants[30], constants[31], web_needed(constants)),
            ),
            all_seven_columns(),
        ),
        all_seven_columns(),
    )
}

/// The second year is the one after the first, if there is a first one.
pub proof fn years_are_known(constants: Row)
    requires
        are_plan_constants(constants),
    ensures
        constants[0] == Value::Null ==> second_year(constants) == Value::Null,
        constants[0] is Integer ==> second_year(constants) is Integer && second_year(constants)
            != constants[0],
{
    if constants[0] is Integer {
        let first = constants[0]->Integer_0;
        year_after_is_the_following(first as i32);
    }
}

/// What the conditions on the sales in stores are for a row of them.
proof fn store_needed_is(row: Row, constants: Row)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        is_year_row(row),
        row[6] == constants[2],
    ensures
        passes_all(seq![store_needed(constants)], row) == ((is_year(row[4], constants[0])
            && is_needed(constants, 0)(row[5])) || (is_year(row[4], second_year(constants))
            && is_needed(constants, 1)(row[5]))),
{
    let operands = seq![
        Expression::And(in_first_year(constants[0], constants[4], constants[5])),
        Expression::And(in_second_year(constants[0], constants[6], constants[7])),
        Expression::And(in_first_year(constants[0], constants[8], constants[9])),
        Expression::And(in_second_year(constants[0], constants[10], constants[11])),
        Expression::And(in_first_year(constants[0], constants[12], constants[13])),
        Expression::And(in_second_year(constants[0], constants[14], constants[15])),
    ];
    let values = evaluate_operands(operands, row);
    years_are_known(constants);
    operands_are_evaluated(operands, row);
    first_year_conditions_are(row, constants[0], constants[4], constants[5]);
    second_year_conditions_are(row, constants[0], constants[6], constants[7]);
    first_year_conditions_are(row, constants[0], constants[8], constants[9]);
    second_year_conditions_are(row, constants[0], constants[10], constants[11]);
    first_year_conditions_are(row, constants[0], constants[12], constants[13]);
    second_year_conditions_are(row, constants[0], constants[14], constants[15]);
    assert(values[0] == evaluate(operands[0], row));
    assert(values[1] == evaluate(operands[1], row));
    assert(values[2] == evaluate(operands[2], row));
    assert(values[3] == evaluate(operands[3], row));
    assert(values[4] == evaluate(operands[4], row));
    assert(values[5] == evaluate(operands[5], row));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5);
        }
    }
    or_of_conditions(values);
    let holds = (is_year(row[4], constants[0]) && is_needed(constants, 0)(row[5])) || (is_year(
        row[4],
        second_year(constants),
    ) && is_needed(constants, 1)(row[5]));
    assert(seq![store_needed(constants)][0] == store_needed(constants));
    assert(passes_all(seq![store_needed(constants)], row) == is_true(or(values)));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]) || is_true(values[3])
            || is_true(values[4]) || is_true(values[5]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5);
    }
}

/// What the conditions on the sales by catalog are for a row of them.
proof fn catalog_needed_is(row: Row, constants: Row)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        is_year_row(row),
        row[6] == constants[17],
    ensures
        passes_all(seq![catalog_needed(constants)], row) == ((is_year(row[4], constants[0])
            && is_needed(constants, 2)(row[5])) || (is_year(row[4], second_year(constants))
            && is_needed(constants, 3)(row[5]))),
{
    let operands = seq![
        Expression::And(in_second_year(constants[0], constants[19], constants[20])),
        Expression::And(in_first_year(constants[0], constants[21], constants[22])),
        Expression::And(in_second_year(constants[0], constants[23], constants[24])),
        Expression::And(in_first_year(constants[0], constants[25], constants[26])),
        Expression::And(in_second_year(constants[0], constants[27], constants[28])),
    ];
    let values = evaluate_operands(operands, row);
    years_are_known(constants);
    operands_are_evaluated(operands, row);
    second_year_conditions_are(row, constants[0], constants[19], constants[20]);
    first_year_conditions_are(row, constants[0], constants[21], constants[22]);
    second_year_conditions_are(row, constants[0], constants[23], constants[24]);
    first_year_conditions_are(row, constants[0], constants[25], constants[26]);
    second_year_conditions_are(row, constants[0], constants[27], constants[28]);
    assert(values[0] == evaluate(operands[0], row));
    assert(values[1] == evaluate(operands[1], row));
    assert(values[2] == evaluate(operands[2], row));
    assert(values[3] == evaluate(operands[3], row));
    assert(values[4] == evaluate(operands[4], row));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        }
    }
    or_of_conditions(values);
    let holds = (is_year(row[4], constants[0]) && is_needed(constants, 2)(row[5])) || (is_year(
        row[4],
        second_year(constants),
    ) && is_needed(constants, 3)(row[5]));
    assert(seq![catalog_needed(constants)][0] == catalog_needed(constants));
    assert(passes_all(seq![catalog_needed(constants)], row) == is_true(or(values)));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]) || is_true(values[3])
            || is_true(values[4]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
    }
}

/// What the conditions on the sales on the web are for a row of them.
proof fn web_needed_is(row: Row, constants: Row)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        is_year_row(row),
        row[6] == constants[30],
    ensures
        passes_all(seq![web_needed(constants)], row) == ((is_year(row[4], constants[0])
            && is_needed(constants, 4)(row[5])) || (is_year(row[4], second_year(constants))
            && is_needed(constants, 5)(row[5]))),
{
    let operands = seq![
        Expression::And(in_second_year(constants[0], constants[32], constants[33])),
        Expression::And(in_first_year(constants[0], constants[34], constants[35])),
        Expression::And(in_second_year(constants[0], constants[36], constants[37])),
        Expression::And(in_first_year(constants[0], constants[38], constants[39])),
        Expression::And(in_second_year(constants[0], constants[40], constants[41])),
    ];
    let values = evaluate_operands(operands, row);
    years_are_known(constants);
    operands_are_evaluated(operands, row);
    second_year_conditions_are(row, constants[0], constants[32], constants[33]);
    first_year_conditions_are(row, constants[0], constants[34], constants[35]);
    second_year_conditions_are(row, constants[0], constants[36], constants[37]);
    first_year_conditions_are(row, constants[0], constants[38], constants[39]);
    second_year_conditions_are(row, constants[0], constants[40], constants[41]);
    assert(values[0] == evaluate(operands[0], row));
    assert(values[1] == evaluate(operands[1], row));
    assert(values[2] == evaluate(operands[2], row));
    assert(values[3] == evaluate(operands[3], row));
    assert(values[4] == evaluate(operands[4], row));
    assert(are_conditions(values)) by {
        assert forall|i: int| 0 <= i < values.len() implies #[trigger] values[i] is Boolean
            || values[i] == Value::Null by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        }
    }
    or_of_conditions(values);
    let holds = (is_year(row[4], constants[0]) && is_needed(constants, 4)(row[5])) || (is_year(
        row[4],
        second_year(constants),
    ) && is_needed(constants, 5)(row[5]));
    assert(seq![web_needed(constants)][0] == web_needed(constants));
    assert(passes_all(seq![web_needed(constants)], row) == is_true(or(values)));
    if holds {
        assert(is_true(values[0]) || is_true(values[1]) || is_true(values[2]) || is_true(values[3])
            || is_true(values[4]));
    }
    if is_true(or(values)) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
    }
}

/// What the conditions on the sales of a kind are for a row of them.
pub proof fn needed_is(row: Row, constants: Row, kind: int)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= kind < 3,
        is_year_row(row),
        row[6] == type_of(constants, kind),
    ensures
        passes_all(seq![needed(constants, kind)], row) == ((is_year(row[4], constants[0])
            && is_needed(constants, 2 * kind)(row[5])) || (is_year(row[4], second_year(constants))
            && is_needed(constants, 2 * kind + 1)(row[5]))),
{
    if kind == 0 {
        store_needed_is(row, constants);
    } else if kind == 1 {
        catalog_needed_is(row, constants);
    } else {
        web_needed_is(row, constants);
    }
}

/// What is known of a row that a customer has in one of the six families.
pub proof fn family_row_is_known(inputs: Inputs, family: int, key: int)
    requires
        are_inputs(inputs),
        0 <= family < 6,
        0 <= key < key_count(),
        (family_of(inputs, family).is_present)(key),
    ensures
        inputs.constants[0] is Integer,
        second_year(inputs.constants) is Integer,
        inputs.constants[0] != second_year(inputs.constants),
        has_customer(inputs.customers, key),
        ({
            let row = (family_of(inputs, family).row_of)(key);
            let customer = customer_of(inputs.customers, key);
            &&& is_year_row(row)
            &&& row[4] == year_of(inputs.constants, family)
            &&& row[5] == year_total((inputs.totals_of)(key), family).total
            &&& row[6] == type_of(inputs.constants, kind_of(family))
            &&& row[0] == customer[1] && row[1] == customer[2] && row[2] == customer[3]
            &&& row[3] == customer[4]
            &&& customer.len() == 8
            &&& row[0] matches Value::Text(code) && is_code_of(code, key)
        }),
{
    let constants = inputs.constants;
    let kind = kind_of(family);
    let total = year_total((inputs.totals_of)(key), family);
    assert(is_right_total(total, values_of(inputs, family, key)));
    assert(family_total(inputs, family)(key) == total);
    assert(total.has_sales);
    year_with_sales_is_wanted(
        inputs.sales[kind],
        divisor_of(constants, kind),
        constants[0],
        second_year(constants),
        key,
        year_of(constants, family),
    );
    years_are_known(constants);
    customer_is_alone(inputs.customers, key);
}

/// Right totals of all sales of one kind, of which the plan keeps the rows of two families.
proof fn find_totals_of_kind(inputs: Inputs, kind: int) -> (totals: Rows)
    requires
        are_inputs(inputs),
        0 <= kind < 3,
    ensures
        is_right_output(
            customer_sales(inputs.customers, inputs.sales[kind].add(inputs.other_sales[kind])),
            by_customer_and_year(),
            half_sums(divisor_of(inputs.constants, kind)),
            totals,
        ),
        rows_of_type(
            totals,
            type_of(inputs.constants, kind),
            checked_type_of(inputs.constants, kind),
            needed(inputs.constants, kind),
        ) == optional_rows(
            key_count(),
            family_of(inputs, 2 * kind).is_present,
            family_of(inputs, 2 * kind).row_of,
        ).add(
            optional_rows(
                key_count(),
                family_of(inputs, 2 * kind + 1).is_present,
                family_of(inputs, 2 * kind + 1).row_of,
            ),
        ),
{
    let constants = inputs.constants;
    let customers = inputs.customers;
    let (first_year, later_year) = (constants[0], second_year(constants));
    let (first, second) = (2 * kind, 2 * kind + 1);
    let (first_of, second_of) = (family_total(inputs, first), family_total(inputs, second));
    let (sale_type, divisor) = (type_of(constants, kind), divisor_of(constants, kind));
    let needed = needed(constants, kind);
    assert(kind_of(first) == kind && kind_of(second) == kind);
    assert(year_of(constants, first) == first_year && year_of(constants, second) == later_year);
    assert forall|key: int| 0 <= key < key_count() implies is_right_total(
        #[trigger] first_of(key),
        sales_of(value_rows(inputs.sales[kind], divisor), key, first_year),
    ) by {
        assert(is_right_total(
            year_total((inputs.totals_of)(key), first),
            values_of(inputs, first, key),
        ));
    }
    assert forall|key: int| 0 <= key < key_count() implies is_right_total(
        #[trigger] second_of(key),
        sales_of(value_rows(inputs.sales[kind], divisor), key, later_year),
    ) by {
        assert(is_right_total(
            year_total((inputs.totals_of)(key), second),
            values_of(inputs, second, key),
        ));
    }
    let others = find_year_totals(
        customers,
        inputs.sales[kind],
        inputs.other_sales[kind],
        divisor,
        first_year,
        later_year,
        first_of,
        second_of,
    );
    years_are_known(constants);
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, first_of)(
            key,
        ) implies passes_all(seq![needed], year_row_of(customers, first_year, first_of, sale_type)(key))
        == is_needed(constants, first)(first_of(key).total) by {
        let row = year_row_of(customers, first_year, first_of, sale_type)(key);
        family_total_is_known(inputs, first, key);
        needed_is(row, constants, kind);
    }
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] has_year_total(customers, second_of)(
            key,
        ) implies passes_all(
        seq![needed],
        year_row_of(customers, later_year, second_of, sale_type)(key),
    ) == is_needed(constants, second)(second_of(key).total) by {
        let row = year_row_of(customers, later_year, second_of, sale_type)(key);
        family_total_is_known(inputs, second, key);
        needed_is(row, constants, kind);
    }
    assert forall|total: Row| #[trigger] others.count(total) > 0 implies total.len() == 9
        && !passes_all(seq![needed], year_row_of_total(total, sale_type)) by {
        assert(is_other_total(total, first_year, later_year));
        needed_is(year_row_of_total(total, sale_type), constants, kind);
    }
    rows_of_type_by_key(
        customers,
        first_year,
        later_year,
        first_of,
        second_of,
        others,
        sale_type,
        needed,
        is_needed(constants, first),
        is_needed(constants, second),
    );
    optional_rows(
        key_count(),
        has_year_total(customers, first_of),
        year_total_of(customers, first_year, first_of),
    ).add(
        optional_rows(
            key_count(),
            has_year_total(customers, second_of),
            year_total_of(customers, later_year, second_of),
        ),
    ).add(others)
}

/// What is known of the total of a family for a customer with sales: the years are known, and
/// the total is a float or NULL.
proof fn family_total_is_known(inputs: Inputs, family: int, key: int)
    requires
        are_inputs(inputs),
        0 <= family < 6,
        0 <= key < key_count(),
        year_total((inputs.totals_of)(key), family).has_sales,
    ensures
        inputs.constants[0] is Integer,
        second_year(inputs.constants) is Integer,
        inputs.constants[0] != second_year(inputs.constants),
        is_total(year_total((inputs.totals_of)(key), family).total),
{
    let constants = inputs.constants;
    let kind = kind_of(family);
    let total = year_total((inputs.totals_of)(key), family);
    assert(is_right_total(total, values_of(inputs, family, key)));
    year_with_sales_is_wanted(
        inputs.sales[kind],
        divisor_of(constants, kind),
        constants[0],
        second_year(constants),
        key,
        year_of(constants, family),
    );
    years_are_known(constants);
}

/// The rows of six families, written out.
proof fn rows_of_six_families(count: nat, families: Seq<Family>)
    requires
        families.len() == 6,
    ensures
        rows_of_families(count, families) == optional_rows(
            count,
            families[0].is_present,
            families[0].row_of,
        ).add(optional_rows(count, families[1].is_present, families[1].row_of)).add(
            optional_rows(count, families[2].is_present, families[2].row_of).add(
                optional_rows(count, families[3].is_present, families[3].row_of),
            ),
        ).add(
            optional_rows(count, families[4].is_present, families[4].row_of).add(
                optional_rows(count, families[5].is_present, families[5].row_of),
            ),
        ),
{
    let rows_of = |family: int|
        optional_rows(count, families[family].is_present, families[family].row_of);
    let five = families.drop_last();
    let four = five.drop_last();
    let three = four.drop_last();
    let two = three.drop_last();
    let one = two.drop_last();
    assert(one.drop_last().len() == 0);
    assert(rows_of_families(count, one.drop_last()) =~= Multiset::<Row>::empty());
    assert(rows_of_families(count, one) =~= rows_of(0));
    assert(rows_of_families(count, two) == rows_of_families(count, one).add(rows_of(1)));
    assert(rows_of_families(count, three) == rows_of_families(count, two).add(rows_of(2)));
    assert(rows_of_families(count, four) == rows_of_families(count, three).add(rows_of(3)));
    assert(rows_of_families(count, five) == rows_of_families(count, four).add(rows_of(4)));
    assert(rows_of_families(count, families) == rows_of_families(count, five).add(rows_of(5)));
    assert(rows_of_families(count, families) =~= rows_of(0).add(rows_of(1)).add(
        rows_of(2).add(rows_of(3)),
    ).add(rows_of(4).add(rows_of(5))));
}

/// Right totals of all sales of each kind, of which the plan keeps the rows of the six families.
pub proof fn find_totals(inputs: Inputs) -> (totals: Seq<Rows>)
    requires
        are_inputs(inputs),
    ensures
        totals.len() == 3,
        forall|kind: int|
            0 <= kind < 3 ==> is_right_output(
                customer_sales(
                    inputs.customers,
                    inputs.sales[kind].add(inputs.other_sales[kind]),
                ),
                by_customer_and_year(),
                half_sums(divisor_of(inputs.constants, kind)),
                #[trigger] totals[kind],
            ),
        year_rows(totals, inputs.constants) == rows_of_families(key_count(), families_of(inputs)),
{
    let count = key_count();
    let constants = inputs.constants;
    let families = families_of(inputs);
    let columns = all_seven_columns();
    let store_totals = find_totals_of_kind(inputs, 0);
    let catalog_totals = find_totals_of_kind(inputs, 1);
    let web_totals = find_totals_of_kind(inputs, 2);
    let totals = seq![store_totals, catalog_totals, web_totals];
    let rows_of = |family: int|
        optional_rows(count, families[family].is_present, families[family].row_of);
    assert forall|family: int| 0 <= family < 6 implies project(#[trigger] rows_of(family), columns)
        == rows_of(family) by {
        let (is_present, row_of) = (families[family].is_present, families[family].row_of);
        assert(families[family] == family_of(inputs, family));
        assert forall|key: int| 0 <= key < count && #[trigger] is_present(key) implies row_of(key)
            == evaluate_each(columns, row_of(key)) by {
            family_row_is_known(inputs, family, key);
            seven_columns_are_the_row(row_of(key));
        }
        project_optional_rows(count, is_present, row_of, columns, row_of);
    }
    assert(project(rows_of(0), columns) == rows_of(0));
    assert(project(rows_of(1), columns) == rows_of(1));
    assert(project(rows_of(2), columns) == rows_of(2));
    assert(project(rows_of(3), columns) == rows_of(3));
    assert(project(rows_of(4), columns) == rows_of(4));
    assert(project(rows_of(5), columns) == rows_of(5));
    let store_rows = rows_of(0).add(rows_of(1));
    let catalog_rows = rows_of(2).add(rows_of(3));
    let web_rows = rows_of(4).add(rows_of(5));
    project_both(rows_of(0), rows_of(1), columns);
    project_both(rows_of(2), rows_of(3), columns);
    project_both(rows_of(4), rows_of(5), columns);
    project_both(store_rows, catalog_rows, columns);
    project_both(store_rows.add(catalog_rows), web_rows, columns);
    rows_of_six_families(count, families);
    assert(rows_of_type(totals[0], constants[2], constants[3], store_needed(constants))
        == store_rows);
    assert(rows_of_type(totals[1], constants[17], constants[18], catalog_needed(constants))
        == catalog_rows);
    assert(rows_of_type(totals[2], constants[30], constants[31], web_needed(constants))
        == web_rows);
    totals
}

/// The rows of the second year of one kind of sale are those of one family.
pub proof fn second_year_rows_of_family(inputs: Inputs, family: int, step: Value, sale_type: Value)
    requires
        are_inputs(inputs),
        family == 1 || family == 3 || family == 5,
        step == Value::Integer(1),
        sale_type == type_of(inputs.constants, kind_of(family)),
    ensures
        filter(
            rows_of_families(key_count(), families_of(inputs)),
            in_second_year(inputs.constants[0], step, sale_type),
        ) == optional_rows(
            key_count(),
            family_of(inputs, family).is_present,
            family_of(inputs, family).row_of,
        ),
{
    let constants = inputs.constants;
    let families = families_of(inputs);
    let conditions = in_second_year(constants[0], step, sale_type);
    years_are_known(constants);
    assert forall|other: int, key: int|
        #![trigger (families[other].is_present)(key)]
        0 <= other < families.len() && other != family && 0 <= key < key_count() && (
        families[other].is_present)(key) implies !passes_all(
        conditions,
        (families[other].row_of)(key),
    ) by {
        assert(families[other] == family_of(inputs, other));
        family_row_is_known(inputs, other, key);
        second_year_conditions_are((families[other].row_of)(key), constants[0], step, sale_type);
    }
    assert(families[family] == family_of(inputs, family));
    let passes = families[family].is_present;
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    families[family].is_present)(key) && passes_all(conditions, (families[family].row_of)(key))) by {
        if passes(key) {
            family_row_is_known(inputs, family, key);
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
pub proof fn first_year_rows_of_family(
    inputs: Inputs,
    family: int,
    floor: Value,
    sale_type: Value,
    passes: spec_fn(int) -> bool,
)
    requires
        are_inputs(inputs),
        family == 0 || family == 2 || family == 4,
        floor is Float,
        sale_type == type_of(inputs.constants, kind_of(family)),
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] passes(key) == ((family_of(
                inputs,
                family,
            ).is_present)(key) && exceeds_value(
                year_total((inputs.totals_of)(key), family).total,
                floor,
            )),
    ensures
        filter(
            rows_of_families(key_count(), families_of(inputs)),
            in_first_year(inputs.constants[0], floor, sale_type),
        ) == optional_rows(key_count(), passes, family_of(inputs, family).row_of),
{
    let constants = inputs.constants;
    let families = families_of(inputs);
    let conditions = in_first_year(constants[0], floor, sale_type);
    years_are_known(constants);
    assert forall|other: int, key: int|
        #![trigger (families[other].is_present)(key)]
        0 <= other < families.len() && other != family && 0 <= key < key_count() && (
        families[other].is_present)(key) implies !passes_all(
        conditions,
        (families[other].row_of)(key),
    ) by {
        assert(families[other] == family_of(inputs, other));
        family_row_is_known(inputs, other, key);
        first_year_conditions_are((families[other].row_of)(key), constants[0], floor, sale_type);
    }
    assert(families[family] == family_of(inputs, family));
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] passes(key) == ((
    families[family].is_present)(key) && passes_all(conditions, (families[family].row_of)(key))) by {
        if (families[family].is_present)(key) {
            family_row_is_known(inputs, family, key);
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

} // verus!
