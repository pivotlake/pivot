//! The customers that the plan returns: those whose sales by catalog grew more from the first year
//! to the second than their sales in stores, and more than their sales on the web. The plan
//! finds them by joining the rows of the six families, one after the other.

use super::conditions::{
    column_is_compared_with_constant, exceeds, exceeds_value, is_true, operands_are_evaluated,
};
use super::keyed_rows::{optional_rows, project_optional_rows, rows_of_families};
use super::six_families::{
    CustomerTotals, Inputs, are_inputs, families_of, family_of, family_row_is_known,
    first_year_rows_of_family, is_needed, kind_of, second_year_rows_of_family, type_of,
    year_total,
};
use super::year_rows::{
    has_same_code, in_first_year, in_second_year, join_on_code_and_read, starts_with_code,
};
use super::year_totals::{are_customers, customer_is_alone, customer_of, has_customer, key_count};
use sql_semantics::facts::joined_rows::join;
use sql_semantics::sql::expression::{
    CompareType, Expression, choose_case, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The code, the names, the flag and the total.
pub open spec fn name_and_total() -> Seq<Expression> {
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

/// The six values of the left row, and the total of the right one.
pub open spec fn one_more_total_columns() -> Seq<Expression> {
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

/// The code, the names, the flag and the totals of both years by catalog.
pub open spec fn catalog_pair_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(6),
        Expression::Column(8),
    ]
}

/// The code, the names, the flag, and a code and a total of the web.
pub open spec fn web_pair_columns() -> Seq<Expression> {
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

/// One total divided by another.
pub open spec fn quotient(later_column: int, first_column: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(later_column)),
        operator: ArithmeticOperator::Divide,
        right: Box::new(Expression::Column(first_column)),
        result: NumberType::Double,
    }
}

/// `CASE WHEN first > floor THEN later / first ELSE NULL END`
pub open spec fn growth(first_column: int, later_column: int, floor: Value) -> Expression {
    Expression::Case {
        conditions: seq![
            exceeds(Expression::Column(first_column), Expression::Constant(floor)),
        ],
        results: seq![quotient(later_column, first_column)],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

/// Whether the totals in the first two columns grew more than those in the other two.
pub open spec fn grows_more(
    first_column: int,
    later_column: int,
    floor: Value,
    other_first_column: int,
    other_later_column: int,
    other_floor: Value,
) -> Expression {
    Expression::Compare {
        left: Box::new(growth(first_column, later_column, floor)),
        compare_type: CompareType::Greater,
        right: Box::new(growth(other_first_column, other_later_column, other_floor)),
    }
}

/// The customers that the plan returns, given the rows of all kinds of sale.
pub open spec fn growing_customers(year_rows: Rows, constants: Row) -> Rows {
    let later_store = project(
        filter(year_rows, in_second_year(constants[0], constants[42], constants[43])),
        name_and_total(),
    );
    let first_store = project(
        filter(year_rows, in_first_year(constants[0], constants[44], constants[45])),
        code_and_total(),
    );
    let first_catalog = project(
        filter(year_rows, in_first_year(constants[0], constants[46], constants[47])),
        code_and_total(),
    );
    let later_catalog = project(
        filter(year_rows, in_second_year(constants[0], constants[48], constants[49])),
        code_and_total(),
    );
    let first_web = project(
        filter(year_rows, in_first_year(constants[0], constants[52], constants[53])),
        code_and_total(),
    );
    let later_web = project(
        filter(year_rows, in_second_year(constants[0], constants[54], constants[55])),
        code_and_total(),
    );
    let store_pairs = project(
        filter(product(later_store, first_store), seq![has_same_code(5)]),
        store_pair_columns(),
    );
    let store_and_catalog = project(
        filter(product(store_pairs, first_catalog), seq![has_same_code(6)]),
        one_more_total_columns(),
    );
    let catalog_pairs = project(
        filter(
            product(store_and_catalog, later_catalog),
            seq![has_same_code(7), grows_more(6, 8, constants[50], 5, 4, constants[51])],
        ),
        catalog_pair_columns(),
    );
    let catalog_and_web = project(
        filter(product(catalog_pairs, first_web), seq![has_same_code(6)]),
        one_more_total_columns(),
    );
    project(
        project(
            filter(
                product(catalog_and_web, later_web),
                seq![has_same_code(7), grows_more(4, 5, constants[56], 6, 8, constants[57])],
            ),
            web_pair_columns(),
        ),
        name_columns(),
    )
}

/// How much the total grew from the first year, or NULL if the first total is not above `floor`.
pub open spec fn growth_of(later: Value, first: Value, floor: Value) -> Value {
    if exceeds_value(first, floor) {
        calculate(later, ArithmeticOperator::Divide, first, NumberType::Double)
    } else {
        Value::Null
    }
}

/// Whether the sales by catalog grew more than those in stores.
pub open spec fn catalog_outgrows_stores(totals: CustomerTotals, constants: Row) -> bool {
    is_true(
        compare(
            growth_of(totals.catalog_second.total, totals.catalog_first.total, constants[50]),
            CompareType::Greater,
            growth_of(totals.store_second.total, totals.store_first.total, constants[51]),
        ),
    )
}

/// Whether the sales by catalog grew more than those on the web.
pub open spec fn catalog_outgrows_web(totals: CustomerTotals, constants: Row) -> bool {
    is_true(
        compare(
            growth_of(totals.catalog_second.total, totals.catalog_first.total, constants[56]),
            CompareType::Greater,
            growth_of(totals.web_second.total, totals.web_first.total, constants[57]),
        ),
    )
}

/// Whether a customer has a total of a family that the plan keeps.
pub open spec fn has_needed_total(totals: CustomerTotals, constants: Row, family: int) -> bool {
    year_total(totals, family).has_sales && is_needed(constants, family)(
        year_total(totals, family).total,
    )
}

/// Whether the plan returns a customer with these totals.
pub open spec fn is_growing(totals: CustomerTotals, constants: Row) -> bool {
    &&& has_needed_total(totals, constants, 0)
    &&& has_needed_total(totals, constants, 1)
    &&& has_needed_total(totals, constants, 2)
    &&& has_needed_total(totals, constants, 3)
    &&& has_needed_total(totals, constants, 4)
    &&& has_needed_total(totals, constants, 5)
    &&& exceeds_value(totals.store_first.total, constants[44])
    &&& exceeds_value(totals.catalog_first.total, constants[46])
    &&& exceeds_value(totals.web_first.total, constants[52])
    &&& catalog_outgrows_stores(totals, constants)
    &&& catalog_outgrows_web(totals, constants)
}

pub open spec fn is_growing_key(inputs: Inputs) -> spec_fn(int) -> bool {
    |key: int|
        has_customer(inputs.customers, key) && is_growing(
            (inputs.totals_of)(key),
            inputs.constants,
        )
}

/// The code, the names and the flag of each customer.
pub open spec fn name_of(customers: Rows) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(customers, key);
            seq![customer[1], customer[2], customer[3], customer[4]]
        }
}

/// The total of a customer in a family.
pub open spec fn total_of(inputs: Inputs, family: int, key: int) -> Value {
    year_total((inputs.totals_of)(key), family).total
}

/// The code of each customer and its total in a family.
pub open spec fn code_and_total_of(inputs: Inputs, family: int) -> spec_fn(int) -> Row {
    |key: int| seq![customer_of(inputs.customers, key)[1], total_of(inputs, family, key)]
}

/// Whether a customer has a row of a family of the first year with a total above `floor`.
pub open spec fn has_first(inputs: Inputs, family: int, floor: Value) -> spec_fn(int) -> bool {
    |key: int|
        (family_of(inputs, family).is_present)(key) && exceeds_value(
            total_of(inputs, family, key),
            floor,
        )
}

/// The code, the names, the flag and the total of the second year in stores.
pub open spec fn later_store_of(inputs: Inputs) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(inputs.customers, key);
            seq![customer[1], customer[2], customer[3], customer[4], total_of(inputs, 1, key)]
        }
}

pub open spec fn has_store_pair(inputs: Inputs) -> spec_fn(int) -> bool {
    |key: int|
        (family_of(inputs, 1).is_present)(key) && has_first(inputs, 0, inputs.constants[44])(key)
}

/// The same, and the total of the first year in stores.
pub open spec fn store_pair_of(inputs: Inputs) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(inputs.customers, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                total_of(inputs, 1, key),
                total_of(inputs, 0, key),
            ]
        }
}

pub open spec fn has_store_and_catalog(inputs: Inputs) -> spec_fn(int) -> bool {
    |key: int| has_store_pair(inputs)(key) && has_first(inputs, 2, inputs.constants[46])(key)
}

/// The same, and the total of the first year by catalog.
pub open spec fn store_and_catalog_of(inputs: Inputs) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(inputs.customers, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                total_of(inputs, 1, key),
                total_of(inputs, 0, key),
                total_of(inputs, 2, key),
            ]
        }
}

pub open spec fn has_catalog_pair(inputs: Inputs) -> spec_fn(int) -> bool {
    |key: int|
        has_store_and_catalog(inputs)(key) && (family_of(inputs, 3).is_present)(key)
            && catalog_outgrows_stores((inputs.totals_of)(key), inputs.constants)
}

/// The code, the names, the flag and the totals of both years by catalog.
pub open spec fn catalog_pair_of(inputs: Inputs) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(inputs.customers, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                total_of(inputs, 2, key),
                total_of(inputs, 3, key),
            ]
        }
}

pub open spec fn has_catalog_and_web(inputs: Inputs) -> spec_fn(int) -> bool {
    |key: int| has_catalog_pair(inputs)(key) && has_first(inputs, 4, inputs.constants[52])(key)
}

/// The same, and the total of the first year on the web.
pub open spec fn catalog_and_web_of(inputs: Inputs) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(inputs.customers, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                total_of(inputs, 2, key),
                total_of(inputs, 3, key),
                total_of(inputs, 4, key),
            ]
        }
}

proof fn quotient_is(row: Row, later_column: int, first_column: int)
    ensures
        evaluate(quotient(later_column, first_column), row) == calculate(
            row[later_column],
            ArithmeticOperator::Divide,
            row[first_column],
            NumberType::Double,
        ),
{
    reveal_with_fuel(evaluate, 2);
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

pub proof fn growth_is(row: Row, first_column: int, later_column: int, floor: Value)
    ensures
        evaluate(growth(first_column, later_column, floor), row) == growth_of(
            row[later_column],
            row[first_column],
            floor,
        ),
{
    let condition = exceeds(Expression::Column(first_column), Expression::Constant(floor));
    let result = quotient(later_column, first_column);
    let otherwise = Expression::Constant(Value::Null);
    let conditions = evaluate_operands(seq![condition], row);
    let results = evaluate_operands(seq![result], row);
    operands_are_evaluated(seq![condition], row);
    operands_are_evaluated(seq![result], row);
    column_is_compared_with_constant(first_column, CompareType::Greater, floor, row);
    quotient_is(row, later_column, first_column);
    assert(seq![condition][0] == condition);
    assert(seq![result][0] == result);
    assert(conditions =~= seq![compare(row[first_column], CompareType::Greater, floor)]);
    assert(results =~= seq![evaluate(result, row)]);
    assert(evaluate(otherwise, row) == Value::Null);
    one_case_is_chosen(conditions[0], results[0], Value::Null);
    assert(growth(first_column, later_column, floor) == Expression::Case {
        conditions: seq![condition],
        results: seq![result],
        otherwise: Box::new(otherwise),
    });
    assert(evaluate(growth(first_column, later_column, floor), row) == choose_case(
        conditions,
        results,
        evaluate(otherwise, row),
    ));
}

/// What a comparison of two growths is on a row.
proof fn grows_more_is(
    row: Row,
    first_column: int,
    later_column: int,
    floor: Value,
    other_first_column: int,
    other_later_column: int,
    other_floor: Value,
)
    ensures
        passes_all(
            seq![
                grows_more(
                    first_column,
                    later_column,
                    floor,
                    other_first_column,
                    other_later_column,
                    other_floor,
                ),
            ],
            row,
        ) == is_true(
            compare(
                growth_of(row[later_column], row[first_column], floor),
                CompareType::Greater,
                growth_of(row[other_later_column], row[other_first_column], other_floor),
            ),
        ),
{
    let condition = grows_more(
        first_column,
        later_column,
        floor,
        other_first_column,
        other_later_column,
        other_floor,
    );
    growth_is(row, first_column, later_column, floor);
    growth_is(row, other_first_column, other_later_column, other_floor);
    assert(evaluate(condition, row) == compare(
        growth_of(row[later_column], row[first_column], floor),
        CompareType::Greater,
        growth_of(row[other_later_column], row[other_first_column], other_floor),
    ));
    passes_one_condition(condition, row);
}

/// A row that passes the only condition of a list passes the list.
proof fn passes_one_condition(condition: Expression, row: Row)
    ensures
        passes_all(seq![condition], row) == is_true(evaluate(condition, row)),
{
    assert(seq![condition][0] == condition);
}

proof fn name_and_total_are_read(row: Row)
    requires
        row.len() == 7,
    ensures
        evaluate_each(name_and_total(), row) == seq![row[0], row[1], row[2], row[3], row[5]],
{
    assert(evaluate_each(name_and_total(), row) =~= seq![row[0], row[1], row[2], row[3], row[5]]);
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
proof fn later_store_rows(inputs: Inputs)
    requires
        are_inputs(inputs),
    ensures
        project(
            filter(
                rows_of_families(key_count(), families_of(inputs)),
                in_second_year(
                    inputs.constants[0],
                    inputs.constants[42],
                    inputs.constants[43],
                ),
            ),
            name_and_total(),
        ) == optional_rows(
            key_count(),
            family_of(inputs, 1).is_present,
            later_store_of(inputs),
        ),
{
    let constants = inputs.constants;
    let family = family_of(inputs, 1);
    let read_of = later_store_of(inputs);
    second_year_rows_of_family(inputs, 1, constants[42], constants[43]);
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] (family.is_present)(key) implies read_of(key)
        == evaluate_each(name_and_total(), (family.row_of)(key)) by {
        family_row_is_known(inputs, 1, key);
        name_and_total_are_read((family.row_of)(key));
    }
    project_optional_rows(
        key_count(),
        family.is_present,
        family.row_of,
        name_and_total(),
        read_of,
    );
}

/// The rows of the second year of another kind of sale that the plan joins.
proof fn later_rows(inputs: Inputs, family: int, step: Value, sale_type: Value)
    requires
        are_inputs(inputs),
        family == 3 || family == 5,
        step == Value::Integer(1),
        sale_type == type_of(inputs.constants, kind_of(family)),
    ensures
        project(
            filter(
                rows_of_families(key_count(), families_of(inputs)),
                in_second_year(inputs.constants[0], step, sale_type),
            ),
            code_and_total(),
        ) == optional_rows(
            key_count(),
            family_of(inputs, family).is_present,
            code_and_total_of(inputs, family),
        ),
{
    let rows = family_of(inputs, family);
    let read_of = code_and_total_of(inputs, family);
    second_year_rows_of_family(inputs, family, step, sale_type);
    assert forall|key: int|
        0 <= key < key_count() && #[trigger] (rows.is_present)(key) implies read_of(key)
        == evaluate_each(code_and_total(), (rows.row_of)(key)) by {
        family_row_is_known(inputs, family, key);
        code_and_total_are_read((rows.row_of)(key));
    }
    project_optional_rows(key_count(), rows.is_present, rows.row_of, code_and_total(), read_of);
}

/// The rows of the first year of a kind of sale that the plan joins.
proof fn first_rows(inputs: Inputs, family: int, floor: Value, sale_type: Value)
    requires
        are_inputs(inputs),
        family == 0 || family == 2 || family == 4,
        floor is Float,
        sale_type == type_of(inputs.constants, kind_of(family)),
    ensures
        project(
            filter(
                rows_of_families(key_count(), families_of(inputs)),
                in_first_year(inputs.constants[0], floor, sale_type),
            ),
            code_and_total(),
        ) == optional_rows(
            key_count(),
            has_first(inputs, family, floor),
            code_and_total_of(inputs, family),
        ),
{
    let rows = family_of(inputs, family);
    let passes = has_first(inputs, family, floor);
    let read_of = code_and_total_of(inputs, family);
    first_year_rows_of_family(inputs, family, floor, sale_type, passes);
    assert forall|key: int| 0 <= key < key_count() && #[trigger] passes(key) implies read_of(key)
        == evaluate_each(code_and_total(), (rows.row_of)(key)) by {
        family_row_is_known(inputs, family, key);
        code_and_total_are_read((rows.row_of)(key));
    }
    project_optional_rows(key_count(), passes, rows.row_of, code_and_total(), read_of);
}

/// The rows of a customer that the plan joins have their lengths, and start with its code.
proof fn joined_rows_are_known(inputs: Inputs, key: int)
    requires
        are_customers(inputs.customers),
        0 <= key < key_count(),
        has_customer(inputs.customers, key),
    ensures
        later_store_of(inputs)(key).len() == 5,
        starts_with_code(later_store_of(inputs)(key), key),
        store_pair_of(inputs)(key).len() == 6,
        starts_with_code(store_pair_of(inputs)(key), key),
        store_and_catalog_of(inputs)(key).len() == 7,
        starts_with_code(store_and_catalog_of(inputs)(key), key),
        catalog_pair_of(inputs)(key).len() == 6,
        starts_with_code(catalog_pair_of(inputs)(key), key),
        catalog_and_web_of(inputs)(key).len() == 7,
        starts_with_code(catalog_and_web_of(inputs)(key), key),
        forall|family: int|
            code_and_total_of(inputs, family)(key).len() == 2 && starts_with_code(
                #[trigger] code_and_total_of(inputs, family)(key),
                key,
            ),
{
    customer_is_alone(inputs.customers, key);
}

/// A customer with a row of a family is a customer.
proof fn family_has_a_customer(inputs: Inputs, family: int, key: int)
    requires
        (family_of(inputs, family).is_present)(key),
    ensures
        has_customer(inputs.customers, key),
{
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

proof fn one_more_total_is_read(left: Row, right: Row)
    requires
        left.len() == 6,
        right.len() == 2,
    ensures
        evaluate_each(one_more_total_columns(), left + right) == seq![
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
    assert(evaluate_each(one_more_total_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        right[1],
    ]);
}

proof fn catalog_pair_is_read(left: Row, right: Row)
    requires
        left.len() == 7,
        right.len() == 2,
    ensures
        evaluate_each(catalog_pair_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[6],
            right[1],
        ],
        (left + right)[4] == left[4],
        (left + right)[5] == left[5],
        (left + right)[6] == left[6],
        (left + right)[8] == right[1],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[6] == left[6] && pair[8] == right[1]);
    assert(evaluate_each(catalog_pair_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[6],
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
            evaluate_each(web_pair_columns(), left + right),
        ) == seq![left[0], left[1], left[2], left[3]],
        (left + right)[4] == left[4],
        (left + right)[5] == left[5],
        (left + right)[6] == left[6],
        (left + right)[8] == right[1],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[7] == right[0] && pair[8] == right[1]);
    let last = evaluate_each(web_pair_columns(), pair);
    assert(last =~= seq![left[0], left[1], left[2], left[3], right[0], right[1]]);
    assert(evaluate_each(name_columns(), last) =~= seq![left[0], left[1], left[2], left[3]]);
}

/// A customer with rows that the plan joins is a customer.
proof fn joined_key_has_a_customer(inputs: Inputs, key: int)
    ensures
        (family_of(inputs, 1).is_present)(key) ==> has_customer(inputs.customers, key),
        has_store_pair(inputs)(key) ==> has_customer(inputs.customers, key),
        has_store_and_catalog(inputs)(key) ==> has_customer(inputs.customers, key),
        has_catalog_pair(inputs)(key) ==> has_customer(inputs.customers, key),
        has_catalog_and_web(inputs)(key) ==> has_customer(inputs.customers, key),
{
    if has_catalog_and_web(inputs)(key) {
        assert(has_catalog_pair(inputs)(key));
    }
    if has_catalog_pair(inputs)(key) {
        assert(has_store_and_catalog(inputs)(key));
    }
    if has_store_and_catalog(inputs)(key) {
        assert(has_store_pair(inputs)(key));
    }
    if has_store_pair(inputs)(key) {
        assert((family_of(inputs, 1).is_present)(key));
    }
    if (family_of(inputs, 1).is_present)(key) {
        family_has_a_customer(inputs, 1, key);
    }
}

/// What the plan reads of the two rows that a customer has for stores.
proof fn store_pair_is_known(inputs: Inputs, key: int)
    ensures
        store_pair_of(inputs)(key) == evaluate_each(
            store_pair_columns(),
            later_store_of(inputs)(key) + code_and_total_of(inputs, 0)(key),
        ),
{
    let (left, right) = (later_store_of(inputs)(key), code_and_total_of(inputs, 0)(key));
    store_pair_is_read(left, right);
    assert(store_pair_of(inputs)(key) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        right[1],
    ]);
}

/// What the plan reads of these and the row of the first year by catalog.
proof fn store_and_catalog_is_known(inputs: Inputs, key: int)
    ensures
        store_and_catalog_of(inputs)(key) == evaluate_each(
            one_more_total_columns(),
            store_pair_of(inputs)(key) + code_and_total_of(inputs, 2)(key),
        ),
{
    let (left, right) = (store_pair_of(inputs)(key), code_and_total_of(inputs, 2)(key));
    one_more_total_is_read(left, right);
    assert(store_and_catalog_of(inputs)(key) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        right[1],
    ]);
}

/// What the plan checks and reads of these and the row of the second year by catalog.
proof fn catalog_pair_is_known(inputs: Inputs, key: int)
    ensures
        ({
            let row = store_and_catalog_of(inputs)(key) + code_and_total_of(inputs, 3)(key);
            &&& catalog_pair_of(inputs)(key) == evaluate_each(catalog_pair_columns(), row)
            &&& passes_all(
                seq![grows_more(6, 8, inputs.constants[50], 5, 4, inputs.constants[51])],
                row,
            ) == catalog_outgrows_stores((inputs.totals_of)(key), inputs.constants)
        }),
{
    let (left, right) = (store_and_catalog_of(inputs)(key), code_and_total_of(inputs, 3)(key));
    let row = left + right;
    catalog_pair_is_read(left, right);
    assert(catalog_pair_of(inputs)(key) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[6],
        right[1],
    ]);
    grows_more_is(row, 6, 8, inputs.constants[50], 5, 4, inputs.constants[51]);
    assert(row[4] == total_of(inputs, 1, key) && row[5] == total_of(inputs, 0, key));
    assert(row[6] == total_of(inputs, 2, key) && row[8] == total_of(inputs, 3, key));
}

/// What the plan reads of the catalog rows and the row of the first year on the web.
proof fn catalog_and_web_is_known(inputs: Inputs, key: int)
    ensures
        catalog_and_web_of(inputs)(key) == evaluate_each(
            one_more_total_columns(),
            catalog_pair_of(inputs)(key) + code_and_total_of(inputs, 4)(key),
        ),
{
    let (left, right) = (catalog_pair_of(inputs)(key), code_and_total_of(inputs, 4)(key));
    one_more_total_is_read(left, right);
    assert(catalog_and_web_of(inputs)(key) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        right[1],
    ]);
}

/// What the plan checks and reads of these and the row of the second year on the web.
proof fn names_are_known(inputs: Inputs, key: int)
    ensures
        ({
            let row = catalog_and_web_of(inputs)(key) + code_and_total_of(inputs, 5)(key);
            &&& name_of(inputs.customers)(key) == evaluate_each(
                name_columns(),
                evaluate_each(web_pair_columns(), row),
            )
            &&& passes_all(
                seq![grows_more(4, 5, inputs.constants[56], 6, 8, inputs.constants[57])],
                row,
            ) == catalog_outgrows_web((inputs.totals_of)(key), inputs.constants)
        }),
{
    let (left, right) = (catalog_and_web_of(inputs)(key), code_and_total_of(inputs, 5)(key));
    let row = left + right;
    names_are_read(left, right);
    assert(name_of(inputs.customers)(key) =~= seq![left[0], left[1], left[2], left[3]]);
    grows_more_is(row, 4, 5, inputs.constants[56], 6, 8, inputs.constants[57]);
    assert(row[4] == total_of(inputs, 2, key) && row[5] == total_of(inputs, 3, key));
    assert(row[6] == total_of(inputs, 4, key) && row[8] == total_of(inputs, 5, key));
}

/// The customers with a row for both years in stores.
proof fn store_pairs_by_key(inputs: Inputs)
    requires
        are_customers(inputs.customers),
    ensures
        project(
            join(
                optional_rows(
                    key_count(),
                    family_of(inputs, 1).is_present,
                    later_store_of(inputs),
                ),
                optional_rows(
                    key_count(),
                    has_first(inputs, 0, inputs.constants[44]),
                    code_and_total_of(inputs, 0),
                ),
                seq![has_same_code(5)],
            ),
            store_pair_columns(),
        ) == optional_rows(key_count(), has_store_pair(inputs), store_pair_of(inputs)),
{
    let count = key_count();
    let (left_has, left_of) = (family_of(inputs, 1).is_present, later_store_of(inputs));
    let (right_has, right_of) = (
        has_first(inputs, 0, inputs.constants[44]),
        code_and_total_of(inputs, 0),
    );
    let joined_has = has_store_pair(inputs);
    let read_of = store_pair_of(inputs);
    let others = Seq::<Expression>::empty();
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 5 && starts_with_code(left_of(key), key) by {
        joined_key_has_a_customer(inputs, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        family_has_a_customer(inputs, 0, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(store_pair_columns(), left_of(key) + right_of(key)) by {
        store_pair_is_known(inputs, key);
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

/// The customers that also have a row for the first year by catalog.
proof fn store_and_catalog_by_key(inputs: Inputs)
    requires
        are_customers(inputs.customers),
    ensures
        project(
            join(
                optional_rows(key_count(), has_store_pair(inputs), store_pair_of(inputs)),
                optional_rows(
                    key_count(),
                    has_first(inputs, 2, inputs.constants[46]),
                    code_and_total_of(inputs, 2),
                ),
                seq![has_same_code(6)],
            ),
            one_more_total_columns(),
        ) == optional_rows(
            key_count(),
            has_store_and_catalog(inputs),
            store_and_catalog_of(inputs),
        ),
{
    let count = key_count();
    let (left_has, left_of) = (has_store_pair(inputs), store_pair_of(inputs));
    let (right_has, right_of) = (
        has_first(inputs, 2, inputs.constants[46]),
        code_and_total_of(inputs, 2),
    );
    let joined_has = has_store_and_catalog(inputs);
    let read_of = store_and_catalog_of(inputs);
    let others = Seq::<Expression>::empty();
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 6 && starts_with_code(left_of(key), key) by {
        joined_key_has_a_customer(inputs, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        family_has_a_customer(inputs, 2, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(one_more_total_columns(), left_of(key) + right_of(key)) by {
        store_and_catalog_is_known(inputs, key);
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
        one_more_total_columns(),
        read_of,
    );
    assert(seq![has_same_code(6)] + others =~= seq![has_same_code(6)]);
}

/// The customers of those whose sales by catalog grew more than their sales in stores.
proof fn catalog_pairs_by_key(inputs: Inputs)
    requires
        are_customers(inputs.customers),
    ensures
        project(
            join(
                optional_rows(
                    key_count(),
                    has_store_and_catalog(inputs),
                    store_and_catalog_of(inputs),
                ),
                optional_rows(
                    key_count(),
                    family_of(inputs, 3).is_present,
                    code_and_total_of(inputs, 3),
                ),
                seq![
                    has_same_code(7),
                    grows_more(6, 8, inputs.constants[50], 5, 4, inputs.constants[51]),
                ],
            ),
            catalog_pair_columns(),
        ) == optional_rows(key_count(), has_catalog_pair(inputs), catalog_pair_of(inputs)),
{
    let count = key_count();
    let constants = inputs.constants;
    let (left_has, left_of) = (has_store_and_catalog(inputs), store_and_catalog_of(inputs));
    let (right_has, right_of) = (family_of(inputs, 3).is_present, code_and_total_of(inputs, 3));
    let joined_has = has_catalog_pair(inputs);
    let read_of = catalog_pair_of(inputs);
    let check = grows_more(6, 8, constants[50], 5, 4, constants[51]);
    let others = seq![check];
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 7 && starts_with_code(left_of(key), key) by {
        joined_key_has_a_customer(inputs, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        family_has_a_customer(inputs, 3, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count implies #[trigger] joined_has(key) == (left_has(key)
        && right_has(key) && passes_all(others, left_of(key) + right_of(key))) by {
        catalog_pair_is_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(catalog_pair_columns(), left_of(key) + right_of(key)) by {
        catalog_pair_is_known(inputs, key);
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
        catalog_pair_columns(),
        read_of,
    );
    assert(seq![has_same_code(7)] + others =~= seq![has_same_code(7), check]);
}

/// The customers that also have a row for the first year on the web.
proof fn catalog_and_web_by_key(inputs: Inputs)
    requires
        are_customers(inputs.customers),
    ensures
        project(
            join(
                optional_rows(key_count(), has_catalog_pair(inputs), catalog_pair_of(inputs)),
                optional_rows(
                    key_count(),
                    has_first(inputs, 4, inputs.constants[52]),
                    code_and_total_of(inputs, 4),
                ),
                seq![has_same_code(6)],
            ),
            one_more_total_columns(),
        ) == optional_rows(key_count(), has_catalog_and_web(inputs), catalog_and_web_of(inputs)),
{
    let count = key_count();
    let (left_has, left_of) = (has_catalog_pair(inputs), catalog_pair_of(inputs));
    let (right_has, right_of) = (
        has_first(inputs, 4, inputs.constants[52]),
        code_and_total_of(inputs, 4),
    );
    let joined_has = has_catalog_and_web(inputs);
    let read_of = catalog_and_web_of(inputs);
    let others = Seq::<Expression>::empty();
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 6 && starts_with_code(left_of(key), key) by {
        joined_key_has_a_customer(inputs, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        family_has_a_customer(inputs, 4, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(one_more_total_columns(), left_of(key) + right_of(key)) by {
        catalog_and_web_is_known(inputs, key);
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
        one_more_total_columns(),
        read_of,
    );
    assert(seq![has_same_code(6)] + others =~= seq![has_same_code(6)]);
}

/// A customer that the plan returns is one with all rows before the last join, a row of the
/// second year on the web, and sales by catalog that grew more than those on the web.
proof fn growing_key_has_all_rows(inputs: Inputs, key: int)
    ensures
        is_growing_key(inputs)(key) == (has_catalog_and_web(inputs)(key) && (family_of(
            inputs,
            5,
        ).is_present)(key) && catalog_outgrows_web((inputs.totals_of)(key), inputs.constants)),
{
    let totals = (inputs.totals_of)(key);
    let constants = inputs.constants;
    assert forall|family: int| 0 <= family < 6 implies (#[trigger] family_of(
        inputs,
        family,
    ).is_present)(key) == (has_customer(inputs.customers, key) && has_needed_total(
        totals,
        constants,
        family,
    )) by {}
    assert((family_of(inputs, 0).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 0)));
    assert((family_of(inputs, 1).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 1)));
    assert((family_of(inputs, 2).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 2)));
    assert((family_of(inputs, 3).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 3)));
    assert((family_of(inputs, 4).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 4)));
    assert((family_of(inputs, 5).is_present)(key) == (has_customer(inputs.customers, key)
        && has_needed_total(totals, constants, 5)));
}

/// The customers that the plan returns of those with all six rows.
proof fn names_by_key(inputs: Inputs)
    requires
        are_customers(inputs.customers),
    ensures
        project(
            project(
                join(
                    optional_rows(
                        key_count(),
                        has_catalog_and_web(inputs),
                        catalog_and_web_of(inputs),
                    ),
                    optional_rows(
                        key_count(),
                        family_of(inputs, 5).is_present,
                        code_and_total_of(inputs, 5),
                    ),
                    seq![
                        has_same_code(7),
                        grows_more(4, 5, inputs.constants[56], 6, 8, inputs.constants[57]),
                    ],
                ),
                web_pair_columns(),
            ),
            name_columns(),
        ) == optional_rows(key_count(), is_growing_key(inputs), name_of(inputs.customers)),
{
    let count = key_count();
    let constants = inputs.constants;
    let (left_has, left_of) = (has_catalog_and_web(inputs), catalog_and_web_of(inputs));
    let (right_has, right_of) = (family_of(inputs, 5).is_present, code_and_total_of(inputs, 5));
    let joined_has = is_growing_key(inputs);
    let check = grows_more(4, 5, constants[56], 6, 8, constants[57]);
    let others = seq![check];
    let last_of = |key: int| evaluate_each(web_pair_columns(), left_of(key) + right_of(key));
    let read_of = name_of(inputs.customers);
    assert forall|key: int| 0 <= key < count && #[trigger] left_has(key) implies left_of(key).len()
        == 7 && starts_with_code(left_of(key), key) by {
        joined_key_has_a_customer(inputs, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count && #[trigger] right_has(key) implies starts_with_code(
        right_of(key),
        key,
    ) by {
        family_has_a_customer(inputs, 5, key);
        joined_rows_are_known(inputs, key);
    }
    assert forall|key: int| 0 <= key < count implies #[trigger] joined_has(key) == (left_has(key)
        && right_has(key) && passes_all(others, left_of(key) + right_of(key))) by {
        growing_key_has_all_rows(inputs, key);
        names_are_known(inputs, key);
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
        web_pair_columns(),
        last_of,
    );
    assert(seq![has_same_code(7)] + others =~= seq![has_same_code(7), check]);
    assert forall|key: int| 0 <= key < count && #[trigger] joined_has(key) implies read_of(key)
        == evaluate_each(name_columns(), last_of(key)) by {
        names_are_known(inputs, key);
    }
    project_optional_rows(count, joined_has, last_of, name_columns(), read_of);
}

/// The customers that the plan returns are the growing ones, each with its code, its names and
/// its flag.
pub proof fn growing_customers_by_key(inputs: Inputs)
    requires
        are_inputs(inputs),
    ensures
        growing_customers(
            rows_of_families(key_count(), families_of(inputs)),
            inputs.constants,
        ) == optional_rows(key_count(), is_growing_key(inputs), name_of(inputs.customers)),
{
    let constants = inputs.constants;
    later_store_rows(inputs);
    first_rows(inputs, 0, constants[44], constants[45]);
    first_rows(inputs, 2, constants[46], constants[47]);
    later_rows(inputs, 3, constants[48], constants[49]);
    first_rows(inputs, 4, constants[52], constants[53]);
    later_rows(inputs, 5, constants[54], constants[55]);
    store_pairs_by_key(inputs);
    store_and_catalog_by_key(inputs);
    catalog_pairs_by_key(inputs);
    catalog_and_web_by_key(inputs);
    names_by_key(inputs);
}

} // verus!
