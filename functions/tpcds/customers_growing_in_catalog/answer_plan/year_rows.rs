//! The rows that the plan has of one kind of sale: for each customer and year, the code, the
//! names and the flag, the year, the total and the kind of sale. And the conditions that the plan
//! has on these rows.

use super::conditions::columns_are_compared;
use super::conditions::{
    and_of_conditions, column_is_compared_with_constant, column_is_compared_with_next_year,
    equals, exceeds, exceeds_value, is_condition, is_true, next_year, operands_are_evaluated,
    year_after,
};
use super::customer_codes::{codes_and_keys_match, is_code_of};
use super::keyed_rows::{
    filter_optional_rows, join_optional_rows, optional_rows, project_optional_rows,
};
use super::row_facts::filter_both;
use super::year_totals::{YearTotal, customer_of, has_year_total, key_count, year_total_of};
use sql_semantics::facts::joined_rows::join;
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The kind of sale, and then the code, the names, the flag, the year and the total.
pub open spec fn typed_columns(sale_type: Value) -> Seq<Expression> {
    seq![
        Expression::Constant(sale_type),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// `sale_type = 's'`, on a row that starts with the kind of sale.
pub open spec fn has_type(sale_type: Value) -> Seq<Expression> {
    seq![equals(Expression::Column(0), Expression::Constant(sale_type))]
}

/// The columns after the kind of sale, and then the kind of sale.
pub open spec fn type_last_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(0),
    ]
}

pub open spec fn all_seven_columns() -> Seq<Expression> {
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

/// The rows of one kind of sale that the plan needs: the totals with the kind of sale, where
/// `needed` is true.
pub open spec fn rows_of_type(
    totals: Rows,
    sale_type: Value,
    checked_type: Value,
    needed: Expression,
) -> Rows {
    project(
        project(
            filter(
                project(
                    filter(project(totals, typed_columns(sale_type)), has_type(checked_type)),
                    type_last_columns(),
                ),
                seq![needed],
            ),
            all_seven_columns(),
        ),
        all_seven_columns(),
    )
}

/// Whether the value is NULL or a float, as a total is.
pub open spec fn is_total(value: Value) -> bool {
    value == Value::Null || value is Float
}

/// Whether the row can be one of a kind of sale: it has a year or none, a total and a kind.
pub open spec fn is_year_row(row: Row) -> bool {
    &&& row.len() == 7
    &&& row[4] == Value::Null || row[4] is Integer
    &&& is_total(row[5])
    &&& row[6] is Text
}

/// Whether `year` is the year `wanted`, as the plan compares them.
pub open spec fn is_year(year: Value, wanted: Value) -> bool {
    year is Integer && year == wanted
}

/// The row that the plan makes of a total, with the kind of sale.
pub open spec fn year_row_of_total(total: Row, sale_type: Value) -> Row {
    seq![total[0], total[1], total[2], total[3], total[7], total[8], sale_type]
}

/// The row of a customer for `year`.
pub open spec fn year_row_of(
    customers: Rows,
    year: Value,
    total_of: spec_fn(int) -> YearTotal,
    sale_type: Value,
) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(customers, key);
            seq![
                customer[1],
                customer[2],
                customer[3],
                customer[4],
                year,
                total_of(key).total,
                sale_type,
            ]
        }
}

/// Whether a customer has a row for a year with a total that `is_needed`.
pub open spec fn has_year_row(
    customers: Rows,
    total_of: spec_fn(int) -> YearTotal,
    is_needed: spec_fn(Value) -> bool,
) -> spec_fn(int) -> bool {
    |key: int| has_year_total(customers, total_of)(key) && is_needed(total_of(key).total)
}

/// The rows of one kind for two bags of totals are those for each.
proof fn rows_of_type_for_both(
    first: Rows,
    second: Rows,
    sale_type: Value,
    checked_type: Value,
    needed: Expression,
)
    ensures
        rows_of_type(first.add(second), sale_type, checked_type, needed) == rows_of_type(
            first,
            sale_type,
            checked_type,
            needed,
        ).add(rows_of_type(second, sale_type, checked_type, needed)),
{
    let typed = typed_columns(sale_type);
    let checks = has_type(checked_type);
    project_both(first, second, typed);
    filter_both(project(first, typed), project(second, typed), checks);
    let (first, second) = (
        filter(project(first, typed), checks),
        filter(project(second, typed), checks),
    );
    project_both(first, second, type_last_columns());
    let (first, second) = (
        project(first, type_last_columns()),
        project(second, type_last_columns()),
    );
    filter_both(first, second, seq![needed]);
    let (first, second) = (filter(first, seq![needed]), filter(second, seq![needed]));
    project_both(first, second, all_seven_columns());
    project_both(
        project(first, all_seven_columns()),
        project(second, all_seven_columns()),
        all_seven_columns(),
    );
}

pub proof fn total_gets_its_type(total: Row, sale_type: Value)
    requires
        total.len() == 9,
    ensures
        evaluate_each(typed_columns(sale_type), total) == seq![
            sale_type,
            total[0],
            total[1],
            total[2],
            total[3],
            total[7],
            total[8],
        ],
{
    assert(evaluate_each(typed_columns(sale_type), total) =~= seq![
        sale_type,
        total[0],
        total[1],
        total[2],
        total[3],
        total[7],
        total[8],
    ]);
}

pub proof fn type_goes_last(typed: Row)
    requires
        typed.len() == 7,
    ensures
        evaluate_each(type_last_columns(), typed) == seq![
            typed[1],
            typed[2],
            typed[3],
            typed[4],
            typed[5],
            typed[6],
            typed[0],
        ],
{
    assert(evaluate_each(type_last_columns(), typed) =~= seq![
        typed[1],
        typed[2],
        typed[3],
        typed[4],
        typed[5],
        typed[6],
        typed[0],
    ]);
}

pub proof fn seven_columns_are_the_row(row: Row)
    requires
        row.len() == 7,
    ensures
        evaluate_each(all_seven_columns(), row) == row,
{
    assert(evaluate_each(all_seven_columns(), row) =~= row);
}

proof fn type_is_checked(typed: Row, sale_type: Value)
    requires
        typed.len() == 7,
        typed[0] == sale_type,
        sale_type is Text,
    ensures
        passes_all(has_type(sale_type), typed),
{
    column_is_compared_with_constant(0, CompareType::Equal, sale_type, typed);
    assert(has_type(sale_type)[0] == equals(
        Expression::Column(0),
        Expression::Constant(sale_type),
    ));
}

/// What the plan makes of the total of a customer and year.
proof fn total_becomes_year_row(total: Row, sale_type: Value)
    requires
        total.len() == 9,
        sale_type is Text,
    ensures
        ({
            let typed = evaluate_each(typed_columns(sale_type), total);
            let year_row = year_row_of_total(total, sale_type);
            &&& passes_all(has_type(sale_type), typed)
            &&& evaluate_each(type_last_columns(), typed) == year_row
            &&& evaluate_each(all_seven_columns(), year_row) == year_row
        }),
{
    let typed = seq![sale_type, total[0], total[1], total[2], total[3], total[7], total[8]];
    let year_row = year_row_of_total(total, sale_type);
    total_gets_its_type(total, sale_type);
    type_is_checked(typed, sale_type);
    type_goes_last(typed);
    seven_columns_are_the_row(year_row);
}

/// The rows of one kind for the totals of one year.
proof fn rows_of_type_for_year(
    customers: Rows,
    year: Value,
    total_of: spec_fn(int) -> YearTotal,
    sale_type: Value,
    needed: Expression,
    is_needed: spec_fn(Value) -> bool,
)
    requires
        sale_type is Text,
        forall|key: int|
            0 <= key < key_count() && #[trigger] has_year_total(customers, total_of)(key)
                ==> passes_all(seq![needed], year_row_of(customers, year, total_of, sale_type)(key))
                == is_needed(total_of(key).total),
    ensures
        rows_of_type(
            optional_rows(
                key_count(),
                has_year_total(customers, total_of),
                year_total_of(customers, year, total_of),
            ),
            sale_type,
            sale_type,
            needed,
        ) == optional_rows(
            key_count(),
            has_year_row(customers, total_of, is_needed),
            year_row_of(customers, year, total_of, sale_type),
        ),
{
    let count = key_count();
    let is_there = has_year_total(customers, total_of);
    let total_of_key = year_total_of(customers, year, total_of);
    let year_row = year_row_of(customers, year, total_of, sale_type);
    let typed_of = |key: int| evaluate_each(typed_columns(sale_type), total_of_key(key));
    assert forall|key: int| 0 <= key < count && #[trigger] is_there(key) implies {
        &&& passes_all(has_type(sale_type), typed_of(key))
        &&& evaluate_each(type_last_columns(), typed_of(key)) == year_row(key)
        &&& evaluate_each(all_seven_columns(), year_row(key)) == year_row(key)
    } by {
        total_becomes_year_row(total_of_key(key), sale_type);
        assert(year_row_of_total(total_of_key(key), sale_type) =~= year_row(key));
    }
    project_optional_rows(count, is_there, total_of_key, typed_columns(sale_type), typed_of);
    filter_optional_rows(count, is_there, typed_of, has_type(sale_type), is_there);
    project_optional_rows(count, is_there, typed_of, type_last_columns(), year_row);
    let passes = has_year_row(customers, total_of, is_needed);
    assert forall|key: int| 0 <= key < count implies #[trigger] passes(key) == (is_there(key)
        && passes_all(seq![needed], year_row(key))) by {
        if is_there(key) {
        }
    }
    filter_optional_rows(count, is_there, year_row, seq![needed], passes);
    assert forall|key: int| 0 <= key < count && #[trigger] passes(key) implies year_row(key)
        == evaluate_each(all_seven_columns(), year_row(key)) by {
        assert(is_there(key));
    }
    project_optional_rows(count, passes, year_row, all_seven_columns(), year_row);
}

/// Totals that all become rows which are not needed leave no rows.
proof fn rows_of_type_for_others(others: Rows, sale_type: Value, needed: Expression)
    requires
        sale_type is Text,
        forall|total: Row| #[trigger]
            others.count(total) > 0 ==> total.len() == 9 && !passes_all(
                seq![needed],
                year_row_of_total(total, sale_type),
            ),
    ensures
        rows_of_type(others, sale_type, sale_type, needed) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    let typed = project(others, typed_columns(sale_type));
    let checked = filter(typed, has_type(sale_type));
    let year_rows = project(checked, type_last_columns());
    let kept = filter(year_rows, seq![needed]);
    assert forall|row: Row| kept.count(row) == 0 by {
        if year_rows.count(row) > 0 {
            projected_row_has_a_source(checked, type_last_columns(), row);
            let typed_row = choose|typed_row: Row| #[trigger]
                checked.count(typed_row) > 0 && evaluate_each(type_last_columns(), typed_row)
                    == row;
            assert(typed.count(typed_row) > 0);
            projected_row_has_a_source(others, typed_columns(sale_type), typed_row);
            let total = choose|total: Row| #[trigger]
                others.count(total) > 0 && evaluate_each(typed_columns(sale_type), total)
                    == typed_row;
            total_becomes_year_row(total, sale_type);
        }
    }
    assert(kept =~= nothing);
    assert(project(nothing, all_seven_columns()) =~= nothing);
}

/// The rows of one kind of sale are one row for each customer and year with a total that is
/// needed. `others` are totals of other years, which the plan needs none of.
pub proof fn rows_of_type_by_key(
    customers: Rows,
    first_year: Value,
    second_year: Value,
    first_of: spec_fn(int) -> YearTotal,
    second_of: spec_fn(int) -> YearTotal,
    others: Rows,
    sale_type: Value,
    needed: Expression,
    is_needed_first: spec_fn(Value) -> bool,
    is_needed_second: spec_fn(Value) -> bool,
)
    requires
        sale_type is Text,
        forall|key: int|
            0 <= key < key_count() && #[trigger] has_year_total(customers, first_of)(key)
                ==> passes_all(
                seq![needed],
                year_row_of(customers, first_year, first_of, sale_type)(key),
            ) == is_needed_first(first_of(key).total),
        forall|key: int|
            0 <= key < key_count() && #[trigger] has_year_total(customers, second_of)(key)
                ==> passes_all(
                seq![needed],
                year_row_of(customers, second_year, second_of, sale_type)(key),
            ) == is_needed_second(second_of(key).total),
        forall|total: Row| #[trigger]
            others.count(total) > 0 ==> total.len() == 9 && !passes_all(
                seq![needed],
                year_row_of_total(total, sale_type),
            ),
    ensures
        rows_of_type(
            optional_rows(
                key_count(),
                has_year_total(customers, first_of),
                year_total_of(customers, first_year, first_of),
            ).add(
                optional_rows(
                    key_count(),
                    has_year_total(customers, second_of),
                    year_total_of(customers, second_year, second_of),
                ),
            ).add(others),
            sale_type,
            sale_type,
            needed,
        ) == optional_rows(
            key_count(),
            has_year_row(customers, first_of, is_needed_first),
            year_row_of(customers, first_year, first_of, sale_type),
        ).add(
            optional_rows(
                key_count(),
                has_year_row(customers, second_of, is_needed_second),
                year_row_of(customers, second_year, second_of, sale_type),
            ),
        ),
{
    let first = optional_rows(
        key_count(),
        has_year_total(customers, first_of),
        year_total_of(customers, first_year, first_of),
    );
    let second = optional_rows(
        key_count(),
        has_year_total(customers, second_of),
        year_total_of(customers, second_year, second_of),
    );
    rows_of_type_for_both(first.add(second), others, sale_type, sale_type, needed);
    rows_of_type_for_both(first, second, sale_type, sale_type, needed);
    rows_of_type_for_year(customers, first_year, first_of, sale_type, needed, is_needed_first);
    rows_of_type_for_year(customers, second_year, second_of, sale_type, needed, is_needed_second);
    rows_of_type_for_others(others, sale_type, needed);
    let wanted = rows_of_type(first.add(second), sale_type, sale_type, needed);
    assert(wanted.add(Multiset::<Row>::empty()) =~= wanted);
}

/// `year = first_year AND total > floor AND sale_type = 's'`, as a list of conditions.
pub open spec fn in_first_year(first_year: Value, floor: Value, sale_type: Value) -> Seq<
    Expression,
> {
    seq![
        equals(Expression::Column(4), Expression::Constant(first_year)),
        exceeds(Expression::Column(5), Expression::Constant(floor)),
        equals(Expression::Column(6), Expression::Constant(sale_type)),
    ]
}

/// `year = first_year + step AND sale_type = 's'`, as a list of conditions.
pub open spec fn in_second_year(first_year: Value, step: Value, sale_type: Value) -> Seq<
    Expression,
> {
    seq![
        equals(Expression::Column(4), next_year(first_year, step)),
        equals(Expression::Column(6), Expression::Constant(sale_type)),
    ]
}

/// When the conditions on a row of the first year hold, as a list and in an `AND`.
pub proof fn first_year_conditions_are(row: Row, first_year: Value, floor: Value, sale_type: Value)
    requires
        is_year_row(row),
        first_year == Value::Null || first_year is Integer,
        floor is Float,
        sale_type is Text,
    ensures
        ({
            let conditions = in_first_year(first_year, floor, sale_type);
            let holds = is_year(row[4], first_year) && exceeds_value(row[5], floor) && row[6]
                == sale_type;
            &&& passes_all(conditions, row) == holds
            &&& is_condition(evaluate(Expression::And(conditions), row))
            &&& is_true(evaluate(Expression::And(conditions), row)) == holds
        }),
{
    let conditions = in_first_year(first_year, floor, sale_type);
    let values = evaluate_operands(conditions, row);
    operands_are_evaluated(conditions, row);
    column_is_compared_with_constant(4, CompareType::Equal, first_year, row);
    column_is_compared_with_constant(5, CompareType::Greater, floor, row);
    column_is_compared_with_constant(6, CompareType::Equal, sale_type, row);
    assert(values[0] == compare(row[4], CompareType::Equal, first_year));
    assert(values[1] == compare(row[5], CompareType::Greater, floor));
    assert(values[2] == compare(row[6], CompareType::Equal, sale_type));
    assert(are_conditions(values));
    and_of_conditions(values);
    let holds = is_year(row[4], first_year) && exceeds_value(row[5], floor) && row[6] == sale_type;
    if holds {
        assert forall|i: int| 0 <= i < values.len() implies is_true(#[trigger] values[i]) by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
    if passes_all(conditions, row) {
        assert(is_true(evaluate(conditions[0], row)));
        assert(is_true(evaluate(conditions[1], row)));
        assert(is_true(evaluate(conditions[2], row)));
    }
    if is_true(evaluate(Expression::And(conditions), row)) {
        assert(is_true(values[0]) && is_true(values[1]) && is_true(values[2]));
    }
}

/// When the conditions on a row of the second year hold, as a list and in an `AND`.
pub proof fn second_year_conditions_are(row: Row, first_year: Value, step: Value, sale_type: Value)
    requires
        is_year_row(row),
        year_after(first_year, step) == Value::Null || year_after(first_year, step) is Integer,
        sale_type is Text,
    ensures
        ({
            let conditions = in_second_year(first_year, step, sale_type);
            let holds = is_year(row[4], year_after(first_year, step)) && row[6] == sale_type;
            &&& passes_all(conditions, row) == holds
            &&& is_condition(evaluate(Expression::And(conditions), row))
            &&& is_true(evaluate(Expression::And(conditions), row)) == holds
        }),
{
    let conditions = in_second_year(first_year, step, sale_type);
    let values = evaluate_operands(conditions, row);
    operands_are_evaluated(conditions, row);
    column_is_compared_with_next_year(4, first_year, step, row);
    column_is_compared_with_constant(6, CompareType::Equal, sale_type, row);
    assert(values[0] == compare(row[4], CompareType::Equal, year_after(first_year, step)));
    assert(values[1] == compare(row[6], CompareType::Equal, sale_type));
    assert(are_conditions(values));
    and_of_conditions(values);
    let holds = is_year(row[4], year_after(first_year, step)) && row[6] == sale_type;
    if holds {
        assert forall|i: int| 0 <= i < values.len() implies is_true(#[trigger] values[i]) by {
            assert(i == 0 || i == 1);
        }
    }
    if passes_all(conditions, row) {
        assert(is_true(evaluate(conditions[0], row)));
        assert(is_true(evaluate(conditions[1], row)));
    }
    if is_true(evaluate(Expression::And(conditions), row)) {
        assert(is_true(values[0]) && is_true(values[1]));
    }
}

/// Whether the row starts with the code of the customer with `key`.
pub open spec fn starts_with_code(row: Row, key: int) -> bool {
    &&& row.len() > 0
    &&& row[0] matches Value::Text(code) && is_code_of(code, key)
}

/// `left.c_customer_id = right.c_customer_id`, where the left row has `column` values.
pub open spec fn has_same_code(column: int) -> Expression {
    equals(Expression::Column(0), Expression::Column(column))
}

/// Two rows that start with codes are joined by code if the codes are of the same customer.
pub proof fn codes_are_compared(left: Row, key: int, right: Row, other: int)
    requires
        starts_with_code(left, key),
        starts_with_code(right, other),
    ensures
        is_true(evaluate(has_same_code(left.len() as int), left + right)) == (key == other),
{
    let pair = left + right;
    columns_are_compared(0, left.len() as int, pair);
    assert(pair[0] == left[0] && pair[left.len() as int] == right[0]);
    codes_and_keys_match(left[0]->Text_0, key, right[0]->Text_0, other);
}

/// A join by code of rows of which each customer has at most one on each side.
pub proof fn join_on_code(
    count: nat,
    left_has: spec_fn(int) -> bool,
    left_of: spec_fn(int) -> Row,
    right_has: spec_fn(int) -> bool,
    right_of: spec_fn(int) -> Row,
    conditions: Seq<Expression>,
    column: int,
    joined_has: spec_fn(int) -> bool,
    joined_of: spec_fn(int) -> Row,
)
    requires
        conditions.len() > 0,
        conditions[0] == has_same_code(column),
        forall|key: int|
            0 <= key < count && #[trigger] left_has(key) ==> left_of(key).len() == column
                && starts_with_code(left_of(key), key),
        forall|key: int|
            0 <= key < count && #[trigger] right_has(key) ==> starts_with_code(right_of(key), key),
        forall|key: int|
            0 <= key < count ==> #[trigger] joined_has(key) == (left_has(key) && right_has(key)
                && passes_all(conditions, left_of(key) + right_of(key))),
        forall|key: int|
            0 <= key < count && #[trigger] joined_has(key) ==> joined_of(key) == left_of(key)
                + right_of(key),
    ensures
        join(
            optional_rows(count, left_has, left_of),
            optional_rows(count, right_has, right_of),
            conditions,
        ) == optional_rows(count, joined_has, joined_of),
{
    assert forall|key: int, other: int|
        #![trigger left_of(key), right_of(other)]
        0 <= key < count && 0 <= other < count && key != other && left_has(key) && right_has(
            other,
        ) implies !passes_all(conditions, left_of(key) + right_of(other)) by {
        codes_are_compared(left_of(key), key, right_of(other), other);
    }
    join_optional_rows(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        conditions,
        joined_has,
        joined_of,
    );
}

/// A join by code, of which `columns` are read. `others` are more conditions of the join.
pub proof fn join_on_code_and_read(
    count: nat,
    left_has: spec_fn(int) -> bool,
    left_of: spec_fn(int) -> Row,
    right_has: spec_fn(int) -> bool,
    right_of: spec_fn(int) -> Row,
    column: int,
    others: Seq<Expression>,
    joined_has: spec_fn(int) -> bool,
    columns: Seq<Expression>,
    read_of: spec_fn(int) -> Row,
)
    requires
        forall|key: int|
            0 <= key < count && #[trigger] left_has(key) ==> left_of(key).len() == column
                && starts_with_code(left_of(key), key),
        forall|key: int|
            0 <= key < count && #[trigger] right_has(key) ==> starts_with_code(right_of(key), key),
        forall|key: int|
            0 <= key < count ==> #[trigger] joined_has(key) == (left_has(key) && right_has(key)
                && passes_all(others, left_of(key) + right_of(key))),
        forall|key: int|
            0 <= key < count && #[trigger] joined_has(key) ==> read_of(key) == evaluate_each(
                columns,
                left_of(key) + right_of(key),
            ),
    ensures
        project(
            join(
                optional_rows(count, left_has, left_of),
                optional_rows(count, right_has, right_of),
                seq![has_same_code(column)] + others,
            ),
            columns,
        ) == optional_rows(count, joined_has, read_of),
{
    let conditions = seq![has_same_code(column)] + others;
    let joined_of = |key: int| left_of(key) + right_of(key);
    assert(conditions[0] == has_same_code(column));
    assert forall|key: int| 0 <= key < count implies #[trigger] joined_has(key) == (left_has(key)
        && right_has(key) && passes_all(conditions, left_of(key) + right_of(key))) by {
        let row = left_of(key) + right_of(key);
        if left_has(key) && right_has(key) {
            codes_are_compared(left_of(key), key, right_of(key), key);
            if passes_all(others, row) {
                assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
                    conditions[i],
                    row,
                ) == Value::Boolean(true) by {
                    if i > 0 {
                        assert(conditions[i] == others[i - 1]);
                    }
                }
            }
            if passes_all(conditions, row) {
                assert forall|i: int| 0 <= i < others.len() implies #[trigger] evaluate(
                    others[i],
                    row,
                ) == Value::Boolean(true) by {
                    assert(conditions[i + 1] == others[i]);
                }
            }
        }
    }
    join_on_code(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        conditions,
        column,
        joined_has,
        joined_of,
    );
    project_optional_rows(count, joined_has, joined_of, columns, read_of);
}

} // verus!
