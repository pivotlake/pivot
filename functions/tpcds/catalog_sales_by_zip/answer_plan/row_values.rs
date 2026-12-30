//! The conditions that the two parts of the plan are told apart by, what they are on a row, and
//! which values the rows of the plan have in the columns that the conditions read.
//!
//! A sale to an address is "to a listed address" if the mark of the address is true or its
//! state is listed. The plan counts these sales, and of the others those with a high price.

use super::joined_pairs::{
    find_address_and_sale, find_customer_and_sale, find_sale_and_day, joined_rows_have_widths,
};
use super::kit_join_sides::have_width;
use super::kit_lost_rows::find_source_of_projected;
use super::lost_rows_of_filters::find_source_of_marked;
use super::mark_with_listed::{
    have_same_values, is_listed_value, is_one_of, mark_is_the_value_of_the_or, rows_of_values,
};
use super::plan_parts::{
    JoinedRows, address_and_mark, address_and_start_of_zip, is_counted, is_high_price,
    is_listed_start, is_listed_state, listed_starts, marked_addresses, sales_on_days,
    starts_of_query,
};
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, choose_case, compare, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{find_mark, mark_join};
use sql_semantics::sql::operator::{evaluate_each, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the value is a text or NULL.
pub open spec fn is_text_or_null(value: Value) -> bool {
    value is Null || value is Text
}

/// Whether the value is true, false or NULL.
pub open spec fn is_condition(value: Value) -> bool {
    value is Null || value is Boolean
}

/// Whether the value is a decimal with two digits after the point.
pub open spec fn is_price(value: Value) -> bool {
    value matches Value::Decimal { scale, .. } && scale == 2
}

/// Whether the rows of the joins have the values that pivot says the tables have: an address
/// has its state in column 2 and its mark in column 3, and a sale its price in column 1.
pub open spec fn have_values(all: JoinedRows) -> bool {
    &&& forall|address: Row| #[trigger]
        all.addresses.count(address) > 0 ==> address.len() == 4 && is_text_or_null(address[2])
            && is_condition(address[3])
    &&& have_width(all.customers, 2)
    &&& forall|sale: Row| #[trigger]
        all.sales.count(sale) > 0 ==> sale.len() == 3 && (sale[1] is Null || is_price(sale[1]))
    &&& have_width(all.days, 1)
}

/// Whether the constants of the query that the conditions read are a price and three texts.
pub open spec fn are_values_of_query(constants: Row) -> bool {
    &&& is_price(constants[11])
    &&& constants[12] is Text
    &&& constants[13] is Text
    &&& constants[14] is Text
}

/// Whether the mark in column `mark` is true or the state in column `state` is listed.
pub open spec fn is_listed(mark: int, state: int, constants: Row) -> Expression {
    Expression::Or(seq![Expression::Column(mark), is_listed_state(state, constants)])
}

/// Whether an address is listed: the start of its zip is, or its state.
pub open spec fn is_listed_address(constants: Row) -> Seq<Expression> {
    seq![is_listed(3, 2, constants)]
}

/// Whether an address that has the start of its zip in column 3 and its mark in column 4 is
/// listed.
pub open spec fn is_marked_listed(constants: Row) -> Seq<Expression> {
    seq![is_listed(4, 2, constants)]
}

/// Whether an address that has the start of its zip in column 3 can be listed: the start is one
/// of `starts`, or the state is listed.
pub open spec fn can_be_listed(starts: Seq<Value>, constants: Row) -> Seq<Expression> {
    seq![Expression::Or(seq![is_one_of(3, starts), is_listed_state(2, constants)])]
}

/// Whether a sale to an address is one to a listed address.
pub open spec fn is_sale_to_listed(constants: Row) -> Seq<Expression> {
    seq![is_listed(2, 1, constants)]
}

/// Whether a sale to an address is not known to be one to a listed address.
pub open spec fn is_not_to_listed(constants: Row) -> Expression {
    Expression::Case {
        conditions: seq![is_listed(2, 1, constants)],
        results: seq![Expression::Constant(Value::Boolean(false))],
        otherwise: Box::new(Expression::Constant(Value::Boolean(true))),
    }
}

/// Whether a sale to an address is not one to a listed address, and counted.
pub open spec fn is_counted_elsewhere(constants: Row) -> Seq<Expression> {
    seq![is_not_to_listed(constants)] + is_counted(constants)
}

/// Whether a sale, which has its price in column 1, has a high price.
pub open spec fn is_high_priced_sale(constants: Row) -> Seq<Expression> {
    seq![is_high_price(1, constants)]
}

/// True for the rows whose price in `column` is not known to be high.
pub open spec fn has_low_price(column: int, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row| compare(row[column], CompareType::Greater, constants[11]) != Value::Boolean(true)
}

/// The three comparisons of a state with the listed states.
pub open spec fn compared_states(state: Value, constants: Row) -> Seq<Value> {
    seq![
        compare(state, CompareType::Equal, constants[12]),
        compare(state, CompareType::Equal, constants[13]),
        compare(state, CompareType::Equal, constants[14]),
    ]
}

/// What the condition on the price is on a row.
pub proof fn price_is_compared(row: Row, column: int, constants: Row)
    ensures
        evaluate(is_high_price(column, constants), row) == compare(
            row[column],
            CompareType::Greater,
            constants[11],
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// What "listed" is on a row: its mark, or one of the comparisons of its state.
pub proof fn listed_is_evaluated(row: Row, mark: int, state: int, constants: Row)
    ensures
        evaluate(is_listed(mark, state, constants), row) == or(
            seq![row[mark], or(compared_states(row[state], constants))],
        ),
{
    reveal_with_fuel(evaluate, 4);
    reveal_with_fuel(evaluate_operands, 4);
    let states = is_listed_state(state, constants);
    assert(evaluate_operands(states->Or_0, row) =~= compared_states(row[state], constants));
    assert(evaluate_operands(seq![Expression::Column(mark), states], row) =~= seq![
        row[mark],
        or(compared_states(row[state], constants)),
    ]);
}

/// A sale to an address is one to a listed address if the address is listed.
pub proof fn sale_is_listed_as_its_address(address: Row, joined: Row, constants: Row)
    requires
        joined[1] == address[2],
        joined[2] == address[3],
    ensures
        passes_all(is_sale_to_listed(constants), joined) == passes_all(
            is_listed_address(constants),
            address,
        ),
{
    listed_is_evaluated(address, 3, 2, constants);
    listed_is_evaluated(joined, 2, 1, constants);
    let (of_address, of_sale) = (is_listed_address(constants), is_sale_to_listed(constants));
    assert(evaluate(of_address[0], address) == evaluate(of_sale[0], joined));
    if passes_all(of_address, address) {
        assert(evaluate(of_address[0], address) == Value::Boolean(true));
    }
    if passes_all(of_sale, joined) {
        assert(evaluate(of_sale[0], joined) == Value::Boolean(true));
    }
}

/// An address with its mark is listed if the address that is made of it is.
pub proof fn marked_is_listed_as_its_address(marked: Row, constants: Row)
    requires
        marked.len() == 5,
    ensures
        passes_all(is_marked_listed(constants), marked) == passes_all(
            is_listed_address(constants),
            evaluate_each(address_and_mark(), marked),
        ),
{
    let address = evaluate_each(address_and_mark(), marked);
    assert(address[2] == marked[2] && address[3] == marked[4]) by {
        reveal_with_fuel(evaluate, 1);
    }
    listed_is_evaluated(address, 3, 2, constants);
    listed_is_evaluated(marked, 4, 2, constants);
    let (of_address, of_marked) = (is_listed_address(constants), is_marked_listed(constants));
    assert(evaluate(of_address[0], address) == evaluate(of_marked[0], marked));
    if passes_all(of_address, address) {
        assert(evaluate(of_address[0], address) == Value::Boolean(true));
    }
    if passes_all(of_marked, marked) {
        assert(evaluate(of_marked[0], marked) == Value::Boolean(true));
    }
}

/// An address can be listed exactly if it is listed once it has its mark: the comparisons of
/// the start of its zip with texts that are the listed starts have the value of the mark.
pub proof fn address_can_be_listed_as_its_marked(row: Row, starts: Seq<Value>, constants: Row)
    requires
        row.len() == 4,
        is_text_or_null(row[3]),
        forall|i: int| 0 <= i < starts.len() ==> #[trigger] starts[i] is Text,
        have_same_values(starts, starts_of_query(constants)),
    ensures
        passes_all(can_be_listed(starts, constants), row) == passes_all(
            is_marked_listed(constants),
            row.push(find_mark(row, list_rows(listed_starts(constants)), is_listed_start())),
        ),
{
    let mark = find_mark(row, list_rows(listed_starts(constants)), is_listed_start());
    let marked = row.push(mark);
    assert(rows_of_values(starts_of_query(constants)) =~~= listed_starts(constants));
    assert(is_listed_value(3, 4) == is_listed_start());
    mark_is_the_value_of_the_or(row, 3, starts, starts_of_query(constants));
    assert(evaluate(is_one_of(3, starts), row) == mark);
    listed_states_are_evaluated(row, 2, constants);
    listed_is_evaluated(marked, 4, 2, constants);
    let (of_row, of_marked) = (can_be_listed(starts, constants), is_marked_listed(constants));
    let either = seq![is_one_of(3, starts), is_listed_state(2, constants)];
    assert(evaluate_operands(either, row) =~= seq![
        mark,
        or(compared_states(row[2], constants)),
    ]);
    assert(evaluate(of_row[0], row) == or(evaluate_operands(either, row)));
    assert(marked[4] == mark && marked[2] == row[2]);
    assert(evaluate(of_row[0], row) == evaluate(of_marked[0], marked));
    if passes_all(of_row, row) {
        assert(evaluate(of_row[0], row) == Value::Boolean(true));
    }
    if passes_all(of_marked, marked) {
        assert(evaluate(of_marked[0], marked) == Value::Boolean(true));
    }
}

/// A sale to an address passes one of the two: "to a listed address", or "not to one".
pub proof fn sale_is_to_listed_or_not(joined: Row, constants: Row)
    ensures
        passes_all(seq![is_not_to_listed(constants)], joined) != passes_all(
            is_sale_to_listed(constants),
            joined,
        ),
{
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(evaluate_operands, 2);
    reveal_with_fuel(choose_case, 2);
    let listed = evaluate(is_listed(2, 1, constants), joined);
    let (not_listed, to_listed) = (seq![is_not_to_listed(constants)], is_sale_to_listed(constants));
    let conditions = evaluate_operands(seq![is_listed(2, 1, constants)], joined);
    let results = evaluate_operands(
        seq![Expression::Constant(Value::Boolean(false))],
        joined,
    );
    assert(conditions =~= seq![listed]);
    assert(results =~= seq![Value::Boolean(false)]);
    assert(conditions.drop_first().len() == 0);
    assert(evaluate(not_listed[0], joined) == if listed == Value::Boolean(true) {
        Value::Boolean(false)
    } else {
        Value::Boolean(true)
    });
    assert(evaluate(to_listed[0], joined) == listed);
    if passes_all(to_listed, joined) {
        assert(evaluate(to_listed[0], joined) == Value::Boolean(true));
        assert(evaluate(not_listed[0], joined) != Value::Boolean(true));
    }
    if passes_all(not_listed, joined) {
        assert(evaluate(not_listed[0], joined) == Value::Boolean(true));
    }
}

/// A sale that is not to a listed address and has no high price is not counted.
pub proof fn low_price_elsewhere_is_not_counted(joined: Row, constants: Row)
    requires
        joined.len() == 4,
        is_text_or_null(joined[1]),
        is_condition(joined[2]),
        joined[3] is Null || is_price(joined[3]),
        are_values_of_query(constants),
        has_low_price(3, constants)(joined),
    ensures
        !passes_all(is_counted_elsewhere(constants), joined),
{
    let conditions = is_counted_elsewhere(constants);
    let states = compared_states(joined[1], constants);
    let of_states = or(states);
    let high = compare(joined[3], CompareType::Greater, constants[11]);
    assert(are_conditions(states));
    assert(is_condition(of_states));
    assert(is_condition(high));
    listed_is_evaluated(joined, 2, 1, constants);
    sale_is_to_listed_or_not(joined, constants);
    price_is_compared(joined, 3, constants);
    let listed = seq![joined[2], of_states];
    let counted = seq![joined[2], high, of_states];
    assert(are_conditions(listed));
    assert(are_conditions(counted));
    assert(evaluate(is_counted(constants)[0], joined) == or(counted)) by {
        reveal_with_fuel(evaluate, 2);
        reveal_with_fuel(evaluate_operands, 2);
        listed_states_are_evaluated(joined, 1, constants);
        assert(evaluate_operands(
            seq![Expression::Column(2), is_high_price(3, constants), is_listed_state(1, constants)],
            joined,
        ) =~= counted);
    }
    if passes_all(conditions, joined) {
        assert(conditions[0] == is_not_to_listed(constants));
        assert(conditions[1] == is_counted(constants)[0]);
        assert(evaluate(conditions[0], joined) == Value::Boolean(true));
        assert(evaluate(conditions[1], joined) == Value::Boolean(true));
        assert(passes_all(seq![is_not_to_listed(constants)], joined));
        // Not to a listed address: neither the mark nor the state says so.
        assert(or(listed) != Value::Boolean(true)) by {
            if or(listed) == Value::Boolean(true) {
                assert(evaluate(is_sale_to_listed(constants)[0], joined) == Value::Boolean(true));
                assert(passes_all(is_sale_to_listed(constants), joined));
            }
        }
        if joined[2] == Value::Boolean(true) {
            assert(listed[0] == Value::Boolean(true));
        }
        if of_states == Value::Boolean(true) {
            assert(listed[1] == Value::Boolean(true));
        }
        // Counted: one of the three is true, which can only be the price.
        assert(counted.contains(Value::Boolean(true)));
        let i = choose|i: int| 0 <= i < counted.len() && counted[i] == Value::Boolean(true);
        assert(i == 1);
    }
}

/// A sale to a listed address is counted, whatever its price is.
pub proof fn sale_to_listed_is_counted(joined: Row, constants: Row)
    requires
        joined.len() == 4,
        is_text_or_null(joined[1]),
        is_condition(joined[2]),
        joined[3] is Null || is_price(joined[3]),
        are_values_of_query(constants),
        passes_all(is_sale_to_listed(constants), joined),
    ensures
        passes_all(is_counted(constants), joined),
{
    let states = compared_states(joined[1], constants);
    let of_states = or(states);
    let high = compare(joined[3], CompareType::Greater, constants[11]);
    assert(are_conditions(states));
    assert(is_condition(of_states));
    assert(is_condition(high));
    listed_is_evaluated(joined, 2, 1, constants);
    price_is_compared(joined, 3, constants);
    let listed = seq![joined[2], of_states];
    let counted = seq![joined[2], high, of_states];
    assert(are_conditions(listed));
    assert(are_conditions(counted));
    assert(evaluate(is_counted(constants)[0], joined) == or(counted)) by {
        reveal_with_fuel(evaluate, 2);
        reveal_with_fuel(evaluate_operands, 2);
        listed_states_are_evaluated(joined, 1, constants);
        assert(evaluate_operands(
            seq![Expression::Column(2), is_high_price(3, constants), is_listed_state(1, constants)],
            joined,
        ) =~= counted);
    }
    assert(evaluate(is_sale_to_listed(constants)[0], joined) == Value::Boolean(true));
    assert(or(listed) == Value::Boolean(true));
    assert(listed.contains(Value::Boolean(true)));
    let i = choose|i: int| 0 <= i < listed.len() && listed[i] == Value::Boolean(true);
    if i == 0 {
        assert(counted[0] == Value::Boolean(true));
    } else {
        assert(counted[2] == Value::Boolean(true));
    }
    assert(counted.contains(Value::Boolean(true)));
    assert(or(counted) == Value::Boolean(true));
}

/// What the condition on the state is on a row.
pub proof fn listed_states_are_evaluated(row: Row, state: int, constants: Row)
    ensures
        evaluate(is_listed_state(state, constants), row) == or(
            compared_states(row[state], constants),
        ),
{
    reveal_with_fuel(evaluate, 3);
    reveal_with_fuel(evaluate_operands, 3);
    let states = is_listed_state(state, constants);
    assert(evaluate_operands(states->Or_0, row) =~= compared_states(row[state], constants));
}

/// The addresses with their marks have the state in column 2 and the mark in column 3, and
/// the key that they had before in column 0.
pub proof fn marked_addresses_have_values(addresses: Rows, constants: Row, function: PivotFunction)
    requires
        forall|address: Row| #[trigger]
            addresses.count(address) > 0 ==> address.len() == 3 && is_text_or_null(address[2]),
    ensures
        forall|marked: Row| #[trigger]
            marked_addresses(addresses, constants, function).count(marked) > 0 ==> marked.len() == 4
                && is_text_or_null(marked[2]) && is_condition(marked[3]),
{
    assert forall|marked: Row| #[trigger]
        marked_addresses(addresses, constants, function).count(marked) > 0 implies marked.len() == 4
        && is_text_or_null(marked[2]) && is_condition(marked[3]) by {
        let address = find_source_of_marked_address(addresses, constants, function, marked);
    }
}

/// The address that an address with its mark is made of.
pub proof fn find_source_of_marked_address(
    addresses: Rows,
    constants: Row,
    function: PivotFunction,
    marked: Row,
) -> (address: Row)
    requires
        marked_addresses(addresses, constants, function).count(marked) > 0,
    ensures
        addresses.count(address) > 0,
        marked.len() == 4,
        marked[0] == address[0],
        marked[2] == address[2],
        is_condition(marked[3]),
{
    let with_starts = project(addresses, address_and_start_of_zip(function));
    let others = list_rows(listed_starts(constants));
    let with_marks = mark_join(with_starts, others, is_listed_start());
    let with_mark = find_source_of_projected(with_marks, address_and_mark(), marked);
    let with_start = find_source_of_marked(with_starts, others, is_listed_start(), with_mark);
    let address = find_source_of_projected(addresses, address_and_start_of_zip(function), with_start);
    reveal_with_fuel(evaluate, 2);
    assert(with_start.len() == 4);
    assert(with_start[0] == address[0] && with_start[2] == address[2]);
    assert(with_mark[4] == find_mark(with_start, others, is_listed_start()));
    assert(with_mark[0] == with_start[0] && with_mark[2] == with_start[2]);
    assert(marked.len() == 4);
    assert(marked[0] == with_mark[0] && marked[2] == with_mark[2] && marked[3] == with_mark[4]);
    address
}

/// The sales to the addresses have the state in column 1, the mark in column 2 and the price
/// in column 3.
pub proof fn joined_rows_have_values(all: JoinedRows)
    requires
        have_values(all),
    ensures
        forall|joined: Row| #[trigger]
            all.sales_to_addresses().count(joined) > 0 ==> joined.len() == 4 && is_text_or_null(
                joined[1],
            ) && is_condition(joined[2]) && (joined[3] is Null || is_price(joined[3])),
{
    joined_rows_have_widths(all.sales, all.days, all.customers);
    let on_days = sales_on_days(all.sales, all.days);
    assert forall|joined: Row| #[trigger]
        all.sales_to_addresses().count(joined) > 0 implies joined.len() == 4 && is_text_or_null(
        joined[1],
    ) && is_condition(joined[2]) && (joined[3] is Null || is_price(joined[3])) by {
        let (address, to_customer) = find_address_and_sale(
            all.addresses,
            all.sales_to_customers(),
            joined,
        );
        let (customer, on_day) = find_customer_and_sale(all.customers, on_days, to_customer);
        let (sale, day) = find_sale_and_day(all.sales, all.days, on_day);
        assert(joined[3] == sale[1]);
    }
}

} // verus!
