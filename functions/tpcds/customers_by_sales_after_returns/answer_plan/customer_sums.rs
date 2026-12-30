//! The plan as a function of the sales and the returns that it is given, and what leaving out
//! sales by their customer does to its sums: only the sums of those customers are missing.

use super::column_values::{
    aggregated_have, aggregated_are_wide, all_are_wide, all_have, is_decimal_or_null, joined_have,
    projected_are_wide, projected_have, sums_are_decimals,
};
use super::group_lost_rows::{aggregate_returns_row_of_each_group, is_row_of_a_group, row_of_group};
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_by_column::{aggregated_lose, is_lost_at, joined_lose, projected_lose};
use super::plan_parts::{
    c, customer_and_quantities, customer_and_sales, customer_and_sum, is_returned_sale, key_only,
    sum_of_sales,
};
use sql_semantics::facts::projected_rows::{
    fewer_rows_have_fewer_projected, projected_row_has_a_source,
};
use sql_semantics::sql::aggregate::{
    aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key, has_values,
    select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The sales with a return, once for each such return.
pub open spec fn sales_with_returns(sales: Rows, returned: Rows) -> Rows {
    project(filter(product(sales, returned), is_returned_sale()), customer_and_quantities())
}

/// What each of these sales comes to, with its customer.
pub open spec fn amounts_of(sales: Rows, returned: Rows) -> Rows {
    project(sales_with_returns(sales, returned), customer_and_sales())
}

/// The sum of each customer.
pub open spec fn sums_of(sales: Rows, returned: Rows) -> Rows {
    project(
        aggregate(amounts_of(sales, returned), key_only(), sum_of_sales()),
        customer_and_sum(),
    )
}

/// True for a number that is not above `bound`.
pub open spec fn is_up_to(bound: int) -> spec_fn(Value) -> bool {
    |value: Value| value matches Value::Integer(number) && number <= bound
}

/// True for a number and for NULL.
pub open spec fn is_number_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Integer
}

/// Whether the number in `column` is not above `bound`.
pub open spec fn is_within(column: int, bound: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(c(column)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(Value::Integer(bound))),
        },
    ]
}

/// The sales to the customers with a key up to `bound`.
pub open spec fn first_sales(sales: Rows, bound: int) -> Rows {
    filter(sales, is_within(2, bound))
}

/// The returns of the tickets with a number up to `bound`.
pub open spec fn first_returns(returned: Rows, bound: int) -> Rows {
    filter(returned, is_within(1, bound))
}

/// The comparison with the bound, for a number and for NULL.
pub proof fn numbers_within_bound(row: Row, column: int, bound: int)
    requires
        is_number_or_null()(row[column]),
    ensures
        passes_all(is_within(column, bound), row) == is_up_to(bound)(row[column]),
{
    let conditions = is_within(column, bound);
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(conditions[0], row) == compare(
        row[column],
        CompareType::LessEqual,
        Value::Integer(bound),
    ));
    if is_up_to(bound)(row[column]) {
        assert(evaluate(conditions[0], row) == Value::Boolean(true));
    } else {
        assert(evaluate(conditions[0], row) != Value::Boolean(true));
        assert(!passes_all(conditions, row)) by {
            assert(conditions[0] == is_within(column, bound)[0]);
        }
    }
}

/// The first sales are all sales but for some to other customers.
pub proof fn first_sales_have_all_but(sales: Rows, bound: int)
    requires
        all_have(sales, 2, is_number_or_null()),
    ensures
        has_all_but(first_sales(sales, bound), sales, is_lost_at(2, is_up_to(bound))),
        all_have(first_sales(sales, bound), 2, is_up_to(bound)),
{
    let kept = first_sales(sales, bound);
    let is_lost = is_lost_at(2, is_up_to(bound));
    assert forall|row: Row| #![trigger sales.count(row)] #![trigger is_lost(row)]
        sales.count(row) > kept.count(row) implies is_lost(row) by {
        numbers_within_bound(row, 2, bound);
    }
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 2 < row.len() && is_up_to(
        bound,
    )(row[2]) by {
        assert(sales.count(row) > 0);
        numbers_within_bound(row, 2, bound);
    }
}

/// What is true of the customer of every sale is true of the customer of every sum.
pub proof fn sums_have(sales: Rows, returned: Rows, is_good: spec_fn(Value) -> bool)
    requires
        all_have(sales, 2, is_good),
    ensures
        all_have(amounts_of(sales, returned), 0, is_good),
        all_have(sums_of(sales, returned), 0, is_good),
{
    joined_have(sales, returned, is_returned_sale(), 2, is_good);
    projected_have(
        filter(product(sales, returned), is_returned_sale()),
        customer_and_quantities(),
        2,
        0,
        is_good,
    );
    projected_have(sales_with_returns(sales, returned), customer_and_sales(), 0, 0, is_good);
    let amounts = amounts_of(sales, returned);
    aggregated_have(amounts, key_only(), sum_of_sales(), 0, 0, is_good);
    projected_have(
        aggregate(amounts, key_only(), sum_of_sales()),
        customer_and_sum(),
        0,
        0,
        is_good,
    );
}

/// The sums have two columns, and the second one is a decimal or NULL.
pub proof fn sums_are_customers_with_decimals(sales: Rows, returned: Rows)
    ensures
        all_are_wide(sums_of(sales, returned), 2),
        all_have(sums_of(sales, returned), 1, is_decimal_or_null(2)),
{
    let amounts = amounts_of(sales, returned);
    let groups = aggregate(amounts, key_only(), sum_of_sales());
    projected_are_wide(groups, customer_and_sum());
    sums_are_decimals(amounts, key_only(), sum_of_sales(), 0, c(1), 2);
    projected_have(groups, customer_and_sum(), 1, 1, is_decimal_or_null(2));
}

/// Leaving out the sales to some customers leaves out only the sums of these customers.
pub proof fn sums_lose_other_customers(
    kept: Rows,
    all: Rows,
    returned: Rows,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(2, is_kept)),
        all_have(kept, 2, is_kept),
        all_are_wide(all, 5),
    ensures
        has_all_but(sums_of(kept, returned), sums_of(all, returned), is_lost_at(0, is_kept)),
{
    let is_lost = is_lost_at(2, is_kept);
    let is_lost_after = is_lost_at(0, is_kept);
    let outputs = customer_and_quantities();
    assert(has_all_but(returned, returned, is_never_lost()));
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), returned.count(other)]
        all.count(row) > 0 && returned.count(other) > 0 && (is_lost(row) || is_never_lost()(other))
            && passes_all(is_returned_sale(), row + other) implies is_lost_after(
        evaluate_each(outputs, row + other),
    ) by {
        let pair = row + other;
        assert(pair[2] == row[2]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
    }
    joined_lose(
        (kept, all, is_lost),
        (returned, returned, is_never_lost()),
        is_returned_sale(),
        outputs,
        is_lost_after,
    );
    projected_lose(
        sales_with_returns(kept, returned),
        sales_with_returns(all, returned),
        customer_and_sales(),
        0,
        0,
        is_kept,
    );
    sums_have(kept, returned, is_kept);
    let (some, more) = (amounts_of(kept, returned), amounts_of(all, returned));
    aggregated_lose(some, more, key_only(), sum_of_sales(), 0, 0, is_kept);
    projected_lose(
        aggregate(some, key_only(), sum_of_sales()),
        aggregate(more, key_only(), sum_of_sales()),
        customer_and_sum(),
        0,
        0,
        is_kept,
    );
}

/// Whether an amount is known and its customer is not.
pub open spec fn has_amount_and_no_customer() -> Seq<Expression> {
    seq![
        Expression::IsNull(Box::new(c(0))),
        Expression::Not(Box::new(Expression::IsNull(Box::new(c(1))))),
    ]
}

/// The amounts without a customer that come from the returns of the first tickets.
pub open spec fn amounts_without_customer(sales: Rows, returned: Rows, last_ticket: int) -> Rows {
    filter(
        amounts_of(sales, first_returns(returned, last_ticket)),
        has_amount_and_no_customer(),
    )
}

/// The amounts from some of the returns are among all amounts.
proof fn fewer_returns_have_fewer_amounts(sales: Rows, returned: Rows, last_ticket: int)
    ensures
        amounts_of(sales, first_returns(returned, last_ticket)).subset_of(
            amounts_of(sales, returned),
        ),
{
    let first = first_returns(returned, last_ticket);
    let is_any = |row: Row| true;
    assert(has_all_but(sales, sales, is_never_lost()));
    assert(has_all_but(first, returned, is_any));
    joined_lose(
        (sales, sales, is_never_lost()),
        (first, returned, is_any),
        is_returned_sale(),
        customer_and_quantities(),
        is_any,
    );
    fewer_rows_have_fewer_projected(
        sales_with_returns(sales, first),
        sales_with_returns(sales, returned),
        customer_and_sales(),
    );
}

/// If there is an amount without a customer, the sum of the sales without a customer is not
/// NULL.
pub proof fn sum_without_customer_is_known(
    sales: Rows,
    returned: Rows,
    last_ticket: int,
    row: Row,
)
    requires
        amounts_without_customer(sales, returned, last_ticket).len() > 0,
        sums_of(sales, returned).count(row) > 0,
        row[0] == Value::Null,
    ensures
        row[1] != Value::Null,
{
    let amounts = amounts_of(sales, returned);
    let (groups, functions) = (key_only(), sum_of_sales());
    let summed = aggregate(amounts, groups, functions);
    // The amount that is known.
    let found = amounts_without_customer(sales, returned, last_ticket);
    let known = found.choose();
    fewer_returns_have_fewer_amounts(sales, returned, last_ticket);
    assert(found.count(known) > 0);
    assert(amounts.count(known) > 0);
    let conditions = has_amount_and_no_customer();
    assert(passes_all(conditions, known));
    reveal_with_fuel(evaluate, 3);
    assert(evaluate(conditions[0], known) == Value::Boolean(true));
    assert(evaluate(conditions[1], known) == Value::Boolean(true));
    assert(known[0] == Value::Null && known[1] != Value::Null);
    // The group of the row.
    projected_row_has_a_source(summed, customer_and_sum(), row);
    let group_row = choose|group_row: Row| #[trigger]
        summed.count(group_row) > 0 && evaluate_each(customer_and_sum(), group_row) == row;
    assert(row[0] == evaluate(customer_and_sum()[0], group_row));
    assert(row[1] == evaluate(customer_and_sum()[1], group_row));
    aggregate_returns_row_of_each_group(amounts, groups, functions, group_row);
    assert(is_row_of_a_group(amounts, groups, functions, group_row));
    let source = choose|source: Row|
        #![trigger amounts.count(source)]
        amounts.count(source) > 0 && group_row == row_of_group(
            amounts,
            groups,
            functions,
            evaluate_group_key(groups, source),
        );
    let key = evaluate_group_key(groups, source);
    let group = select_group(amounts, groups, key);
    let results = evaluate_aggregates(functions, group);
    assert(key.len() == 1 && group_row == key + results);
    assert(key[0] == Value::Null);
    assert(evaluate_group_key(groups, known) =~= key) by {
        assert(evaluate_group_key(groups, known)[0] == evaluate(groups[0], known));
    }
    assert(group.count(known) > 0);
    assert(evaluate(c(1), known) != Value::Null);
    assert(has_values(c(1), group));
    assert(results[0] == evaluate_aggregate(functions[0], group));
    assert(group_row[1] == results[0]);
}

} // verus!
