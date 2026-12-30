//! Why the answer can be taken from the sums of the customers with the smallest keys.
//!
//! The query returns the customers with the smallest sums, and a sum that is NULL is the
//! smallest: that of a customer none of whose returned sales has both a quantity and a price.
//! Of customers with the same sum, the one with the smaller key comes first. So if enough of
//! the customers with a key up to a bound have no sum, every customer with a larger key comes
//! after them. The sales without a customer are one group more, whose key is NULL and so before
//! all others: it comes later if it has a sum, for which one amount is enough.

use super::column_values::{all_are_wide, all_have, is_decimal_or_null};
use super::customer_sums::{
    amounts_without_customer, first_sales, first_sales_have_all_but, is_number_or_null, is_up_to,
    sum_without_customer_is_known, sums_are_customers_with_decimals, sums_have,
    sums_lose_other_customers, sums_of,
};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate,
    open_gate_lets_rows_through, rows_through_gate,
};
use super::kit_lost_rows::has_all_but;
use super::lost_by_column::is_lost_at;
use super::plan_parts::{by_sum_and_customer, c};
use sql_semantics::facts::sorted_rows::{
    can_be_compared, can_be_ordered, have_comparable_keys, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, passes_all, union_all};
use sql_semantics::sql::order::{comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the sum in the second column is NULL.
pub open spec fn has_no_sum() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(1)))]
}

pub open spec fn one_column() -> Seq<Expression> {
    seq![c(0)]
}

pub open spec fn two_columns() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// The columns of a return.
pub open spec fn four_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3)]
}

/// How far the first run of the plan looks: at the customers up to one key, and for an amount
/// without a customer at the tickets up to one number.
pub ghost struct Bounds {
    pub customer: int,
    pub ticket: int,
}

/// The sums of the first customers.
pub open spec fn sums_found(sales: Rows, returned: Rows, bounds: Bounds) -> Rows {
    sums_of(first_sales(sales, bounds.customer), returned)
}

/// One row if the first run is enough: if at least `least` of its sums are NULL, and there is
/// an amount without a customer. Else no row.
pub open spec fn proof_of_enough(sales: Rows, returned: Rows, bounds: Bounds, least: int) -> Rows {
    rows_through_gate(
        gate_for(filter(sums_found(sales, returned, bounds), has_no_sum()), least, true),
        one_column(),
        gate_for(amounts_without_customer(sales, returned, bounds.ticket), 1, true),
    )
}

/// The gate for the rows of the first run, or the one for those of the second run.
pub open spec fn gate_of_run(
    sales: Rows,
    returned: Rows,
    bounds: Bounds,
    least: int,
    is_enough: bool,
) -> Rows {
    gate_for(proof_of_enough(sales, returned, bounds, least), 1, is_enough)
}

/// The returns that the plan runs for again if the first run was not enough: all of them then,
/// and else none.
pub open spec fn returns_to_read_again(
    sales: Rows,
    returned: Rows,
    bounds: Bounds,
    least: int,
) -> Rows {
    rows_through_gate(
        returned,
        four_columns(),
        gate_of_run(sales, returned, bounds, least, false),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(sales: Rows, returned: Rows, bounds: Bounds, least: int) -> Rows {
    union_all(
        rows_through_gate(
            sums_found(sales, returned, bounds),
            two_columns(),
            gate_of_run(sales, returned, bounds, least, true),
        ),
        rows_through_gate(
            sums_of(sales, returns_to_read_again(sales, returned, bounds, least)),
            two_columns(),
            gate_of_run(sales, returned, bounds, least, false),
        ),
    )
}

/// If the first run is enough, both of its tests were passed.
proof fn enough_means_both_tests(sales: Rows, returned: Rows, bounds: Bounds, least: int)
    requires
        proof_of_enough(sales, returned, bounds, least).len() >= 1,
    ensures
        filter(sums_found(sales, returned, bounds), has_no_sum()).len() >= least,
        amounts_without_customer(sales, returned, bounds.ticket).len() >= 1,
{
    let without_sum = filter(sums_found(sales, returned, bounds), has_no_sum());
    let known = amounts_without_customer(sales, returned, bounds.ticket);
    one_gate_is_open(without_sum, least, true);
    one_gate_is_open(known, 1, true);
    let gate = gate_for(without_sum, least, true);
    if known.len() < 1 {
        closed_gate_lets_no_row_through(gate, one_column());
    } else if without_sum.len() < least {
        assert(gate == Multiset::<Row>::empty());
        assert(all_are_wide(gate, 1));
        open_gate_lets_rows_through(gate, one_column());
    }
}

/// The sums can be put in the order of the query.
proof fn sums_can_be_ordered(sums: Rows)
    requires
        all_have(sums, 0, is_number_or_null()),
        all_have(sums, 1, is_decimal_or_null(2)),
    ensures
        can_be_ordered(sums, by_sum_and_customer()),
{
    let keys = by_sum_and_customer();
    assert forall|row: Row, other: Row|
        #![trigger sums.count(row), sums.count(other)]
        sums.count(row) > 0 && sums.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert(is_decimal_or_null(2)(row[1]) && is_decimal_or_null(2)(other[1]));
        assert(is_number_or_null()(row[0]) && is_number_or_null()(other[0]));
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(i == 0 || i == 1);
        }
    }
}

/// A customer up to the bound who has no sum comes before each other customer, and before the
/// sales without a customer if these have a sum.
proof fn customer_without_sum_comes_first(earlier: Row, later: Row, bound: int)
    requires
        is_up_to(bound)(earlier[0]),
        earlier[1] == Value::Null,
        is_number_or_null()(later[0]),
        !is_up_to(bound)(later[0]),
        later[0] == Value::Null ==> later[1] != Value::Null,
    ensures
        comes_before(by_sum_and_customer(), earlier, later),
{
    let keys = by_sum_and_customer();
    reveal_with_fuel(comes_before, 3);
    assert(evaluate(keys[0].expression, earlier) == earlier[1]);
    assert(evaluate(keys[0].expression, later) == later[1]);
    let rest = keys.drop_first();
    assert(rest[0] == keys[1]);
    assert(evaluate(rest[0].expression, earlier) == earlier[0]);
    assert(evaluate(rest[0].expression, later) == later[0]);
}

/// The first of the sums that were found are the first of all sums, if both tests were passed.
proof fn found_sums_are_enough(
    sales: Rows,
    returned: Rows,
    bounds: Bounds,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        all_have(sales, 2, is_number_or_null()),
        all_are_wide(sales, 5),
        0 <= row_count,
        0 <= skipped,
        filter(sums_found(sales, returned, bounds), has_no_sum()).len() >= row_count + skipped,
        amounts_without_customer(sales, returned, bounds.ticket).len() >= 1,
        limit(
            sort(sums_found(sales, returned, bounds), by_sum_and_customer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(sums_of(sales, returned), by_sum_and_customer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let keys = by_sum_and_customer();
    let bound = bounds.customer;
    let first = first_sales(sales, bound);
    let found = sums_found(sales, returned, bounds);
    let all = sums_of(sales, returned);
    first_sales_have_all_but(sales, bound);
    sums_lose_other_customers(first, sales, returned, is_up_to(bound));
    sums_have(first, returned, is_up_to(bound));
    sums_have(sales, returned, is_number_or_null());
    sums_are_customers_with_decimals(sales, returned);
    sums_can_be_ordered(all);
    let without_sum = filter(found, has_no_sum());
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(all.count(row) > 0);
        assert(is_lost_at(0, is_up_to(bound))(row));
        if row[0] == Value::Null {
            sum_without_customer_is_known(sales, returned, bounds.ticket, row);
        }
        assert forall|other: Row| #[trigger] without_sum.count(other) <= before.count(other) by {
            if without_sum.count(other) > 0 {
                assert(found.count(other) > 0);
                assert(found.count(other) <= all.count(other));
                assert(passes_all(has_no_sum(), other));
                assert(evaluate(has_no_sum()[0], other) == Value::Boolean(true));
                assert(other[1] == Value::Null) by {
                    reveal_with_fuel(evaluate, 2);
                }
                customer_without_sum_comes_first(other, row, bound);
            }
        }
        assert(without_sum.add(before.sub(without_sum)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

/// The first of the rows that the chain sorts are the first of all sums.
pub proof fn sorted_rows_give_the_answer(
    sales: Rows,
    returned: Rows,
    bounds: Bounds,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        all_have(sales, 2, is_number_or_null()),
        all_are_wide(sales, 5),
        all_are_wide(returned, 4),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(
                rows_to_sort(sales, returned, bounds, row_count + skipped),
                by_sum_and_customer(),
            ),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(sums_of(sales, returned), by_sum_and_customer()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let found = sums_found(sales, returned, bounds);
    let all = sums_of(sales, returned);
    let again = returns_to_read_again(sales, returned, bounds, least);
    let sums_again = sums_of(sales, again);
    let enough = proof_of_enough(sales, returned, bounds, least);
    let sorted = rows_to_sort(sales, returned, bounds, least);
    one_gate_is_open(enough, 1, true);
    one_gate_is_open(enough, 1, false);
    sums_are_customers_with_decimals(first_sales(sales, bounds.customer), returned);
    sums_are_customers_with_decimals(sales, returned);
    if enough.len() >= 1 {
        open_gate_lets_rows_through(found, two_columns());
        closed_gate_lets_no_row_through(sums_again, two_columns());
        assert(sorted =~= found);
        enough_means_both_tests(sales, returned, bounds, least);
        found_sums_are_enough(sales, returned, bounds, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, two_columns());
        open_gate_lets_rows_through(returned, four_columns());
        assert(again == returned);
        open_gate_lets_rows_through(all, two_columns());
        assert(sorted =~= all);
    }
}

} // verus!
