//! The returns as rows of the plan. A return has numbers for its customer and its state that say
//! which values its row has, so that the sums of a list of returns are those of a group of rows.

use super::customer_lists::{
    Returned, StateSum, add_up, add_up_from, amount_of, are_sums_from, has_state, is_sum_from,
    one_of_each, one_with_amount,
};
use super::plan_parts::{customer_and_state, sum_of_amounts};
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::sql::aggregate::{
    evaluate_aggregates, evaluate_group_key, has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The number of an address without a state. No text has these two bytes.
pub const NO_STATE: u16 = 0xffff;

/// The customer with a number: 0 is no customer, and the others are one more than their key.
pub open spec fn customer_value(number: int) -> Value {
    if number == 0 {
        Value::Null
    } else {
        Value::Integer(number - 1)
    }
}

/// The state with a number.
pub open spec fn state_value(state: u16) -> Value {
    if state == NO_STATE {
        Value::Null
    } else {
        Value::Text(seq![(state / 256) as u8, (state % 256) as u8])
    }
}

/// A sum of amounts, or NULL if there is none.
pub open spec fn amount_value(has_amount: bool, digits: int) -> Value {
    if has_amount {
        Value::Decimal { digits, scale: 2 }
    } else {
        Value::Null
    }
}

/// Which customers a list of returns can have: the one at place `p` has the number
/// `first + p * step`.
pub struct Places {
    pub first: int,
    pub step: int,
}

impl Places {
    pub open spec fn number_at(self, place: int) -> int {
        self.first + place * self.step
    }
}

/// The row of a return: state, customer and amount.
pub open spec fn row_of(places: Places, returned: Returned) -> Row {
    seq![
        state_value(returned.state),
        customer_value(places.number_at(returned.customer as int)),
        amount_value(returned.has_amount, returned.amount as int),
    ]
}

/// The rows of the first `end` returns.
pub open spec fn rows_before(places: Places, entries: Seq<Returned>, end: int) -> Rows
    decreases end,
{
    if end <= 0 {
        Multiset::empty()
    } else {
        rows_before(places, entries, end - 1).insert(row_of(places, entries[end - 1]))
    }
}

/// Whether a return without an amount has 0 in its place.
pub open spec fn have_zeros(entries: Seq<Returned>) -> bool {
    forall|i: int|
        0 <= i < entries.len() ==> (#[trigger] entries[i]).has_amount || entries[i].amount == 0
}

/// The customer and the state of a group.
pub open spec fn key_of(places: Places, place: int, state: u16) -> Row {
    seq![customer_value(places.number_at(place)), state_value(state)]
}

/// The row that the plan has for a sum: customer, state and sum.
pub open spec fn sum_row(places: Places, place: int, found: StateSum) -> Row {
    key_of(places, place, found.state).push(amount_value(found.has_sum, found.sum as int))
}

/// Other numbers are other states.
pub proof fn states_differ(first: u16, second: u16)
    ensures
        (state_value(first) == state_value(second)) == (first == second),
{
    if first != NO_STATE && second != NO_STATE && state_value(first) == state_value(second) {
        let (a, b) = (state_value(first)->Text_0, state_value(second)->Text_0);
        assert(a[0] == b[0] && a[1] == b[1]);
        assert(first == (first / 256) * 256 + first % 256);
        assert(second == (second / 256) * 256 + second % 256);
    }
}

/// Other places are other customers.
pub proof fn customers_differ(places: Places, first: int, second: int)
    requires
        places.first >= 0,
        places.step > 0,
        first >= 0,
        second >= 0,
    ensures
        (customer_value(places.number_at(first)) == customer_value(places.number_at(second))) == (
        first == second),
{
    assert(first != second ==> first * places.step != second * places.step) by (nonlinear_arith)
        requires
            places.step > 0,
    ;
    assert(first * places.step >= 0 && second * places.step >= 0) by (nonlinear_arith)
        requires
            places.step > 0,
            first >= 0,
            second >= 0,
    ;
}

/// Other groups have other keys.
pub proof fn keys_differ(places: Places, place: int, state: u16, other: int, other_state: u16)
    requires
        places.first >= 0,
        places.step > 0,
        place >= 0,
        other >= 0,
    ensures
        (key_of(places, place, state) == key_of(places, other, other_state)) == (place == other
            && state == other_state),
{
    let (one, two) = (key_of(places, place, state), key_of(places, other, other_state));
    customers_differ(places, place, other);
    states_differ(state, other_state);
    if one == two {
        assert(one[0] == two[0] && one[1] == two[1]);
    }
}

/// The key of the group that a return is in.
pub proof fn return_has_its_key(places: Places, returned: Returned)
    ensures
        evaluate_group_key(customer_and_state(), row_of(places, returned)) == key_of(
            places,
            returned.customer as int,
            returned.state,
        ),
{
    let row = row_of(places, returned);
    assert(evaluate_group_key(customer_and_state(), row) =~= key_of(
        places,
        returned.customer as int,
        returned.state,
    ));
}

/// What the returns of a customer from a state add up to is what their rows do.
pub proof fn group_has_the_sums(
    places: Places,
    entries: Seq<Returned>,
    end: int,
    place: int,
    state: u16,
)
    requires
        places.first >= 0,
        places.step > 0,
        place >= 0,
        0 <= end <= entries.len(),
        have_zeros(entries),
    ensures
        ({
            let group = select_group(
                rows_before(places, entries, end),
                customer_and_state(),
                key_of(places, place, state),
            );
            let amount = Expression::Column(2);
            &&& group.len() == add_up(entries, place, state, one_of_each(), end)
            &&& sum(amount, group) == add_up(entries, place, state, amount_of(), end)
            &&& has_values(amount, group) == (add_up(entries, place, state, one_with_amount(), end)
                > 0)
            &&& add_up(entries, place, state, one_with_amount(), end) >= 0
        }),
    decreases end,
{
    let key = key_of(places, place, state);
    let amount = Expression::Column(2);
    let groups = customer_and_state();
    let group = select_group(rows_before(places, entries, end), groups, key);
    if end == 0 {
        assert(group =~= Multiset::empty());
        assert(!has_values(amount, group));
    } else {
        group_has_the_sums(places, entries, end - 1, place, state);
        let returned = entries[end - 1];
        let row = row_of(places, returned);
        let earlier = select_group(rows_before(places, entries, end - 1), groups, key);
        return_has_its_key(places, returned);
        keys_differ(places, returned.customer as int, returned.state, place, state);
        if returned.customer == place && returned.state == state {
            assert(group =~= earlier.insert(row));
            sum_adds_a_row(amount, earlier, row);
            assert(evaluate(amount, row) == row[2]);
            if has_values(amount, earlier) {
                let other = choose|other: Row| #[trigger]
                    earlier.count(other) > 0 && evaluate(amount, other) != Value::Null;
                assert(group.count(other) > 0);
            }
            if returned.has_amount {
                assert(group.count(row) > 0);
            }
            if has_values(amount, group) && !returned.has_amount {
                let other = choose|other: Row| #[trigger]
                    group.count(other) > 0 && evaluate(amount, other) != Value::Null;
                assert(earlier.count(other) > 0);
            }
        } else {
            assert(group =~= earlier);
        }
    }
}

/// A sum of the list of a customer is what the plan has for its group, which has rows.
pub proof fn sum_is_of_its_group(
    places: Places,
    entries: Seq<Returned>,
    place: int,
    found: StateSum,
)
    requires
        places.first >= 0,
        places.step > 0,
        place >= 0,
        have_zeros(entries),
        is_sum_from(entries, place, 0, found),
    ensures
        ({
            let key = key_of(places, place, found.state);
            let group = select_group(
                rows_before(places, entries, entries.len() as int),
                customer_and_state(),
                key,
            );
            &&& group.len() > 0
            &&& key + evaluate_aggregates(sum_of_amounts(), group) == sum_row(places, place, found)
        }),
{
    let end = entries.len() as int;
    let key = key_of(places, place, found.state);
    let group = select_group(rows_before(places, entries, end), customer_and_state(), key);
    group_has_the_sums(places, entries, end, place, found.state);
    assert(key + evaluate_aggregates(sum_of_amounts(), group) =~= sum_row(places, place, found));
}

/// Every return is in the group of one of the sums of its customer.
pub proof fn return_is_in_a_sum(
    places: Places,
    entries: Seq<Returned>,
    i: int,
    sums: Seq<StateSum>,
) -> (k: int)
    requires
        0 <= i < entries.len(),
        are_sums_from(entries, entries[i].customer as int, 0, sums),
    ensures
        0 <= k < sums.len(),
        evaluate_group_key(customer_and_state(), row_of(places, entries[i])) == key_of(
            places,
            entries[i].customer as int,
            sums[k].state,
        ),
{
    let returned = entries[i];
    let place = returned.customer as int;
    return_has_its_key(places, returned);
    return_counts(entries, i, entries.len() as int);
    if !has_state(sums, returned.state) {
        assert(add_up_from(entries, place, returned.state, one_of_each(), 0) == 0);
    }
    choose|k: int| 0 <= k < sums.len() && (#[trigger] sums[k]).state == returned.state
}

/// A return is one of those of its customer and its state.
proof fn return_counts(entries: Seq<Returned>, i: int, end: int)
    requires
        0 <= i < entries.len(),
        0 <= end <= entries.len(),
    ensures
        add_up(entries, entries[i].customer as int, entries[i].state, one_of_each(), end) >= if i
            < end {
            1int
        } else {
            0
        },
    decreases end,
{
    if end > 0 {
        return_counts(entries, i, end - 1);
    }
}

} // verus!
