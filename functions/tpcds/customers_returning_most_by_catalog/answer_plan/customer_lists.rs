//! The returns of a range of customers, in a list for each customer: every return has the place
//! of the return before it that has the same customer. A walk along the list of a customer adds
//! up the amounts for each state.

use vstd::prelude::*;

verus! {

/// The place that stands for the end of a list.
pub const NO_PLACE: u32 = u32::MAX;

/// How many returns can be put in lists at once.
pub const MOST_RETURNS: usize = 0x7fff_ffff;

/// A return with the state of its address.
#[derive(Clone, Copy)]
pub struct Returned {
    /// The place of the customer in the range.
    pub customer: u32,
    /// In hundredths, and 0 if it is NULL.
    pub amount: i32,
    /// The two letters of the state in one number.
    pub state: u16,
    /// Whether the amount is not NULL.
    pub has_amount: bool,
}

/// What the returns of a customer from one state add up to.
#[derive(Clone, Copy)]
pub struct StateSum {
    pub sum: i64,
    pub state: u16,
    /// Whether an amount is not NULL.
    pub has_sum: bool,
}

/// The amount of a return.
pub open spec fn amount_of() -> spec_fn(Returned) -> int {
    |returned: Returned| returned.amount as int
}

/// 1 for each return.
pub open spec fn one_of_each() -> spec_fn(Returned) -> int {
    |returned: Returned| 1int
}

/// 1 for a return with an amount.
pub open spec fn one_with_amount() -> spec_fn(Returned) -> int {
    |returned: Returned|
        if returned.has_amount {
            1int
        } else {
            0
        }
}

/// `value` of the first `end` returns that have this customer and this state, added up.
pub open spec fn add_up(
    entries: Seq<Returned>,
    customer: int,
    state: u16,
    value: spec_fn(Returned) -> int,
    end: int,
) -> int
    decreases end,
{
    if end <= 0 {
        0
    } else {
        let last = entries[end - 1];
        add_up(entries, customer, state, value, end - 1) + if last.customer == customer
            && last.state == state {
            value(last)
        } else {
            0
        }
    }
}

/// Whether `place` is that of the last of the first `end` returns that has this customer.
pub open spec fn is_last_of(entries: Seq<Returned>, customer: int, end: int, place: u32) -> bool {
    if place == NO_PLACE {
        forall|i: int| 0 <= i < end ==> (#[trigger] entries[i]).customer != customer
    } else {
        &&& place < end
        &&& entries[place as int].customer == customer
        &&& forall|i: int| place < i < end ==> (#[trigger] entries[i]).customer != customer
    }
}

/// Whether each of the first `end` returns has the place of the one before it.
pub open spec fn are_links(entries: Seq<Returned>, links: Seq<u32>, end: int) -> bool {
    &&& links.len() == end
    &&& forall|i: int|
        0 <= i < end ==> is_last_of(entries, entries[i].customer as int, i, #[trigger] links[i])
}

/// Links the returns of each of `width` customers. `last` gets the place of the last return of
/// each.
pub fn link_returns(entries: &Vec<Returned>, width: usize, last: &mut Vec<u32>, links: &mut Vec<u32>)
    requires
        entries.len() <= MOST_RETURNS,
        forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).customer < width,
    ensures
        final(last).len() == width,
        forall|c: int|
            0 <= c < width ==> is_last_of(
                entries@,
                c,
                entries.len() as int,
                #[trigger] final(last)[c],
            ),
        are_links(entries@, final(links)@, entries.len() as int),
{
    last.clear();
    last.resize(width, NO_PLACE);
    links.clear();
    for i in 0..entries.len()
        invariant
            entries.len() <= MOST_RETURNS,
            forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).customer < width,
            last.len() == width,
            forall|c: int| 0 <= c < width ==> is_last_of(entries@, c, i as int, #[trigger] last[c]),
            are_links(entries@, links@, i as int),
    {
        let ghost (last_before, links_before) = (last@, links@);
        let customer = entries[i].customer as usize;
        links.push(last[customer]);
        last[customer] = i as u32;
        proof {
            assert forall|c: int| 0 <= c < width implies is_last_of(
                entries@,
                c,
                i + 1,
                #[trigger] last@[c],
            ) by {
                assert(is_last_of(entries@, c, i as int, last_before[c]));
            }
            assert forall|j: int| 0 <= j < i + 1 implies is_last_of(
                entries@,
                entries@[j].customer as int,
                j,
                #[trigger] links@[j],
            ) by {
                if j < i {
                    assert(links@[j] == links_before[j]);
                } else {
                    assert(is_last_of(entries@, customer as int, i as int, last_before[customer as int]));
                }
            }
        }
    }
}

/// Returns of other customers add nothing.
proof fn others_add_nothing(
    entries: Seq<Returned>,
    customer: int,
    state: u16,
    value: spec_fn(Returned) -> int,
    start: int,
    end: int,
)
    requires
        0 <= start <= end <= entries.len(),
        forall|i: int| start <= i < end ==> (#[trigger] entries[i]).customer != customer,
    ensures
        add_up(entries, customer, state, value, end) == add_up(
            entries,
            customer,
            state,
            value,
            start,
        ),
    decreases end - start,
{
    if start < end {
        assert(entries[end - 1].customer != customer);
        others_add_nothing(entries, customer, state, value, start, end - 1);
    }
}

/// What the returns from `end` on add up to.
pub open spec fn add_up_from(
    entries: Seq<Returned>,
    customer: int,
    state: u16,
    value: spec_fn(Returned) -> int,
    end: int,
) -> int {
    add_up(entries, customer, state, value, entries.len() as int) - add_up(
        entries,
        customer,
        state,
        value,
        end,
    )
}

/// Whether `found` is right for the returns from `end` on.
pub open spec fn is_sum_from(
    entries: Seq<Returned>,
    customer: int,
    end: int,
    found: StateSum,
) -> bool {
    let valued = add_up_from(entries, customer, found.state, one_with_amount(), end);
    &&& found.sum == add_up_from(entries, customer, found.state, amount_of(), end)
    &&& add_up_from(entries, customer, found.state, one_of_each(), end) > 0
    &&& valued >= 0
    &&& found.has_sum == (valued > 0)
}

pub open spec fn has_state(sums: Seq<StateSum>, state: u16) -> bool {
    exists|k: int| 0 <= k < sums.len() && (#[trigger] sums[k]).state == state
}

/// Whether `sums` has the sum of every state that a return from `end` on is from, each once.
pub open spec fn are_sums_from(
    entries: Seq<Returned>,
    customer: int,
    end: int,
    sums: Seq<StateSum>,
) -> bool {
    &&& forall|k: int| 0 <= k < sums.len() ==> is_sum_from(entries, customer, end, #[trigger] sums[k])
    &&& forall|j: int, k: int| 0 <= j < k < sums.len() ==> sums[j].state != sums[k].state
    &&& forall|state: u16| !#[trigger] has_state(sums, state) ==> {
        &&& add_up_from(entries, customer, state, amount_of(), end) == 0
        &&& add_up_from(entries, customer, state, one_of_each(), end) == 0
        &&& add_up_from(entries, customer, state, one_with_amount(), end) == 0
    }
}

/// A sum of amounts is far from the limits of its type.
proof fn sum_is_small(entries: Seq<Returned>, customer: int, state: u16, end: int)
    requires
        0 <= end <= entries.len(),
    ensures
        -0x8000_0000 * end <= add_up(entries, customer, state, amount_of(), end) <= 0x8000_0000
            * end,
    decreases end,
{
    if end > 0 {
        sum_is_small(entries, customer, state, end - 1);
    }
}

fn find_state(sums: &Vec<StateSum>, state: u16) -> (found: usize)
    ensures
        found <= sums.len(),
        found < sums.len() ==> sums[found as int].state == state,
        found == sums.len() ==> !has_state(sums@, state),
{
    let mut k = 0;
    while k < sums.len()
        invariant
            k <= sums.len(),
            forall|j: int| 0 <= j < k ==> (#[trigger] sums[j]).state != state,
        decreases sums.len() - k,
    {
        if sums[k].state == state {
            return k;
        }
        k += 1;
    }
    k
}

/// Nothing is added up from the end on.
proof fn no_sums_at_the_end(entries: Seq<Returned>, customer: int)
    ensures
        are_sums_from(entries, customer, entries.len() as int, Seq::empty()),
{
}

/// The step from one return of the customer to the one before it.
proof fn one_more_is_added(
    entries: Seq<Returned>,
    customer: int,
    end: int,
    place: int,
    value: spec_fn(Returned) -> int,
    state: u16,
)
    requires
        0 <= place < end <= entries.len(),
        is_last_of(entries, customer, end, place as u32),
        place < NO_PLACE,
    ensures
        add_up_from(entries, customer, state, value, place) == add_up_from(
            entries,
            customer,
            state,
            value,
            end,
        ) + if entries[place].state == state {
            value(entries[place])
        } else {
            0
        },
{
    others_add_nothing(entries, customer, state, value, place + 1, end);
}

/// Adds up the returns of one customer for each state.
pub fn sum_by_state(
    entries: &Vec<Returned>,
    links: &Vec<u32>,
    last: u32,
    sums: &mut Vec<StateSum>,
    Ghost(customer): Ghost<int>,
)
    requires
        entries.len() <= MOST_RETURNS,
        are_links(entries@, links@, entries.len() as int),
        is_last_of(entries@, customer, entries.len() as int, last),
    ensures
        are_sums_from(entries@, customer, 0, final(sums)@),
{
    sums.clear();
    let mut place = last;
    let ghost mut end = entries.len() as int;
    proof {
        no_sums_at_the_end(entries@, customer);
        assert(sums@ =~= Seq::empty());
    }
    while place != NO_PLACE
        invariant
            entries.len() <= MOST_RETURNS,
            are_links(entries@, links@, entries.len() as int),
            0 <= end <= entries.len(),
            is_last_of(entries@, customer, end, place),
            are_sums_from(entries@, customer, end, sums@),
        decreases end,
    {
        let ghost before = sums@;
        let ghost at = place as int;
        let returned = entries[place as usize];
        let found = find_state(sums, returned.state);
        proof {
            assert forall|state: u16, value: spec_fn(Returned) -> int| #[trigger]
                add_up_from(entries@, customer, state, value, at) == add_up_from(
                    entries@,
                    customer,
                    state,
                    value,
                    end,
                ) + if returned.state == state {
                    value(returned)
                } else {
                    0
                } by {
                one_more_is_added(entries@, customer, end, at, value, state);
            }
            sum_is_small(entries@, customer, returned.state, entries.len() as int);
            sum_is_small(entries@, customer, returned.state, end);
        }
        if found < sums.len() {
            let earlier = sums[found];
            assert(is_sum_from(entries@, customer, end, before[found as int]));
            sums[found] = StateSum {
                sum: earlier.sum + returned.amount as i64,
                state: earlier.state,
                has_sum: earlier.has_sum || returned.has_amount,
            };
        } else {
            sums.push(
                StateSum {
                    sum: returned.amount as i64,
                    state: returned.state,
                    has_sum: returned.has_amount,
                },
            );
        }
        proof {
            assert forall|k: int| 0 <= k < sums@.len() implies is_sum_from(
                entries@,
                customer,
                at,
                #[trigger] sums@[k],
            ) by {
                if k < before.len() {
                    assert(is_sum_from(entries@, customer, end, before[k]));
                    if k != found {
                        assert(sums@[k] == before[k]);
                    }
                }
            }
            assert forall|state: u16| !#[trigger] has_state(sums@, state) implies !has_state(
                before,
                state,
            ) && state != returned.state by {
                if has_state(before, state) {
                    let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).state
                        == state;
                    assert(sums@[k].state == state);
                }
                if state == returned.state {
                    assert(sums@[found as int].state == state);
                }
            }
            end = at;
        }
        place = links[place as usize];
    }
    proof {
        assert forall|state: u16, value: spec_fn(Returned) -> int| #[trigger]
            add_up_from(entries@, customer, state, value, 0) == add_up_from(
                entries@,
                customer,
                state,
                value,
                end,
            ) by {
            others_add_nothing(entries@, customer, state, value, 0, end);
        }
        assert forall|k: int| 0 <= k < sums@.len() implies is_sum_from(
            entries@,
            customer,
            0,
            #[trigger] sums@[k],
        ) by {
            assert(is_sum_from(entries@, customer, end, sums@[k]));
        }
    }
}

} // verus!
