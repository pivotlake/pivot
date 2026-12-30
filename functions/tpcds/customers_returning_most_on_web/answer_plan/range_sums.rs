//! The sums of all customers of a range: those of each state are added up and counted, and only
//! the sums of the wanted customers are kept.

use super::customer_lists::{
    MOST_RETURNS, NO_PLACE, Returned, StateSum, add_up, add_up_from, are_sums_from, has_state,
    is_last_of, is_sum_from, link_returns, one_of_each, sum_by_state,
};
use super::plan_parts::{customer_and_state, sum_of_amounts};
use super::returned_rows::{
    Places, have_zeros, key_of, keys_differ, return_is_in_a_sum, row_of, rows_before,
    sum_is_of_its_group, sum_row,
};
use dispatch::UnaryError;
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key, select_group};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A sum with the number of its customer.
#[derive(Clone, Copy)]
pub struct CustomerSum {
    pub customer: u64,
    pub found: StateSum,
}

/// The sums of one state, added up.
#[derive(Clone, Copy)]
pub struct StateTotal {
    pub sum: i128,
    /// How many sums there are.
    pub sum_count: u64,
    /// How many of them are not NULL.
    pub value_count: u64,
}

/// How many numbers a state can have.
pub const STATE_COUNT: usize = 65_536;

/// How many sums a state can have.
pub const MOST_SUMS: u64 = 0x3fff_ffff_ffff_ffff;

/// A sum and the place of its customer.
pub struct PlacedSum {
    pub place: int,
    pub found: StateSum,
}

/// `value` of the sums of a state, added up.
pub open spec fn tally(all: Seq<StateSum>, state: int, value: spec_fn(StateSum) -> int) -> int
    decreases all.len(),
{
    if all.len() == 0 {
        0
    } else {
        tally(all.drop_last(), state, value) + if all.last().state == state {
            value(all.last())
        } else {
            0
        }
    }
}

pub open spec fn sum_value() -> spec_fn(StateSum) -> int {
    |found: StateSum|
        if found.has_sum {
            found.sum as int
        } else {
            0
        }
}

pub open spec fn one_of_each_sum() -> spec_fn(StateSum) -> int {
    |found: StateSum| 1int
}

pub open spec fn one_if_value() -> spec_fn(StateSum) -> int {
    |found: StateSum|
        if found.has_sum {
            1int
        } else {
            0
        }
}

/// Whether the total is that of the sums of the state.
pub open spec fn is_total_of(total: StateTotal, all: Seq<StateSum>, state: int) -> bool {
    &&& total.sum == tally(all, state, sum_value())
    &&& total.sum_count == tally(all, state, one_of_each_sum())
    &&& total.value_count == tally(all, state, one_if_value())
    &&& total.value_count <= total.sum_count <= MOST_SUMS
    &&& -0x8000_0000_0000_0000 * total.sum_count <= total.sum <= 0x8000_0000_0000_0000
        * total.sum_count
}

/// Whether there is a total for each state.
pub open spec fn are_totals_of(totals: Seq<StateTotal>, all: Seq<StateSum>) -> bool {
    &&& totals.len() == STATE_COUNT
    &&& forall|state: int|
        0 <= state < STATE_COUNT ==> is_total_of(#[trigger] totals[state], all, state)
}

/// Totals of no sums.
pub fn create_totals() -> (totals: Vec<StateTotal>)
    ensures
        are_totals_of(totals@, Seq::empty()),
{
    let mut totals = Vec::new();
    totals.resize(STATE_COUNT, StateTotal { sum: 0, sum_count: 0, value_count: 0 });
    totals
}

/// Adds a sum to the total of its state.
#[inline(always)]
fn add_to_total(totals: &mut Vec<StateTotal>, found: StateSum, Ghost(all): Ghost<Seq<StateSum>>) -> (result:
    Result<(), UnaryError>)
    requires
        are_totals_of(old(totals)@, all),
    ensures
        result is Ok ==> are_totals_of(final(totals)@, all.push(found)),
{
    let ghost before = totals@;
    let state = found.state as usize;
    let total = totals[state];
    assert(is_total_of(before[state as int], all, state as int));
    if total.sum_count >= MOST_SUMS {
        return Err(create_error("a state has too many sums"));
    }
    totals[state] = StateTotal {
        sum: total.sum + if found.has_sum {
            found.sum as i128
        } else {
            0
        },
        sum_count: total.sum_count + 1,
        value_count: total.value_count + if found.has_sum {
            1
        } else {
            0
        },
    };
    proof {
        assert(all.push(found).drop_last() =~= all);
        assert forall|other: int| 0 <= other < STATE_COUNT implies is_total_of(
            #[trigger] totals@[other],
            all.push(found),
            other,
        ) by {
            assert(is_total_of(before[other], all, other));
        }
    }
    Ok(())
}

/// The sums without the places.
pub open spec fn sums_only(all: Seq<PlacedSum>) -> Seq<StateSum> {
    all.map_values(|placed: PlacedSum| placed.found)
}

/// The rows that the plan has for the sums.
pub open spec fn placed_rows(places: Places, all: Seq<PlacedSum>) -> Seq<Row> {
    all.map_values(|placed: PlacedSum| sum_row(places, placed.place, placed.found))
}

/// Whether `all` has the sums of every customer before `end`, each once.
pub open spec fn are_sums_before(entries: Seq<Returned>, end: int, all: Seq<PlacedSum>) -> bool {
    &&& forall|k: int|
        0 <= k < all.len() ==> 0 <= (#[trigger] all[k]).place < end && is_sum_from(
            entries,
            all[k].place,
            0,
            all[k].found,
        )
    &&& forall|j: int, k: int|
        0 <= j < k < all.len() ==> (#[trigger] all[j]).place != (#[trigger] all[k]).place
            || all[j].found.state != all[k].found.state
    &&& forall|i: int|
        0 <= i < entries.len() && (#[trigger] entries[i]).customer < end ==> has_sum_of(
            all,
            entries[i],
        )
}

/// Whether one of the sums is of the customer and the state of a return.
pub open spec fn has_sum_of(all: Seq<PlacedSum>, returned: Returned) -> bool {
    exists|k: int|
        0 <= k < all.len() && (#[trigger] all[k]).place == returned.customer && all[k].found.state
            == returned.state
}

/// The sums of a customer after those of the customers before.
pub open spec fn place_all(place: int, sums: Seq<StateSum>) -> Seq<PlacedSum> {
    sums.map_values(|found: StateSum| PlacedSum { place, found })
}

proof fn one_more_customer_has_sums(
    entries: Seq<Returned>,
    place: int,
    all: Seq<PlacedSum>,
    sums: Seq<StateSum>,
)
    requires
        0 <= place,
        are_sums_before(entries, place, all),
        are_sums_from(entries, place, 0, sums),
    ensures
        are_sums_before(entries, place + 1, all + place_all(place, sums)),
{
    let more = all + place_all(place, sums);
    let count = all.len() as int;
    assert forall|k: int| 0 <= k < more.len() implies 0 <= (#[trigger] more[k]).place < place + 1
        && is_sum_from(entries, more[k].place, 0, more[k].found) by {
        if k < count {
            assert(more[k] == all[k]);
        } else {
            assert(is_sum_from(entries, place, 0, sums[k - count]));
        }
    }
    assert forall|j: int, k: int| 0 <= j < k < more.len() implies (#[trigger] more[j]).place != (
    #[trigger] more[k]).place || more[j].found.state != more[k].found.state by {
        if j < count {
            assert(more[j] == all[j]);
            if k < count {
                assert(more[k] == all[k]);
            }
        } else {
            assert(sums[j - count].state != sums[k - count].state);
        }
    }
    assert forall|i: int|
        0 <= i < entries.len() && (#[trigger] entries[i]).customer < place + 1 implies has_sum_of(
        more,
        entries[i],
    ) by {
        if entries[i].customer < place {
            let k = choose|k: int|
                0 <= k < all.len() && (#[trigger] all[k]).place == entries[i].customer
                    && all[k].found.state == entries[i].state;
            assert(more[k] == all[k]);
        } else {
            let places = Places { first: 0, step: 1 };
            let k = return_is_in_a_sum(places, entries, i, sums);
            super::returned_rows::return_has_its_key(places, entries[i]);
            keys_differ(places, place, entries[i].state, place, sums[k].state);
            assert(more[count + k].found == sums[k]);
        }
    }
}

/// A row of the list is that of a return.
proof fn row_is_of_a_return(places: Places, entries: Seq<Returned>, end: int, row: Row) -> (i: int)
    requires
        0 <= end <= entries.len(),
        rows_before(places, entries, end).count(row) > 0,
    ensures
        0 <= i < end,
        row == row_of(places, entries[i]),
    decreases end,
{
    if row == row_of(places, entries[end - 1]) {
        end - 1
    } else {
        row_is_of_a_return(places, entries, end - 1, row)
    }
}

/// The sums of all customers are what the plan's `GROUP BY` returns.
pub proof fn all_sums_are_the_groups(
    places: Places,
    entries: Seq<Returned>,
    width: int,
    all: Seq<PlacedSum>,
)
    requires
        places.first >= 0,
        places.step > 0,
        have_zeros(entries),
        forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).customer < width,
        are_sums_before(entries, width, all),
    ensures
        placed_rows(places, all).to_multiset() == aggregate(
            rows_before(places, entries, entries.len() as int),
            customer_and_state(),
            sum_of_amounts(),
        ),
{
    let rows = rows_before(places, entries, entries.len() as int);
    let groups = customer_and_state();
    let keys = all.map_values(|placed: PlacedSum| key_of(places, placed.place, placed.found.state));
    assert(keys.no_duplicates()) by {
        assert forall|j: int, k: int| 0 <= j < k < keys.len() implies keys[j] != keys[k] by {
            assert(all[j].place != all[k].place || all[j].found.state != all[k].found.state);
            keys_differ(
                places,
                all[j].place,
                all[j].found.state,
                all[k].place,
                all[k].found.state,
            );
        }
    }
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(groups, row),
    ) by {
        let i = row_is_of_a_return(places, entries, entries.len() as int, row);
        assert(has_sum_of(all, entries[i]));
        let k = choose|k: int|
            0 <= k < all.len() && (#[trigger] all[k]).place == entries[i].customer
                && all[k].found.state == entries[i].state;
        super::returned_rows::return_has_its_key(places, entries[i]);
        assert(keys[k] == evaluate_group_key(groups, row));
    }
    let made = aggregate_each(keys, rows, groups, sum_of_amounts());
    assert forall|k: int| 0 <= k < keys.len() implies select_group(rows, groups, #[trigger] keys[k]).len()
        > 0 && made[k] == placed_rows(places, all)[k] by {
        assert(all[k].place >= 0);
        sum_is_of_its_group(places, entries, all[k].place, all[k].found);
    }
    assert(made =~= placed_rows(places, all));
    a_row_for_each_key_is_the_aggregate(keys, rows, groups, sum_of_amounts());
}

/// Whether customers are wanted: those with a mark at the place of their number.
pub open spec fn is_marked(marks: Seq<bool>, number: int) -> bool {
    0 <= number < marks.len() && marks[number]
}

/// The sums of the wanted customers among `all`, as they are kept.
pub open spec fn kept_of(places: Places, all: Seq<PlacedSum>, marks: Seq<bool>) -> Seq<CustomerSum>
    decreases all.len(),
{
    if all.len() == 0 {
        Seq::empty()
    } else {
        let earlier = kept_of(places, all.drop_last(), marks);
        let number = places.number_at(all.last().place);
        if is_marked(marks, number) {
            earlier.push(CustomerSum { customer: number as u64, found: all.last().found })
        } else {
            earlier
        }
    }
}

/// Lists that are filled again for each range.
pub struct Workspace {
    pub last: Vec<u32>,
    pub links: Vec<u32>,
    pub sums: Vec<StateSum>,
}

/// Adds up the returns of the customers of a range. The totals of their states get their sums,
/// and `kept` those of the customers with a mark.
pub fn sum_range(
    entries: &Vec<Returned>,
    width: usize,
    first: usize,
    step: usize,
    marks: &Vec<bool>,
    totals: &mut Vec<StateTotal>,
    kept: &mut Vec<CustomerSum>,
    workspace: &mut Workspace,
    Ghost(earlier): Ghost<Seq<StateSum>>,
) -> (result: Result<Ghost<Seq<PlacedSum>>, UnaryError>)
    requires
        entries.len() <= MOST_RETURNS,
        0 < step <= 0x10_0000,
        first < step,
        width <= 0x1_0000_0000,
        forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).customer < width,
        are_totals_of(old(totals)@, earlier),
    ensures
        result matches Ok(all) ==> {
            let places = Places { first: first as int, step: step as int };
            &&& are_sums_before(entries@, width as int, all@)
            &&& are_totals_of(final(totals)@, earlier + sums_only(all@))
            &&& final(kept)@ == old(kept)@ + kept_of(places, all@, marks@)
        },
{
    let ghost places = Places { first: first as int, step: step as int };
    let ghost kept_before = kept@;
    let ghost mut all = Seq::<PlacedSum>::empty();
    link_returns(entries, width, &mut workspace.last, &mut workspace.links);
    assert(earlier + sums_only(all) =~= earlier);
    assert(kept_before + kept_of(places, all, marks@) =~= kept_before);
    for place in 0..width
        invariant
            entries.len() <= MOST_RETURNS,
            0 < step <= 0x10_0000,
            first < step,
            width <= 0x1_0000_0000,
            places == (Places { first: first as int, step: step as int }),
            workspace.last.len() == width,
            forall|c: int|
                0 <= c < width ==> is_last_of(
                    entries@,
                    c,
                    entries.len() as int,
                    #[trigger] workspace.last[c],
                ),
            super::customer_lists::are_links(entries@, workspace.links@, entries.len() as int),
            are_sums_before(entries@, place as int, all),
            are_totals_of(totals@, earlier + sums_only(all)),
            kept@ == kept_before + kept_of(places, all, marks@),
    {
        let last = workspace.last[place];
        sum_by_state(
            entries,
            &workspace.links,
            last,
            &mut workspace.sums,
            Ghost(place as int),
        );
        let ghost sums = workspace.sums@;
        assert(place * step <= 0x1_0000_0000 * 0x10_0000) by (nonlinear_arith)
            requires
                place <= 0x1_0000_0000,
                step <= 0x10_0000,
        ;
        let number = first + place * step;
        let is_wanted = number < marks.len() && marks[number];
        let ghost before = all;
        proof {
            assert(before + place_all(place as int, sums.take(0)) =~= before);
        }
        for k in 0..workspace.sums.len()
            invariant
                sums == workspace.sums@,
                number == places.number_at(place as int),
                is_wanted == is_marked(marks@, number as int),
                all == before + place_all(place as int, sums.take(k as int)),
                are_totals_of(totals@, earlier + sums_only(all)),
                kept@ == kept_before + kept_of(places, all, marks@),
        {
            let found = workspace.sums[k];
            let ghost placed = PlacedSum { place: place as int, found };
            let ghost next = all.push(placed);
            add_to_total(totals, found, Ghost(earlier + sums_only(all)))?;
            if is_wanted {
                kept.push(CustomerSum { customer: number as u64, found });
            }
            proof {
                assert(next =~= before + place_all(place as int, sums.take(k + 1)));
                assert((earlier + sums_only(all)).push(found) =~= earlier + sums_only(next));
                assert(next.drop_last() =~= all);
                assert(kept@ =~= kept_before + kept_of(places, next, marks@));
                all = next;
            }
        }
        proof {
            assert(sums.take(sums.len() as int) =~= sums);
            one_more_customer_has_sums(entries@, place as int, before, sums);
        }
    }
    Ok(Ghost(all))
}

} // verus!
