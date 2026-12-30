//! The states of all addresses. They are in parts that all workers share, and each worker only
//! has a small index of its own: for each range of keys, which parts have some of them.

use super::address_states::{MOST_KEYS, StatePart, is_state_of, with_key};
use super::chain_lists::{items_without_rows_have_none, only_one_item_has_rows};
use dispatch::UnaryError;
use sql_semantics::facts::row_bags::{filtering_each_item_filters_all, rows_of_items};
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// How many keys are in a range.
pub const RANGE_SIZE: usize = 1024;

pub open spec fn states_in_part() -> spec_fn(StatePart) -> Rows {
    |part: StatePart| part.states@
}

pub open spec fn are_right_parts(parts: Seq<StatePart>) -> bool {
    forall|p: int| 0 <= p < parts.len() ==> (#[trigger] parts[p]).is_right()
}

/// The parts that have keys of a range, one more than their numbers, or 0. No more than two
/// can: a part has the keys of a whole batch.
#[derive(Clone, Copy)]
pub struct RangeParts {
    pub one: u32,
    pub other: u32,
}

/// Whether the part has a place for the key.
pub open spec fn has_place(part: StatePart, key: int) -> bool {
    part.first <= key < part.end()
}

pub open spec fn are_apart(first: StatePart, second: StatePart) -> bool {
    first.end() <= second.first || second.end() <= first.first
}

/// Whether the parts of a range are among the first `count`, and share no key.
pub open spec fn is_right_range(parts: Seq<StatePart>, count: int, range: RangeParts) -> bool {
    &&& range.one <= count
    &&& range.other <= count
    &&& range.one > 0 && range.other > 0 ==> range.one != range.other && are_apart(
        parts[range.one - 1],
        parts[range.other - 1],
    )
}

pub open spec fn names_part(range: RangeParts, p: int) -> bool {
    range.one == p + 1 || range.other == p + 1
}

/// Whether the part `p` is found for its keys below `end`.
pub open spec fn is_found(parts: Seq<StatePart>, ranges: Seq<RangeParts>, p: int, end: int) -> bool {
    forall|key: int| #[trigger]
        has_place(parts[p], key) && key < end ==> key / 1024 < ranges.len() && names_part(
            ranges[key / 1024],
            p,
        )
}

pub struct AddressTable {
    parts: AllSent<StatePart>,
    ranges: Vec<RangeParts>,
}

/// Only one part can have a key.
proof fn one_part_has_the_key(parts: Seq<StatePart>, p: int, key: int)
    requires
        are_right_parts(parts),
        0 <= p < parts.len(),
        forall|q: int| 0 <= q < parts.len() && q != p ==> !has_place(#[trigger] parts[q], key),
    ensures
        is_state_of(rows_of_items(parts, states_in_part()), key, parts[p].number_of(key)),
{
    let is_included = |row: Row| row[0] == Value::Integer(key);
    let rows_of = |part: StatePart| states_in_part()(part).filter(is_included);
    filtering_each_item_filters_all(parts, states_in_part(), is_included);
    assert forall|q: int| 0 <= q < parts.len() && q != p implies rows_of(#[trigger] parts[q])
        == Multiset::<Row>::empty() by {
        assert(parts[q].is_right());
        assert(is_state_of(parts[q].states@, key, parts[q].number_of(key)));
        assert(!has_place(parts[q], key));
    }
    only_one_item_has_rows(parts, rows_of, p);
    assert(parts[p].is_right());
    assert(is_state_of(parts[p].states@, key, parts[p].number_of(key)));
    assert(with_key(rows_of_items(parts, states_in_part()), key) == with_key(
        parts[p].states@,
        key,
    ));
}

proof fn no_part_has_the_key(parts: Seq<StatePart>, key: int)
    requires
        are_right_parts(parts),
        forall|q: int| 0 <= q < parts.len() ==> !has_place(#[trigger] parts[q], key),
    ensures
        is_state_of(rows_of_items(parts, states_in_part()), key, None),
{
    let is_included = |row: Row| row[0] == Value::Integer(key);
    let rows_of = |part: StatePart| states_in_part()(part).filter(is_included);
    filtering_each_item_filters_all(parts, states_in_part(), is_included);
    assert forall|q: int| 0 <= q < parts.len() implies rows_of(#[trigger] parts[q]) == Multiset::<
        Row,
    >::empty() by {
        assert(parts[q].is_right());
        assert(is_state_of(parts[q].states@, key, parts[q].number_of(key)));
        assert(!has_place(parts[q], key));
    }
    items_without_rows_have_none(parts, rows_of);
}

/// Adds a part to a range. Fails if two others have keys of it, or if it shares keys with one.
fn add_to_range(parts: &[StatePart], p: usize, range: RangeParts) -> (result: Result<
    RangeParts,
    UnaryError,
>)
    requires
        are_right_parts(parts@),
        p < parts.len(),
        p < u32::MAX,
        is_right_range(parts@, p as int, range),
    ensures
        result matches Ok(more) ==> {
            &&& is_right_range(parts@, p + 1, more)
            &&& names_part(more, p as int)
            &&& forall|q: int| #[trigger] names_part(range, q) && q >= 0 ==> names_part(more, q)
        },
{
    if range.other != 0 {
        return Err(create_error("the addresses are not stored by their keys"));
    }
    if range.one == 0 {
        return Ok(RangeParts { one: p as u32 + 1, other: 0 });
    }
    let (earlier, part) = (&parts[range.one as usize - 1], &parts[p]);
    assert(parts[range.one - 1].is_right() && parts[p as int].is_right());
    if earlier.first + earlier.numbers.len() > part.first && part.first + part.numbers.len()
        > earlier.first {
        return Err(create_error("two addresses may have the same key"));
    }
    Ok(RangeParts { one: range.one, other: p as u32 + 1 })
}

/// Adds a part to the ranges of its keys.
fn add_part(parts: &[StatePart], p: usize, ranges: &mut Vec<RangeParts>) -> (result: Result<
    (),
    UnaryError,
>)
    requires
        are_right_parts(parts@),
        p < parts.len(),
        p < u32::MAX,
        forall|r: int|
            0 <= r < old(ranges).len() ==> is_right_range(
                parts@,
                p as int,
                #[trigger] old(ranges)[r],
            ),
        forall|q: int| 0 <= q < p ==> #[trigger] is_found(parts@, old(ranges)@, q, MOST_KEYS as int),
    ensures
        result is Ok ==> {
            &&& forall|r: int|
                0 <= r < final(ranges).len() ==> is_right_range(
                    parts@,
                    p + 1,
                    #[trigger] final(ranges)[r],
                )
            &&& forall|q: int|
                0 <= q < p + 1 ==> #[trigger] is_found(
                    parts@,
                    final(ranges)@,
                    q,
                    MOST_KEYS as int,
                )
        },
{
    let part = &parts[p];
    assert(parts[p as int].is_right());
    let (first, end) = (part.first, part.first + part.numbers.len());
    if end == first {
        assert(is_found(parts@, ranges@, p as int, MOST_KEYS as int));
        return Ok(());
    }
    let (first_range, last_range) = (first / RANGE_SIZE, (end - 1) / RANGE_SIZE);
    if last_range >= ranges.len() {
        let ghost before = ranges@;
        ranges.resize(last_range + 1, RangeParts { one: 0, other: 0 });
        proof {
            assert forall|r: int| 0 <= r < ranges.len() implies is_right_range(
                parts@,
                p as int,
                #[trigger] ranges[r],
            ) by {
                if r < before.len() {
                    assert(ranges[r] == before[r]);
                }
            }
            assert forall|q: int| 0 <= q < p implies #[trigger] is_found(
                parts@,
                ranges@,
                q,
                MOST_KEYS as int,
            ) by {
                assert(is_found(parts@, before, q, MOST_KEYS as int));
                assert forall|key: int| #[trigger]
                    has_place(parts[q], key) && key < MOST_KEYS implies key / 1024 < ranges.len()
                    && names_part(ranges[key / 1024], q) by {
                    assert(parts[q].is_right());
                    assert(ranges[key / 1024] == before[key / 1024]);
                }
            }
        }
    }
    let mut r = first_range;
    while r <= last_range
        invariant
            are_right_parts(parts@),
            p < parts.len(),
            p < u32::MAX,
            parts[p as int].first == first,
            parts[p as int].end() == end,
            first < end <= MOST_KEYS,
            first_range == first / 1024,
            last_range == (end - 1) / 1024,
            first_range <= r <= last_range + 1,
            last_range < ranges.len(),
            forall|s: int|
                0 <= s < ranges.len() ==> is_right_range(
                    parts@,
                    if s < r {
                        p + 1
                    } else {
                        p as int
                    },
                    #[trigger] ranges[s],
                ),
            forall|q: int| 0 <= q < p ==> #[trigger] is_found(parts@, ranges@, q, MOST_KEYS as int),
            is_found(parts@, ranges@, p as int, r * 1024),
        decreases last_range + 1 - r,
    {
        let ghost before = ranges@;
        let range = add_to_range(parts, p, ranges[r])?;
        ranges[r] = range;
        proof {
            assert forall|s: int| 0 <= s < ranges.len() implies is_right_range(
                parts@,
                if s < r + 1 {
                    p + 1
                } else {
                    p as int
                },
                #[trigger] ranges[s],
            ) by {
                if s != r {
                    assert(ranges[s] == before[s]);
                }
            }
            assert forall|q: int| 0 <= q < p implies #[trigger] is_found(
                parts@,
                ranges@,
                q,
                MOST_KEYS as int,
            ) by {
                assert(is_found(parts@, before, q, MOST_KEYS as int));
                assert forall|key: int| #[trigger]
                    has_place(parts[q], key) && key < MOST_KEYS implies key / 1024 < ranges.len()
                    && names_part(ranges[key / 1024], q) by {
                    assert(names_part(before[key / 1024], q));
                }
            }
            assert forall|key: int| #[trigger]
                has_place(parts[p as int], key) && key < (r + 1) * 1024 implies key / 1024
                < ranges.len() && names_part(ranges[key / 1024], p as int) by {
                if key < r * 1024 {
                    assert(names_part(before[key / 1024], p as int));
                } else {
                    assert(key / 1024 == r);
                }
            }
        }
        r += 1;
    }
    proof {
        assert forall|key: int| #[trigger]
            has_place(parts[p as int], key) && key < MOST_KEYS implies key / 1024 < ranges.len()
            && names_part(ranges[key / 1024], p as int) by {
            assert(key < r * 1024);
        }
        assert(is_found(parts@, ranges@, p as int, MOST_KEYS as int));
    }
    Ok(())
}

impl AddressTable {
    pub closed spec fn is_well_formed(&self) -> bool {
        let parts = self.parts@;
        &&& are_right_parts(parts)
        &&& forall|r: int|
            0 <= r < self.ranges.len() ==> is_right_range(
                parts,
                parts.len() as int,
                #[trigger] self.ranges[r],
            )
        &&& forall|q: int|
            0 <= q < parts.len() ==> #[trigger] is_found(
                parts,
                self.ranges@,
                q,
                MOST_KEYS as int,
            )
    }

    /// Whether these are all addresses.
    pub closed spec fn are_states_of(&self, states: Rows) -> bool {
        &&& self.is_well_formed()
        &&& rows_of_items(self.parts@, states_in_part()) == states
    }

    pub fn create(all_parts: AllSent<StatePart>) -> (result: Result<Self, UnaryError>)
        requires
            are_right_parts(all_parts@),
        ensures
            result matches Ok(table) ==> table.are_states_of(
                rows_of_items(all_parts@, states_in_part()),
            ),
    {
        let parts = all_parts.as_slice();
        let mut ranges: Vec<RangeParts> = Vec::new();
        if parts.len() >= u32::MAX as usize {
            return Err(create_error("the addresses are in too many parts"));
        }
        for p in 0..parts.len()
            invariant
                parts@ == all_parts@,
                parts.len() < u32::MAX,
                are_right_parts(parts@),
                forall|r: int|
                    0 <= r < ranges.len() ==> is_right_range(
                        parts@,
                        p as int,
                        #[trigger] ranges[r],
                    ),
                forall|q: int|
                    0 <= q < p ==> #[trigger] is_found(parts@, ranges@, q, MOST_KEYS as int),
        {
            add_part(parts, p, &mut ranges)?;
        }
        Ok(AddressTable { parts: all_parts, ranges })
    }

    /// The number of the state of an address, or `None` if there is no address with the key.
    #[inline(always)]
    pub fn find(&self, key: i32, Ghost(states): Ghost<Rows>) -> (state: Option<u16>)
        requires
            self.are_states_of(states),
        ensures
            is_state_of(states, key as int, state),
    {
        let parts = self.parts.as_slice();
        let ghost number = key as int;
        proof {
            assert forall|q: int| 0 <= q < parts.len() && has_place(
                #[trigger] parts[q],
                number,
            ) implies number / 1024 < self.ranges.len() && names_part(
                self.ranges[number / 1024],
                q,
            ) by {
                assert(parts[q].is_right());
                assert(is_found(parts@, self.ranges@, q, MOST_KEYS as int));
            }
        }
        if key < 0 || key as usize / RANGE_SIZE >= self.ranges.len() {
            proof {
                no_part_has_the_key(parts@, number);
            }
            return None;
        }
        let range = self.ranges[key as usize / RANGE_SIZE];
        assert(is_right_range(parts@, parts.len() as int, range));
        if range.one > 0 {
            let part = &parts[range.one as usize - 1];
            if key as usize >= part.first && key as usize - part.first < part.numbers.len() {
                let found = part.numbers[key as usize - part.first];
                proof {
                    one_part_has_the_key(parts@, range.one - 1, number);
                }
                return if found == super::address_states::NO_ADDRESS {
                    None
                } else {
                    Some(found)
                };
            }
        }
        if range.other > 0 {
            let part = &parts[range.other as usize - 1];
            if key as usize >= part.first && key as usize - part.first < part.numbers.len() {
                let found = part.numbers[key as usize - part.first];
                proof {
                    one_part_has_the_key(parts@, range.other - 1, number);
                }
                return if found == super::address_states::NO_ADDRESS {
                    None
                } else {
                    Some(found)
                };
            }
        }
        proof {
            no_part_has_the_key(parts@, number);
        }
        None
    }
}

} // verus!
