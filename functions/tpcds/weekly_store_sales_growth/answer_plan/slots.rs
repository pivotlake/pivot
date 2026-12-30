//! The places of weeks and stores in the arrays of sums, and the marks of days.
//!
//! A week or a store has the slot after its number, and slot 0 is for NULL.

use dispatch::UnaryError;
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// How many slots there are for weeks, and for stores. A batch has room for a row of each.
pub const MAX_SLOT_COUNT: usize = 131072;

/// The mark of a group that has a sale. The marks below it are for the days.
pub const SALE_MARK: u8 = 0x80;

/// The week or the store of a slot.
pub open spec fn slot_value(slot: int) -> Value {
    if slot == 0 {
        Value::Null
    } else {
        Value::Integer(slot - 1)
    }
}

/// Whether a week or a store has a slot, if there are enough of them.
pub open spec fn is_slot_value(value: Value) -> bool {
    value == Value::Null || (value is Integer && value->Integer_0 >= 0)
}

pub open spec fn slot_of(value: Value) -> int {
    if value == Value::Null {
        0
    } else {
        value->Integer_0 + 1
    }
}

/// The key of the group of a week and a store.
pub open spec fn key_of(week: int, store: int) -> Row {
    seq![slot_value(week), slot_value(store)]
}

pub proof fn slots_have_their_own_keys(week: int, store: int, other_week: int, other_store: int)
    requires
        0 <= week,
        0 <= store,
        0 <= other_week,
        0 <= other_store,
        key_of(week, store) == key_of(other_week, other_store),
    ensures
        week == other_week,
        store == other_store,
{
    assert(key_of(week, store)[0] == slot_value(week));
    assert(key_of(week, store)[1] == slot_value(store));
    assert(key_of(other_week, other_store)[0] == slot_value(other_week));
    assert(key_of(other_week, other_store)[1] == slot_value(other_store));
}

/// The slot of a week or a store. Fails if it is negative, or too large to have a slot.
#[inline(always)]
pub fn find_slot(value: Option<i32>) -> (slot: Result<usize, UnaryError>)
    ensures
        slot matches Ok(slot) ==> slot < MAX_SLOT_COUNT && slot_value(slot as int) == value_or_null(
            value,
        ),
{
    match value {
        None => Ok(0),
        Some(value) => {
            if 0 <= value && value < MAX_SLOT_COUNT as i32 - 1 {
                Ok(value as usize + 1)
            } else {
                Err(create_error("a week or a store has a number without a place in the sums"))
            }
        },
    }
}

/// The week or the store of a slot.
pub fn find_value_of_slot(slot: usize) -> (value: Option<i32>)
    requires
        slot < MAX_SLOT_COUNT,
    ensures
        value_or_null(value) == slot_value(slot as int),
{
    if slot == 0 {
        None
    } else {
        Some((slot - 1) as i32)
    }
}

pub proof fn nothing_is_marked()
    ensures
        forall|i: int| 0 <= i < 8 ==> !#[trigger] is_marked(0, i),
{
    assert forall|i: int| 0 <= i < 8 implies !#[trigger] is_marked(0, i) by {
        let shift = i as u8;
        assert((0u8 >> shift) & 1 == 0) by (bit_vector);
    }
}

pub proof fn all_are_marked()
    ensures
        forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(u8::MAX, i),
{
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(u8::MAX, i) by {
        let shift = i as u8;
        assert((0xffu8 >> shift) & 1 == 1) by (bit_vector)
            requires
                shift < 8,
        ;
    }
}

/// The mark at `place` is added to `marks`.
pub proof fn one_more_is_marked(marks: u8, place: u8)
    requires
        place < 8,
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks | (1u8 << place), i) == (i == place
                || is_marked(marks, i)),
{
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks | (1u8 << place), i) == (i
        == place || is_marked(marks, i)) by {
        let shift = i as u8;
        assert((((marks | (1u8 << place)) >> shift) & 1 == 1) == (shift == place || ((marks
            >> shift) & 1 == 1))) by (bit_vector)
            requires
                place < 8,
                shift < 8,
        ;
    }
}

/// Whether `day` is the only day that `marks` has. A number that no day has says nothing.
pub open spec fn is_only_day(marks: u8, day: u8) -> bool {
    day < 7 ==> marks == 1u8 << day
}

/// The only day that is marked, or 7 if another number of days is.
pub fn find_only_day(marks: u8) -> (day: u8)
    ensures
        is_only_day(marks, day),
{
    let mut day = 0u8;
    while day < 7
        invariant
            day <= 7,
        decreases 7 - day,
    {
        if marks == 1u8 << day {
            return day;
        }
        day += 1;
    }
    7
}

pub proof fn only_one_is_marked(day: u8)
    requires
        day < 8,
    ensures
        forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(1u8 << day, i) == (i == day),
{
    nothing_is_marked();
    one_more_is_marked(0, day);
    assert(0u8 | (1u8 << day) == 1u8 << day) by (bit_vector);
}

/// Together, two lists of marks have the marks of both.
pub proof fn both_are_marked(marks: u8, more: u8)
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks | more, i) == (is_marked(marks, i)
                || is_marked(more, i)),
        marks | 0 == marks,
{
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks | more, i) == (is_marked(
        marks,
        i,
    ) || is_marked(more, i)) by {
        let shift = i as u8;
        assert((((marks | more) >> shift) & 1 == 1) == (((marks >> shift) & 1 == 1) || ((more
            >> shift) & 1 == 1))) by (bit_vector);
    }
    assert(marks | 0 == marks) by (bit_vector);
}

/// The mark of a sale is the last one.
pub proof fn sale_is_marked_last()
    ensures
        forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(SALE_MARK, i) == (i == 7),
{
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(SALE_MARK, i) == (i == 7) by {
        let shift = i as u8;
        assert(((0x80u8 >> shift) & 1 == 1) == (shift == 7)) by (bit_vector)
            requires
                shift < 8,
        ;
    }
}

} // verus!
