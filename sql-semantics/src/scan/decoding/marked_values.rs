//! Moves values to the rows that have one. A page only has values for these, and a column has a
//! place for each row.

#[cfg(verus_only)]
use crate::pipeline::bitmaps::{count_set_bits, is_bit_set};
use crate::pipeline::blocks::write_block;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use std::hint::select_unpredictable;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// So many rows are done at once. Their marks are one byte.
const GROUP_LEN: usize = 8;

/// How many of the bits of `byte` before the one at `i` are set.
pub open spec fn count_earlier(byte: u8, i: int) -> nat
    decreases i,
{
    if i <= 0 {
        0
    } else if is_marked(byte, i - 1) {
        count_earlier(byte, i - 1) + 1
    } else {
        count_earlier(byte, i - 1)
    }
}

/// `count_earlier` for each byte and each of its bits, and then for all bits. It takes less time to
/// look these up than to count.
exec static EARLIER_COUNTS: [[u8; GROUP_LEN + 1]; 256]
    ensures
        forall|byte: int, i: int|
            0 <= byte < 256 && 0 <= i <= GROUP_LEN ==> #[trigger] EARLIER_COUNTS[byte][i]
                == count_earlier(byte as u8, i),
{
    create_earlier_counts()
}

const fn create_earlier_counts() -> (counts: [[u8; GROUP_LEN + 1]; 256])
    ensures
        forall|byte: int, i: int|
            0 <= byte < 256 && 0 <= i <= GROUP_LEN ==> #[trigger] counts[byte][i] == count_earlier(
                byte as u8,
                i,
            ),
{
    let mut counts = [[0u8;GROUP_LEN + 1];256];
    let mut byte: usize = 0;
    while byte < 256
        invariant
            byte <= 256,
            forall|earlier: int, i: int|
                0 <= earlier < byte && 0 <= i <= GROUP_LEN ==> #[trigger] counts[earlier][i]
                    == count_earlier(earlier as u8, i),
        decreases 256 - byte,
    {
        let mut of_byte = [0u8;GROUP_LEN + 1];
        let mut count: u8 = 0;
        let mut i: usize = 0;
        while i < GROUP_LEN
            invariant
                byte < 256,
                i <= GROUP_LEN,
                count <= i,
                count == count_earlier(byte as u8, i as int),
                forall|k: int|
                    0 <= k < i ==> #[trigger] of_byte[k] == count_earlier(byte as u8, k),
            decreases GROUP_LEN - i,
        {
            of_byte[i] = count;
            if (byte as u8 >> i as u8) & 1 == 1 {
                count += 1;
            }
            i += 1;
        }
        of_byte[GROUP_LEN] = count;
        counts[byte] = of_byte;
        byte += 1;
    }
    counts
}

/// What a row has if the values of all rows with a set bit in `marks` are `values`, where the bit
/// of the first row is at `first_bit`.
pub open spec fn value_of_row<T>(
    values: Seq<T>,
    marks: Seq<u8>,
    first_bit: int,
    row: int,
    default: T,
) -> T {
    if is_bit_set(marks, first_bit + row) {
        values[count_set_bits(marks, first_bit, row as nat) as int]
    } else {
        default
    }
}

/// The first `value_count` of `places` have the values of the rows whose bit in `marks` is set,
/// where that of the first row is at `first_bit`. This moves each value to its row, and writes
/// `default` to the others.
///
/// It starts with the last row, so that no value is replaced before it was moved. The marks of
/// eight rows say where the values of all of them are, so the processor can move these at the same
/// time, and there is no branch that it would have to predict.
pub fn move_to_marked_rows<T: Copy>(
    places: &mut [T],
    value_count: usize,
    marks: &[u8],
    first_bit: usize,
    default: T,
)
    requires
        first_bit + old(places).len() <= 8 * marks.len(),
        first_bit + old(places).len() <= usize::MAX,
        value_count == count_set_bits(marks@, first_bit as int, old(places).len() as nat),
    ensures
        final(places).len() == old(places).len(),
        forall|row: int|
            0 <= row < final(places).len() ==> #[trigger] final(places)[row] == value_of_row(
                old(places)@,
                marks@,
                first_bit as int,
                row,
                default,
            ),
{
    let ghost values = places@;
    let mut left = places.len();
    // The values of the rows that are left.
    let mut values_left = value_count;
    let in_groups = left / GROUP_LEN * GROUP_LEN;
    while left > in_groups
        invariant
            in_groups % GROUP_LEN == 0,
            in_groups <= left <= places.len() == values.len(),
            first_bit + places.len() <= 8 * marks.len(),
            first_bit + places.len() <= usize::MAX,
            values_left == count_set_bits(marks@, first_bit as int, left as nat),
            forall|row: int| 0 <= row < left ==> #[trigger] places[row] == values[row],
            forall|row: int|
                left <= row < places.len() ==> #[trigger] places[row] == value_of_row(
                    values,
                    marks@,
                    first_bit as int,
                    row,
                    default,
                ),
        decreases left,
    {
        left -= 1;
        proof {
            count_is_bounded(marks@, first_bit as int, left as nat);
        }
        let bit = first_bit + left;
        places[left] = if (marks[bit / 8] >> (bit % 8) as u8) & 1 == 1 {
            values_left -= 1;
            places[values_left]
        } else {
            default
        };
    }
    while left > 0
        invariant
            left % GROUP_LEN == 0,
            left <= places.len() == values.len(),
            first_bit + places.len() <= 8 * marks.len(),
            first_bit + places.len() <= usize::MAX,
            values_left == count_set_bits(marks@, first_bit as int, left as nat),
            forall|row: int| 0 <= row < left ==> #[trigger] places[row] == values[row],
            forall|row: int|
                left <= row < places.len() ==> #[trigger] places[row] == value_of_row(
                    values,
                    marks@,
                    first_bit as int,
                    row,
                    default,
                ),
        decreases left,
    {
        left -= GROUP_LEN;
        let byte = read_marks_of_group(marks, first_bit + left);
        let earlier_counts = &EARLIER_COUNTS[byte as usize];
        proof {
            let first = first_bit as int;
            bits_of_two_parts(marks@, first, left as nat, GROUP_LEN as nat);
            count_is_bounded(marks@, first, left as nat);
            earlier_bits_are_counted(marks@, first + left, byte, GROUP_LEN as int);
            assert(earlier_counts[GROUP_LEN as int] == count_earlier(byte, GROUP_LEN as int));
        }
        values_left -= earlier_counts[GROUP_LEN] as usize;
        let of_group = slice_subrange(places, values_left, values_left + GROUP_LEN);
        let group = [
            find_value(of_group, earlier_counts, byte, 0, &default),
            find_value(of_group, earlier_counts, byte, 1, &default),
            find_value(of_group, earlier_counts, byte, 2, &default),
            find_value(of_group, earlier_counts, byte, 3, &default),
            find_value(of_group, earlier_counts, byte, 4, &default),
            find_value(of_group, earlier_counts, byte, 5, &default),
            find_value(of_group, earlier_counts, byte, 6, &default),
            find_value(of_group, earlier_counts, byte, 7, &default),
        ];
        let ghost before = places@;
        write_block(places, left, group);
        proof {
            assert forall|row: int| left <= row < places.len() implies #[trigger] places[row]
                == value_of_row(values, marks@, first_bit as int, row, default) by {
                let i = row - left;
                if i < GROUP_LEN {
                    bits_of_two_parts(marks@, first_bit as int, left as nat, i as nat);
                    earlier_bits_are_counted(marks@, first_bit + left, byte, i);
                    assert(places[row] == group[i]);
                    assert(of_group[count_earlier(byte, i) as int] == before[values_left
                        + count_earlier(byte, i)]);
                } else {
                    assert(places[row] == before[row]);
                }
            }
            assert forall|row: int| 0 <= row < left implies #[trigger] places[row]
                == values[row] by {
                assert(places[row] == before[row]);
            }
        }
    }
}

/// What the row at `i` of a group has, where the values of the group start with the first one of
/// `of_group`.
#[inline(always)]
fn find_value<T: Copy>(
    of_group: &[T],
    earlier_counts: &[u8; GROUP_LEN + 1],
    byte: u8,
    i: usize,
    default: &T,
) -> (value: T)
    requires
        of_group.len() == GROUP_LEN,
        i < GROUP_LEN,
        earlier_counts[i as int] == count_earlier(byte, i as int),
    ensures
        count_earlier(byte, i as int) <= i,
        value == if is_marked(byte, i as int) {
            of_group[count_earlier(byte, i as int) as int]
        } else {
            *default
        },
{
    let earlier = earlier_counts[i];
    proof {
        earlier_count_is_bounded(byte, i as int);
        assert(earlier & 7 == earlier) by (bit_vector)
            requires
                earlier < 8,
        ;
    }
    // This is less than 8 anyway, and the compiler does not check the bounds if it knows that.
    let place = (earlier & 7) as usize;
    let has_value = (byte >> i as u8) & 1 == 1;
    if size_of::<T>() > size_of::<u64>() {
        // The compiler makes a branch of a choice between values that need two registers, but not
        // of one between the places to read them from.
        *select_unpredictable(has_value, &of_group[place], default)
    } else {
        select_unpredictable(has_value, of_group[place], *default)
    }
}

/// The marks of the eight rows whose first bit is at `first_bit`.
#[inline(always)]
fn read_marks_of_group(marks: &[u8], first_bit: usize) -> (byte: u8)
    requires
        first_bit + GROUP_LEN <= 8 * marks.len(),
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] is_marked(byte, i) == is_bit_set(
                marks@,
                first_bit + i,
            ),
{
    let start = first_bit / 8;
    let skipped = (first_bit % 8) as u8;
    let low = marks[start];
    if skipped == 0 {
        return low;
    }
    let high = marks[start + 1];
    let byte = (low >> skipped) | (high << (8 - skipped));
    proof {
        assert forall|i: int| 0 <= i < GROUP_LEN implies #[trigger] is_marked(byte, i)
            == is_bit_set(marks@, first_bit + i) by {
            let place = i as u8;
            assert((byte >> place) & 1 == if skipped + place < 8 {
                (low >> add(skipped, place)) & 1
            } else {
                (high >> sub(add(skipped, place), 8)) & 1
            }) by (bit_vector)
                requires
                    0 < skipped < 8,
                    place < 8,
                    byte == (low >> skipped) | (high << sub(8, skipped)),
            ;
        }
    }
    byte
}

proof fn earlier_count_is_bounded(byte: u8, i: int)
    requires
        0 <= i,
    ensures
        count_earlier(byte, i) <= i,
    decreases i,
{
    if i > 0 {
        earlier_count_is_bounded(byte, i - 1);
    }
}

/// The marks of a group from the bit at `first` on are counted in its byte.
proof fn earlier_bits_are_counted(marks: Seq<u8>, first: int, byte: u8, count: int)
    requires
        0 <= count <= GROUP_LEN,
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] is_marked(byte, i) == is_bit_set(marks, first + i),
    ensures
        count_earlier(byte, count) == count_set_bits(marks, first, count as nat),
        count_earlier(byte, count) <= count,
    decreases count,
{
    if count > 0 {
        earlier_bits_are_counted(marks, first, byte, count - 1);
        assert(is_marked(byte, count - 1) == is_bit_set(marks, first + (count - 1)));
    }
}

/// The bits that are set in the first `count` and in the next `more` ones are those that are set in
/// all of them.
pub proof fn bits_of_two_parts(marks: Seq<u8>, first: int, count: nat, more: nat)
    ensures
        count_set_bits(marks, first, count + more) == count_set_bits(marks, first, count)
            + count_set_bits(marks, first + count, more),
    decreases more,
{
    if more > 0 {
        bits_of_two_parts(marks, first, count, (more - 1) as nat);
    }
}

pub proof fn count_is_bounded(marks: Seq<u8>, first: int, count: nat)
    ensures
        count_set_bits(marks, first, count) <= count,
    decreases count,
{
    if count > 0 {
        count_is_bounded(marks, first, (count - 1) as nat);
    }
}

} // verus!
