//! Adds up packed numbers of which only the sum is needed.
//!
//! The instructions are not the same for each processor, so `neon` and `avx2` both have an
//! `add_up_at_once`, which promise the same.
//! `avx2_long` is for numbers with more bits than these can read.

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "x86_64")]
mod avx2_long;
#[cfg(target_arch = "aarch64")]
mod neon;

#[cfg(verus_only)]
use crate::facts::differences::{add_to_bits, small_numbers_are_their_bits};
#[cfg(verus_only)]
use crate::scan::decoding::constant_width::number_of_group;
use crate::scan::decoding::constant_width::{LOADED_BYTES, can_read_at_once};
use crate::scan::decoding::packed_numbers::{GROUP_LEN, read_long_group};
#[cfg(verus_only)]
use crate::scan::delta_encoding::bits_of;
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
#[cfg(target_arch = "x86_64")]
use avx2::add_up_at_once;
#[cfg(target_arch = "x86_64")]
use avx2_long::{MOST_BITS_OF_LONG, add_up_long_at_once};
#[cfg(target_arch = "aarch64")]
use neon::add_up_at_once;
use vstd::prelude::*;

verus! {

/// The sum of the next `count` packed numbers, from the one at `first` on.
pub open spec fn sum_of_packed(bytes: Seq<u8>, width: nat, first: int, count: nat) -> int
    decreases count,
{
    if count == 0 {
        0
    } else {
        sum_of_packed(bytes, width, first, (count - 1) as nat) + packed_number(
            bytes,
            width,
            first + count - 1,
        )
    }
}

/// The 64 bits of the sum of the numbers in `group_count` groups, from the one at `first_group` on.
#[inline(always)]
pub fn add_up_packed<const WIDTH: u32>(
    bytes: &[u8],
    first_group: usize,
    group_count: usize,
) -> (sum: u64)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= bytes.len(),
    ensures
        sum == bits_of(
            sum_of_packed(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group,
                (GROUP_LEN * group_count) as nat,
            ),
        ),
{
    proof {
        assert((first_group + group_count) * WIDTH <= u32::MAX * 64) by (nonlinear_arith)
            requires
                first_group + group_count <= u32::MAX,
                WIDTH <= 64,
        ;
    }
    let end = (first_group + group_count) * WIDTH as usize;
    let has_loaded = end + LOADED_BYTES <= bytes.len();
    if can_read_at_once(WIDTH) && has_loaded {
        return add_up_at_once::<WIDTH>(bytes, first_group, group_count);
    }
    // A register of an ARM processor only has two of these numbers, which gains little.
    #[cfg(target_arch = "x86_64")]
    if 0 < WIDTH && WIDTH <= MOST_BITS_OF_LONG && has_loaded {
        return add_up_long_at_once::<WIDTH>(bytes, first_group, group_count);
    }
    add_up_one_by_one::<WIDTH>(bytes, first_group, group_count)
}

/// The same for any width, and up to the end of the bytes.
fn add_up_one_by_one<const WIDTH: u32>(
    bytes: &[u8],
    first_group: usize,
    group_count: usize,
) -> (sum: u64)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= bytes.len(),
    ensures
        sum == bits_of(
            sum_of_packed(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group,
                (GROUP_LEN * group_count) as nat,
            ),
        ),
{
    let width = WIDTH as usize;
    // The numbers at the same place of all groups are added up, so that the compiler can add
    // several of them at once.
    let mut sums: [u64; GROUP_LEN] = [0, 0, 0, 0, 0, 0, 0, 0];
    let ghost mut added = Seq::new(GROUP_LEN as nat, |i: int| 0int);
    proof {
        small_numbers_are_their_bits(0);
        assert forall|i: int| 0 <= i < GROUP_LEN implies #[trigger] sums[i] == bits_of(
            added[i],
        ) by {
            assert(sums[i] == 0u64) by {
                assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i
                    == 7);
            }
            assert(added[i] == 0);
        }
    }
    for group in 0..group_count
        invariant
            width == WIDTH <= 64,
            first_group + group_count <= u32::MAX,
            WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= bytes.len(),
            added.len() == GROUP_LEN,
            forall|i: int| 0 <= i < GROUP_LEN ==> #[trigger] sums[i] == bits_of(added[i]),
            sum_of_eight(added) == sum_of_packed(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group,
                (GROUP_LEN * group) as nat,
            ),
    {
        let place = first_group + group;
        proof {
            a_group_is_there(WIDTH, first_group, group_count, group);
        }
        let start = place * width;
        let numbers = read_long_group::<WIDTH>(bytes, start);
        let ghost before = added;
        proof {
            sum_with_next_group(bytes@, WIDTH, first_group, group, start);
            added = Seq::new(GROUP_LEN as nat, |i: int| before[i] + numbers[i]);
            assert forall|i: int| 0 <= i < GROUP_LEN implies bits_of(before[i]).wrapping_add(
                #[trigger] numbers[i],
            ) == bits_of(added[i]) by {
                add_small_to_bits(before[i], numbers[i]);
            }
        }
        sums =
        [
            sums[0].wrapping_add(numbers[0]),
            sums[1].wrapping_add(numbers[1]),
            sums[2].wrapping_add(numbers[2]),
            sums[3].wrapping_add(numbers[3]),
            sums[4].wrapping_add(numbers[4]),
            sums[5].wrapping_add(numbers[5]),
            sums[6].wrapping_add(numbers[6]),
            sums[7].wrapping_add(numbers[7]),
        ];
    }
    let low = sums[0].wrapping_add(sums[1]).wrapping_add(sums[2]).wrapping_add(sums[3]);
    let high = sums[4].wrapping_add(sums[5]).wrapping_add(sums[6]).wrapping_add(sums[7]);
    proof {
        add_to_bits(added[0], added[1]);
        add_to_bits(added[0] + added[1], added[2]);
        add_to_bits(added[0] + added[1] + added[2], added[3]);
        add_to_bits(added[4], added[5]);
        add_to_bits(added[4] + added[5], added[6]);
        add_to_bits(added[4] + added[5] + added[6], added[7]);
        add_to_bits(
            added[0] + added[1] + added[2] + added[3],
            added[4] + added[5] + added[6] + added[7],
        );
    }
    low.wrapping_add(high)
}

spec fn sum_of_eight(numbers: Seq<int>) -> int {
    numbers[0] + numbers[1] + numbers[2] + numbers[3] + numbers[4] + numbers[5] + numbers[6]
        + numbers[7]
}

/// The bytes of a group are some of those of all groups.
proof fn a_group_is_there(width: u32, first_group: usize, group_count: usize, group: usize)
    requires
        width <= 64,
        group < group_count,
        first_group + group_count <= u32::MAX,
    ensures
        0 <= (first_group + group) * width <= u32::MAX * 64,
        (first_group + group) * width + width <= (first_group + group_count) * width,
{
    let place = first_group + group;
    assert(0 <= place * width <= u32::MAX * 64) by (nonlinear_arith)
        requires
            0 <= place <= u32::MAX,
            width <= 64,
    ;
    assert(place * width + width <= (first_group + group_count) * width) by (nonlinear_arith)
        requires
            place + 1 <= first_group + group_count,
    ;
}

/// The sum with the numbers of one more group, which starts with the byte at `start`.
proof fn sum_with_next_group(
    bytes: Seq<u8>,
    width: u32,
    first_group: usize,
    group: usize,
    start: usize,
)
    requires
        start == (first_group + group) * width,
    ensures
        ({
            let first = GROUP_LEN * first_group;
            let before = sum_of_packed(bytes, width as nat, first, (GROUP_LEN * group) as nat);
            let numbers = Seq::new(8, |i: int| number_of_group(bytes, width, start, i));
            sum_of_packed(bytes, width as nat, first, (GROUP_LEN * (group + 1)) as nat) == before
                + sum_of_eight(numbers)
        }),
{
    one_number_is_added(bytes, width, first_group, group, start, 0);
    one_number_is_added(bytes, width, first_group, group, start, 1);
    one_number_is_added(bytes, width, first_group, group, start, 2);
    one_number_is_added(bytes, width, first_group, group, start, 3);
    one_number_is_added(bytes, width, first_group, group, start, 4);
    one_number_is_added(bytes, width, first_group, group, start, 5);
    one_number_is_added(bytes, width, first_group, group, start, 6);
    one_number_is_added(bytes, width, first_group, group, start, 7);
}

proof fn one_number_is_added(
    bytes: Seq<u8>,
    width: u32,
    first_group: usize,
    group: usize,
    start: usize,
    i: int,
)
    requires
        start == (first_group + group) * width,
        0 <= i < GROUP_LEN,
    ensures
        ({
            let first = GROUP_LEN * first_group;
            let done = GROUP_LEN * group + i;
            sum_of_packed(bytes, width as nat, first, (done + 1) as nat) == sum_of_packed(
                bytes,
                width as nat,
                first,
                done as nat,
            ) + number_of_group(bytes, width, start, i)
        }),
{
    let place = GROUP_LEN * first_group + (GROUP_LEN * group + i);
    assert(place * width == 8 * start + i * width) by (nonlinear_arith)
        requires
            place == 8 * (first_group + group) + i,
            start == (first_group + group) * width,
    ;
}

proof fn add_small_to_bits(before: int, number: u64)
    ensures
        bits_of(before).wrapping_add(number) == bits_of(before + number),
{
    small_numbers_are_their_bits(number);
    add_to_bits(before, number as int);
}

} // verus!
#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::decoding::packed_numbers::read_long_packed_number;
    use crate::test_values::Random;

    fn adds_what_is_read_one_by_one<const WIDTH: u32>() {
        let bytes: [u8; 200] = std::array::from_fn(|_| Random::new().create_value());
        for group_count in 0..=(200 - 8) / WIDTH as usize - 1 {
            let sum = add_up_packed::<WIDTH>(&bytes, 1, group_count);

            let expected = (GROUP_LEN..GROUP_LEN * (1 + group_count))
                .map(|i| read_long_packed_number(&bytes, WIDTH, i))
                .fold(0, u64::wrapping_add);
            assert_eq!(sum, expected);
        }
    }

    #[test]
    fn adds_numbers_of_each_width() {
        adds_what_is_read_one_by_one::<1>();
        adds_what_is_read_one_by_one::<7>();
        adds_what_is_read_one_by_one::<16>();
        adds_what_is_read_one_by_one::<23>();
        adds_what_is_read_one_by_one::<26>();
        adds_what_is_read_one_by_one::<27>();
        adds_what_is_read_one_by_one::<28>();
        adds_what_is_read_one_by_one::<31>();
        adds_what_is_read_one_by_one::<32>();
        adds_what_is_read_one_by_one::<33>();
        adds_what_is_read_one_by_one::<48>();
        adds_what_is_read_one_by_one::<57>();
        adds_what_is_read_one_by_one::<58>();
        adds_what_is_read_one_by_one::<64>();
    }
}
