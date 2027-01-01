//! Adds up the differences of whole groups, which are packed numbers that a part of the page has
//! one after the other. The compiler makes an own function for each number of bits that these can
//! have.

#[cfg(verus_only)]
use crate::facts::differences::{
    add_to_bits, bits_of_product, bits_of_signed, number_after, small_numbers_are_their_bits,
};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_at_bit;
use crate::pipeline::blocks::write_block;
use crate::scan::decoding::number_sums::add_up_packed;
#[cfg(verus_only)]
use crate::scan::decoding::number_sums::sum_of_packed;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::numbers_without_bits_are_zeros;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, read_long_group, read_long_packed_number};
#[cfg(verus_only)]
use crate::scan::delta_encoding::{bits_of, sum_of_first};
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
use vstd::prelude::*;

verus! {

/// The most bits that a difference can have.
pub const MOST_BITS: u32 = 64;

/// Adds the difference at `i`, which is `smallest + number`.
proof fn add_difference(first_number: int, all: Seq<int>, i: nat, smallest: i64, number: u64)
    requires
        i < all.len(),
        all[i as int] == smallest + number,
    ensures
        number_after(first_number, all, i + 1) == number_after(first_number, all, i).wrapping_add(
            bits_of(smallest as int),
        ).wrapping_add(number),
{
    let before = first_number + sum_of_first(all, i);
    add_to_bits(before, smallest as int);
    small_numbers_are_their_bits(number);
    add_to_bits(before + smallest, number as int);
}

/// How many of the next `most` groups can be read 8 bytes at a time.
#[inline(always)]
pub fn count_groups(part: &[u8], width: u32, first_group: usize, most: usize) -> (count: usize)
    requires
        width <= 64,
        first_group + most <= u32::MAX,
    ensures
        count <= most,
        count == 0 || width == 0 || (first_group + count) * width + 8 <= part.len(),
{
    proof {
        assert((first_group + most) * width <= u32::MAX * 64) by (nonlinear_arith)
            requires
                first_group + most <= u32::MAX,
                width <= 64,
        ;
    }
    if width == 0 || (first_group + most) * width as usize + 8 <= part.len() {
        return most;
    }
    if part.len() < 8 {
        return 0;
    }
    let groups = (part.len() - 8) / width as usize;
    if groups <= first_group {
        return 0;
    }
    proof {
        assert(groups * width <= part.len() - 8) by (nonlinear_arith)
            requires
                groups == (part.len() - 8) / width as int,
                width > 0,
        ;
        assert(groups < first_group + most) by (nonlinear_arith)
            requires
                groups * width + 8 <= part.len(),
                (first_group + most) * width + 8 > part.len(),
        ;
    }
    groups - first_group
}

/// Adding the differences of a group first, and the last number before it later, leads to the same
/// number. `added` are the differences before the one at `i`, which is `smallest + number`.
proof fn add_to_group(
    first_number: int,
    all: Seq<int>,
    start: nat,
    i: nat,
    last: u64,
    added: u64,
    smallest: i64,
    number: u64,
)
    requires
        start + i < all.len(),
        all[(start + i) as int] == smallest + number,
        last.wrapping_add(added) == number_after(first_number, all, start + i),
    ensures
        last.wrapping_add(
            added.wrapping_add(bits_of(smallest as int).wrapping_add(number)),
        ) == number_after(first_number, all, start + i + 1),
{
    add_difference(first_number, all, start + i, smallest, number);
}

/// The next numbers after `last`, for the differences that are `smallest` larger than `numbers`.
#[inline(always)]
pub fn add_up(
    last: u64,
    smallest: u64,
    numbers: [u64; GROUP_LEN],
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
    smallest_number: Ghost<i64>,
) -> (sums: [u64; GROUP_LEN])
    requires
        last == number_after(first_number@, all@, start@),
        smallest == bits_of(smallest_number@ as int),
        start@ + GROUP_LEN <= all@.len(),
        forall|i: int|
            0 <= i < GROUP_LEN ==> all@[start@ + i] == smallest_number@ + #[trigger] numbers[i],
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] sums[i] == number_after(
                first_number@,
                all@,
                (start@ + i + 1) as nat,
            ),
{
    // The differences are added up without `last`, so that the processor can start with a group
    // before it has the last number of the one before.
    let first = smallest.wrapping_add(numbers[0]);
    let second = first.wrapping_add(smallest.wrapping_add(numbers[1]));
    let third = second.wrapping_add(smallest.wrapping_add(numbers[2]));
    let fourth = third.wrapping_add(smallest.wrapping_add(numbers[3]));
    let fifth = fourth.wrapping_add(smallest.wrapping_add(numbers[4]));
    let sixth = fifth.wrapping_add(smallest.wrapping_add(numbers[5]));
    let seventh = sixth.wrapping_add(smallest.wrapping_add(numbers[6]));
    let eighth = seventh.wrapping_add(smallest.wrapping_add(numbers[7]));
    let sums = [
        last.wrapping_add(first),
        last.wrapping_add(second),
        last.wrapping_add(third),
        last.wrapping_add(fourth),
        last.wrapping_add(fifth),
        last.wrapping_add(sixth),
        last.wrapping_add(seventh),
        last.wrapping_add(eighth),
    ];
    proof {
        let number = smallest_number@;
        let added = [0u64, first, second, third, fourth, fifth, sixth, seventh, eighth];
        assert(0u64.wrapping_add(first) == first);
        assert forall|i: int|
            #![trigger added[i]]
            0 <= i < GROUP_LEN && last.wrapping_add(added[i]) == number_after(
                first_number@,
                all@,
                (start@ + i) as nat,
            ) implies last.wrapping_add(added[i + 1]) == number_after(
            first_number@,
            all@,
            (start@ + i + 1) as nat,
        ) by {
            assert(all@[start@ + i] == number + numbers[i]);
            add_to_group(
                first_number@,
                all@,
                start@,
                i as nat,
                last,
                added[i],
                number,
                numbers[i],
            );
        }
        assert(last.wrapping_add(added[0]) == last);
        assert(sums[0] == last.wrapping_add(added[1]));
        assert(sums[1] == last.wrapping_add(added[2]));
        assert(sums[2] == last.wrapping_add(added[3]));
        assert(sums[3] == last.wrapping_add(added[4]));
        assert(sums[4] == last.wrapping_add(added[5]));
        assert(sums[5] == last.wrapping_add(added[6]));
        assert(sums[6] == last.wrapping_add(added[7]));
        assert(sums[7] == last.wrapping_add(added[8]));
    }
    sums
}

/// Reads `count` differences one after the other, from the one at `first` on, and adds them up.
/// Returns the numbers that these lead to. `all` are the differences of the page, where these start
/// at `start`.
pub fn read_few(
    part: &[u8],
    width: u32,
    first: usize,
    count: usize,
    smallest: i64,
    last: u64,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (numbers: [u64; GROUP_LEN])
    requires
        width <= 64,
        count <= GROUP_LEN,
        first + count <= u32::MAX,
        (first + count) * width <= 8 * part.len(),
        start@ + count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < count ==> #[trigger] all@[start@ + i] == smallest + packed_number(
                part@,
                width as nat,
                first + i,
            ),
    ensures
        forall|i: int|
            0 <= i < count ==> #[trigger] numbers[i] == number_after(
                first_number@,
                all@,
                (start@ + i + 1) as nat,
            ),
{
    let smallest_bits = smallest as u64;
    let mut numbers = [0u64;GROUP_LEN];
    let mut last = last;
    proof {
        bits_of_signed(smallest);
    }
    for i in 0..count
        invariant
            width <= 64,
            count <= GROUP_LEN,
            first + count <= u32::MAX,
            (first + count) * width <= 8 * part.len(),
            start@ + count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + i) as nat),
            forall|k: int|
                0 <= k < count ==> #[trigger] all@[start@ + k] == smallest + packed_number(
                    part@,
                    width as nat,
                    first + k,
                ),
            forall|k: int|
                0 <= k < i ==> #[trigger] numbers[k] == number_after(
                    first_number@,
                    all@,
                    (start@ + k + 1) as nat,
                ),
    {
        proof {
            assert((first + i + 1) * width <= (first + count) * width) by (nonlinear_arith)
                requires
                    i + 1 <= count,
            ;
        }
        let number = read_long_packed_number(part, width, first + i);
        last = last.wrapping_add(smallest_bits).wrapping_add(number);
        numbers[i] = last;
        proof {
            assert(all@[start@ + i] == smallest + number);
            add_difference(first_number@, all@, (start@ + i) as nat, smallest, number);
        }
    }
    numbers
}

/// Reads the differences of groups and adds them up. Writes what `convert` makes of the numbers,
/// and returns the last one. `all` are the differences of the page, where these start at `start`.
fn read_groups<const WIDTH: u32, T: Copy, F: Fn(u64) -> T>(
    part: &[u8],
    first_group: usize,
    group_count: usize,
    smallest: i64,
    last: u64,
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (new_last: u64)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
        GROUP_LEN * group_count <= old(places).len(),
        start@ + GROUP_LEN * group_count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
        forall|number: u64| #[trigger] convert.requires((number,)),
    ensures
        final(places).len() == old(places).len(),
        new_last == number_after(
            first_number@,
            all@,
            (start@ + GROUP_LEN * group_count) as nat,
        ),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] final(places)[i],
            ),
{
    let width = WIDTH as usize;
    let smallest_bits = smallest as u64;
    proof {
        bits_of_signed(smallest);
    }
    let mut last = last;
    for group in 0..group_count
        invariant
            width == WIDTH <= 64,
            first_group + group_count <= u32::MAX,
            WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
            GROUP_LEN * group_count <= places.len() == old(places).len(),
            start@ + GROUP_LEN * group_count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + GROUP_LEN * group) as nat),
            forall|i: int|
                0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                    + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
            forall|number: u64| #[trigger] convert.requires((number,)),
            forall|i: int|
                0 <= i < GROUP_LEN * group ==> convert.ensures(
                    (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                    #[trigger] places[i],
                ),
    {
        let place = first_group + group;
        proof {
            assert(place * width + width <= (first_group + group_count) * width)
                by (nonlinear_arith)
                requires
                    place + 1 <= first_group + group_count,
            ;
            assert((first_group + group_count) * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    first_group + group_count <= u32::MAX,
                    width <= 64,
            ;
        }
        let group_start = place * width;
        let numbers = read_long_group::<WIDTH>(part, group_start);
        let ghost group_first = (start@ + GROUP_LEN * group) as nat;
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN implies all@[group_first + i] == smallest
                + #[trigger] numbers[i] by {
                let in_part = GROUP_LEN * first_group + (GROUP_LEN * group + i);
                assert(all@[start@ + (GROUP_LEN * group + i)] == smallest + packed_number(
                    part@,
                    WIDTH as nat,
                    in_part,
                ));
                assert(in_part * width == 8 * group_start + i * width) by (nonlinear_arith)
                    requires
                        in_part == 8 * (first_group + group) + i,
                        group_start == (first_group + group) * width,
                ;
                assert(numbers[i] == number_at_bit(
                    part@,
                    (in_part * width) as nat,
                    WIDTH as nat,
                ));
            }
        }
        let sums = add_up(
            last,
            smallest_bits,
            numbers,
            first_number,
            all,
            Ghost(group_first),
            Ghost(smallest),
        );
        let block = [
            convert(sums[0]),
            convert(sums[1]),
            convert(sums[2]),
            convert(sums[3]),
            convert(sums[4]),
            convert(sums[5]),
            convert(sums[6]),
            convert(sums[7]),
        ];
        write_block(places, GROUP_LEN * group, block);
        last = sums[7];
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN * (group + 1) implies convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] places[i],
            ) by {
                let in_group = i - GROUP_LEN * group;
                if in_group >= 0 {
                    assert(places[i] == block[in_group]);
                    assert(convert.ensures((sums[in_group],), block[in_group]));
                }
            }
        }
    }
    last
}

/// Finds the number after `group_count` groups of differences, as `read_groups` does, but not those
/// before it.
pub fn add_up_groups<const WIDTH: u32>(
    part: &[u8],
    first_group: usize,
    group_count: usize,
    smallest: i64,
    last: u64,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (new_last: u64)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
        start@ + GROUP_LEN * group_count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
    ensures
        new_last == number_after(
            first_number@,
            all@,
            (start@ + GROUP_LEN * group_count) as nat,
        ),
{
    let count = GROUP_LEN * group_count;
    let sum = add_up_packed::<WIDTH>(part, first_group, group_count);
    proof {
        let first = GROUP_LEN * first_group;
        let sum_of_numbers = sum_of_packed(part@, WIDTH as nat, first, count as nat);
        differences_are_added_up(all@, start@, smallest, part@, WIDTH, first, count as nat);
        let before = first_number@ + sum_of_first(all@, start@);
        bits_of_product(smallest, count as u64);
        add_to_bits(before, smallest * count);
        add_to_bits(before + smallest * count, sum_of_numbers);
    }
    last.wrapping_add((smallest as u64).wrapping_mul(count as u64)).wrapping_add(sum)
}

/// The next `count` differences, each of which is `smallest` larger than a packed number, are as
/// large as these numbers and `smallest` as many times.
proof fn differences_are_added_up(
    all: Seq<int>,
    start: nat,
    smallest: i64,
    part: Seq<u8>,
    width: u32,
    first: int,
    count: nat,
)
    requires
        start + count <= all.len(),
        forall|i: int|
            0 <= i < count ==> #[trigger] all[start + i] == smallest + packed_number(
                part,
                width as nat,
                first + i,
            ),
    ensures
        sum_of_first(all, start + count) == sum_of_first(all, start) + smallest * count
            + sum_of_packed(part, width as nat, first, count),
    decreases count,
{
    if count > 0 {
        let fewer = count - 1;
        differences_are_added_up(all, start, smallest, part, width, first, fewer as nat);
        assert(all[start + fewer] == smallest + packed_number(part, width as nat, first + fewer));
        assert(smallest * count == smallest * fewer + smallest) by (nonlinear_arith)
            requires
                count == fewer + 1,
        ;
    }
}

/// Does what `read_groups` does if all differences of the part are the same. The compiler can then
/// find several numbers at once.
fn read_equal_differences<T: Copy, F: Fn(u64) -> T>(
    smallest: i64,
    last: u64,
    count: usize,
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (new_last: u64)
    requires
        count <= old(places).len(),
        start@ + count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int| 0 <= i < count ==> #[trigger] all@[start@ + i] == smallest,
        forall|number: u64| #[trigger] convert.requires((number,)),
    ensures
        final(places).len() == old(places).len(),
        new_last == number_after(first_number@, all@, (start@ + count) as nat),
        forall|i: int|
            0 <= i < count ==> convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] final(places)[i],
            ),
{
    let smallest_bits = smallest as u64;
    proof {
        bits_of_signed(smallest);
    }
    let mut last = last;
    let (places, _) = places.split_at_mut(count);
    for i in 0..count
        invariant
            count == places.len(),
            start@ + count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + i) as nat),
            forall|i: int| 0 <= i < count ==> #[trigger] all@[start@ + i] == smallest,
            forall|number: u64| #[trigger] convert.requires((number,)),
            forall|earlier: int|
                0 <= earlier < i ==> convert.ensures(
                    (number_after(first_number@, all@, (start@ + earlier + 1) as nat),),
                    #[trigger] places[earlier],
                ),
    {
        proof {
            assert(all@[start@ + i] == smallest);
            add_difference(first_number@, all@, (start@ + i) as nat, smallest, 0);
        }
        last = last.wrapping_add(smallest_bits);
        places[i] = convert(last);
    }
    last
}

} // verus!

macro_rules! read_groups_with_constant_width {
    ($($width:literal)+) => {
        verus! {

        /// `read_groups` for a width that is only known while the query runs.
        pub fn read_groups_of<T: Copy, F: Fn(u64) -> T>(
            width: u32,
            part: &[u8],
            first_group: usize,
            group_count: usize,
            smallest: i64,
            last: u64,
            places: &mut [T],
            convert: &F,
            first_number: Ghost<int>,
            all: Ghost<Seq<int>>,
            start: Ghost<nat>,
        ) -> (new_last: u64)
            requires
                width <= 64,
                first_group + group_count <= u32::MAX,
                width == 0 || (first_group + group_count) * width + 8 <= part.len(),
                GROUP_LEN * group_count <= old(places).len(),
                start@ + GROUP_LEN * group_count <= all@.len(),
                last == number_after(first_number@, all@, start@),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                        + packed_number(part@, width as nat, GROUP_LEN * first_group + i),
                forall|number: u64| #[trigger] convert.requires((number,)),
            ensures
                final(places).len() == old(places).len(),
                new_last == number_after(
                    first_number@,
                    all@,
                    (start@ + GROUP_LEN * group_count) as nat,
                ),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> convert.ensures(
                        (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                        #[trigger] final(places)[i],
                    ),
        {
            if width == 0 {
                proof {
                    numbers_without_bits_are_zeros(part@);
                }
                return read_equal_differences(
                    smallest,
                    last,
                    GROUP_LEN * group_count,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                );
            }
            match width {
                $($width => read_groups::<$width, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),)+
                _ => read_groups::<MOST_BITS, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),
            }
        }

        /// `add_up_groups` for a width that is only known while the query runs.
        pub fn add_up_groups_of(
            width: u32,
            part: &[u8],
            first_group: usize,
            group_count: usize,
            smallest: i64,
            last: u64,
            first_number: Ghost<int>,
            all: Ghost<Seq<int>>,
            start: Ghost<nat>,
        ) -> (new_last: u64)
            requires
                width <= 64,
                first_group + group_count <= u32::MAX,
                width == 0 || (first_group + group_count) * width + 8 <= part.len(),
                start@ + GROUP_LEN * group_count <= all@.len(),
                last == number_after(first_number@, all@, start@),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                        + packed_number(part@, width as nat, GROUP_LEN * first_group + i),
            ensures
                new_last == number_after(
                    first_number@,
                    all@,
                    (start@ + GROUP_LEN * group_count) as nat,
                ),
        {
            match width {
                0 => add_up_groups::<0>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    first_number,
                    all,
                    start,
                ),
                $($width => add_up_groups::<$width>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    first_number,
                    all,
                    start,
                ),)+
                _ => add_up_groups::<MOST_BITS>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    first_number,
                    all,
                    start,
                ),
            }
        }

        } // verus!
    };
}

read_groups_with_constant_width! {
    1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
    33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63
}
