//! Reads numbers that have as few bits as they need, one after the other.

#[cfg(verus_only)]
use crate::facts::packed_bits::{
    bits_are_shifted_out, number_at_bit, number_has_two_parts, number_is_bounded,
    number_is_in_window, number_of_whole_bytes,
};
use crate::pipeline::blocks::write_block;
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::{read_u16, read_u64};
use crate::scan::decoding::constant_width::{ConstantWidthReader, LOADED_BYTES, can_read_at_once};
#[cfg(verus_only)]
use crate::scan::decoding::constant_width::{are_in_four_bytes, number_of_group};
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_pos, lemma_pow2_strictly_increases, lemma2_to64, pow2};
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// The most bits that levels and positions in a dictionary can have.
pub const MAX_WIDTH: u32 = 32;

/// The most bits that can be read at once, wherever they start.
pub const MAX_WIDTH_AT_ONCE: u32 = 57;

/// The mask with the `width` lowest bits set.
#[inline(always)]
pub fn create_mask(width: u32) -> (mask: u64)
    requires
        width <= MAX_WIDTH_AT_ONCE,
    ensures
        mask == low_bits_mask(width as nat),
{
    proof {
        vstd::bits::lemma_u64_pow2_no_overflow(width as nat);
        vstd::bits::lemma_u64_shl_is_mul(1, width as u64);
        lemma_pow2_strictly_increases(width as nat, 64);
        lemma2_to64();
    }
    (1u64 << width) - 1
}

/// The number that the `width` bits from `first_bit` on are.
#[inline(always)]
pub fn read_number_at_bit(bytes: &[u8], width: u32, first_bit: usize) -> (number: u64)
    requires
        width <= MAX_WIDTH_AT_ONCE,
        first_bit + width <= 8 * bytes.len(),
    ensures
        number == number_at_bit(bytes@, first_bit as nat, width as nat),
        number < pow2(width as nat),
{
    let start = first_bit / 8;
    let shift = (first_bit % 8) as u64;
    let window = if start + 8 <= bytes.len() {
        read_u64(bytes, start)
    } else {
        read_last_bytes(bytes, start)
    };
    proof {
        let all = bytes@;
        let end = if start + 8 <= all.len() {
            start + 8
        } else {
            all.len() as int
        };
        number_is_in_window(
            all,
            width as nat,
            first_bit as nat,
            start as nat,
            all.subrange(start as int, end),
        );
        bits_are_shifted_out(window, shift, width as nat);
        lemma_pow2_pos(width as nat);
    }
    (window >> shift) & create_mask(width)
}

/// The number at `i` of those in `bytes`, which have `width` bits each.
#[inline(always)]
pub fn read_packed_number(bytes: &[u8], width: u32, i: usize) -> (number: u32)
    requires
        width <= MAX_WIDTH,
        i <= u32::MAX,
        (i + 1) * width <= 8 * bytes.len(),
    ensures
        number == packed_number(bytes@, width as nat, i as int),
{
    proof {
        assert(i * width <= u32::MAX * MAX_WIDTH) by (nonlinear_arith)
            requires
                i <= u32::MAX,
                width <= MAX_WIDTH,
        ;
        assert((i + 1) * width == i * width + width) by (nonlinear_arith);
        lemma_pow2_strictly_increases(width as nat, 33);
        lemma2_to64();
    }
    read_number_at_bit(bytes, width, i * width as usize) as u32
}

/// The same for numbers that can have up to 64 bits.
#[inline(always)]
pub fn read_long_packed_number(bytes: &[u8], width: u32, i: usize) -> (number: u64)
    requires
        width <= 64,
        i <= u32::MAX,
        (i + 1) * width <= 8 * bytes.len(),
    ensures
        number == packed_number(bytes@, width as nat, i as int),
{
    proof {
        assert(i * width <= u32::MAX * 64) by (nonlinear_arith)
            requires
                i <= u32::MAX,
                width <= 64,
        ;
        assert((i + 1) * width == i * width + width) by (nonlinear_arith);
    }
    let first_bit = i * width as usize;
    if width <= MAX_WIDTH_AT_ONCE {
        return read_number_at_bit(bytes, width, first_bit);
    }
    let low = read_number_at_bit(bytes, 32, first_bit);
    let high = read_number_at_bit(bytes, width - 32, first_bit + 32);
    proof {
        number_has_two_parts(bytes@, first_bit as nat, 32, (width - 32) as nat);
        lemma2_to64();
        if width < 64 {
            lemma_pow2_strictly_increases((width - 32) as nat, 32);
        }
    }
    low + high * 0x1_0000_0000
}

/// How many numbers are unpacked together. So many always end with a whole byte.
pub const GROUP_LEN: usize = 8;

/// The number whose bits start `skipped` bits after the byte at `start`.
#[inline(always)]
fn read_part_of_group(bytes: &[u8], width: u32, start: usize, skipped: usize) -> (number: u64)
    requires
        width <= MAX_WIDTH_AT_ONCE,
        skipped <= 8 * 64,
        start + skipped / 8 + 8 <= bytes.len(),
    ensures
        number == number_at_bit(bytes@, (8 * start + skipped) as nat, width as nat),
        number < pow2(width as nat),
{
    let first = start + skipped / 8;
    let shift = (skipped % 8) as u64;
    let window = read_u64(bytes, first);
    proof {
        let first_bit = (8 * start + skipped) as nat;
        assert(first_bit / 8 == first && first_bit % 8 == shift);
        number_is_in_window(
            bytes@,
            width as nat,
            first_bit,
            first as nat,
            bytes@.subrange(first as int, first + 8),
        );
        bits_are_shifted_out(window, shift, width as nat);
        lemma_pow2_pos(width as nat);
    }
    (window >> shift) & create_mask(width)
}

/// How many numbers of a group are taken from the same 8 bytes. ARM processors are faster with as
/// many as possible, and x86 processors if each number is loaded by itself.
#[inline(always)]
fn count_numbers_of_load(width: u32) -> (count: usize)
    requires
        width <= MAX_WIDTH,
    ensures
        can_be_loaded_together(count, width),
{
    if are_loads_fast() || width > 28 {
        1
    } else if width > 15 {
        2
    } else if width > 8 {
        4
    } else {
        8
    }
}

fn are_loads_fast() -> bool {
    !cfg!(target_arch = "aarch64")
}

/// Whether 8 bytes always have `count` numbers of a group, from the byte that the first starts in.
spec fn can_be_loaded_together(count: usize, width: u32) -> bool {
    ||| count == 1
    ||| count == 2 && width <= 28
    ||| count == 4 && width <= 15
    ||| count == 8 && width <= 8
}

/// The number at `i` of the group that starts with the byte at `start`.
#[inline(always)]
fn read_number_of_group(bytes: &[u8], width: u32, start: usize, i: usize) -> (number: u32)
    requires
        width <= MAX_WIDTH,
        i < GROUP_LEN,
        start + width + 8 <= bytes.len(),
    ensures
        number == number_at_bit(bytes@, (8 * start + i * width) as nat, width as nat),
{
    let width_in_bits = width as usize;
    proof {
        assert(i * width_in_bits <= 7 * width_in_bits) by (nonlinear_arith)
            requires
                i <= 7,
        ;
    }
    // The compiler can load several numbers at once if they are whole bytes.
    if width == 8 {
        proof {
            number_of_whole_bytes(bytes@, (start + i) as nat, 1);
            reveal_with_fuel(number_of, 2);
        }
        return unsafe { *bytes.get_unchecked(start + i) } as u32;
    }
    if width == 16 {
        proof {
            number_of_whole_bytes(bytes@, (start + 2 * i) as nat, 2);
        }
        return read_u16(bytes, start + 2 * i) as u32;
    }
    let together = count_numbers_of_load(width);
    let first = i / together * together;
    proof {
        numbers_fit_in_load(together, width, i);
    }
    let first_bit = first * width_in_bits;
    let shift = (first_bit % 8 + (i - first) * width_in_bits) as u64;
    let loaded = start + first_bit / 8;
    let window = read_u64(bytes, loaded);
    proof {
        number_is_in_window(
            bytes@,
            width as nat,
            (8 * start + i * width) as nat,
            loaded as nat,
            bytes@.subrange(loaded as int, loaded + 8),
        );
        bits_are_shifted_out(window, shift, width as nat);
        lemma_pow2_pos(width as nat);
        lemma_pow2_strictly_increases(width as nat, 33);
        lemma2_to64();
    }
    ((window >> shift) & create_mask(width)) as u32
}

/// The number at `i` of a group is in the 8 bytes that are loaded for it.
proof fn numbers_fit_in_load(together: usize, width: u32, i: usize)
    requires
        can_be_loaded_together(together, width),
        width <= MAX_WIDTH,
        i < GROUP_LEN,
    ensures
        ({
            let first = i / together * together;
            &&& first <= i
            &&& first * width <= i * width <= 7 * width
            &&& (i - first) * width == i * width - first * width
            &&& first * width % 8 + (i - first) * width + width <= 64
        }),
{
    let first = i / together * together;
    if together == 1 {
        assert(first == i / 1 * 1);
    } else if together == 2 {
        assert(first == i / 2 * 2);
    } else if together == 4 {
        assert(first == i / 4 * 4);
    } else {
        assert(first == i / 8 * 8);
    }
    let later = i - first;
    assert(first * width + later * width == i * width) by (nonlinear_arith)
        requires
            first + later == i,
    ;
    assert(first * width <= i * width <= 7 * width) by (nonlinear_arith)
        requires
            first <= i <= 7,
    ;
    assert(later * width <= (together - 1) * width) by (nonlinear_arith)
        requires
            later <= together - 1,
    ;
    // Before the numbers that are loaded, there are 0, 2, 4 or 6 others if two are loaded, and 0
    // or 4 if four are.
    assert(first == 0 || together == 1 || first == 2 || first == 4 || first == 6);
    if together > 1 {
        assert(first * width == 0 * width || first * width == 2 * width || first * width == 4
            * width || first * width == 6 * width);
    }
    assert((together - 1) * width + width == together * width) by (nonlinear_arith);
}

/// The same for numbers that can have up to 64 bits.
#[inline(always)]
fn read_long_number_of_group(bytes: &[u8], width: u32, start: usize, skipped: usize) -> (number:
    u64)
    requires
        width <= 64,
        skipped <= 7 * width,
        width == 0 || start + width + 8 <= bytes.len(),
    ensures
        number == number_at_bit(bytes@, (8 * start + skipped) as nat, width as nat),
{
    if width == 0 {
        proof {
            lemma2_to64();
        }
        return 0;
    }
    if width <= MAX_WIDTH_AT_ONCE {
        return read_part_of_group(bytes, width, start, skipped);
    }
    let low = read_part_of_group(bytes, 32, start, skipped);
    let high = read_part_of_group(bytes, width - 32, start, skipped + 32);
    proof {
        let first_bit = (8 * start + skipped) as nat;
        number_has_two_parts(bytes@, first_bit, 32, (width - 32) as nat);
        lemma2_to64();
        assert(pow2(32) * high == high * 0x1_0000_0000) by (nonlinear_arith)
            requires
                pow2(32) == 0x1_0000_0000,
        ;
        if width < 64 {
            lemma_pow2_strictly_increases((width - 32) as nat, 32);
        }
    }
    low + high * 0x1_0000_0000
}

/// The numbers of the group that starts with the byte at `start`. The compiler knows where in the
/// bytes of a group each number is.
#[inline(always)]
pub fn read_long_group<const WIDTH: u32>(bytes: &[u8], start: usize) -> (numbers: [u64; GROUP_LEN])
    requires
        WIDTH <= 64,
        WIDTH == 0 || start + WIDTH + 8 <= bytes.len(),
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] numbers[i] == number_at_bit(
                bytes@,
                (8 * start + i * WIDTH) as nat,
                WIDTH as nat,
            ),
{
    let width = WIDTH as usize;
    [
        read_long_number_of_group(bytes, WIDTH, start, 0),
        read_long_number_of_group(bytes, WIDTH, start, width),
        read_long_number_of_group(bytes, WIDTH, start, 2 * width),
        read_long_number_of_group(bytes, WIDTH, start, 3 * width),
        read_long_number_of_group(bytes, WIDTH, start, 4 * width),
        read_long_number_of_group(bytes, WIDTH, start, 5 * width),
        read_long_number_of_group(bytes, WIDTH, start, 6 * width),
        read_long_number_of_group(bytes, WIDTH, start, 7 * width),
    ]
}

/// The numbers of the group that starts with the byte at `start`.
#[inline(always)]
fn read_group<const WIDTH: u32>(bytes: &[u8], start: usize) -> (numbers: [u32; GROUP_LEN])
    requires
        WIDTH <= MAX_WIDTH,
        start + WIDTH + 8 <= bytes.len(),
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] numbers[i] == number_at_bit(
                bytes@,
                (8 * start + i * WIDTH) as nat,
                WIDTH as nat,
            ),
{
    [
        read_number_of_group(bytes, WIDTH, start, 0),
        read_number_of_group(bytes, WIDTH, start, 1),
        read_number_of_group(bytes, WIDTH, start, 2),
        read_number_of_group(bytes, WIDTH, start, 3),
        read_number_of_group(bytes, WIDTH, start, 4),
        read_number_of_group(bytes, WIDTH, start, 5),
        read_number_of_group(bytes, WIDTH, start, 6),
        read_number_of_group(bytes, WIDTH, start, 7),
    ]
}

/// Whether a `ConstantWidthReader` takes less time for numbers with so many bits than the code that
/// the compiler makes of `read_group`. That is good enough for very few bits, and for whole bytes.
#[inline(always)]
fn is_faster_at_once(width: u32) -> (is_faster: bool)
    ensures
        is_faster ==> are_in_four_bytes(width),
{
    3 < width && width != 8 && width != 16 && can_read_at_once(width) && width < 32
}

proof fn numbers_fit_into_32_bits(bytes: Seq<u8>, first_bit: nat, width: u32)
    requires
        width <= 32,
    ensures
        number_at_bit(bytes, first_bit, width as nat) <= u32::MAX,
{
    lemma_pow2_pos(width as nat);
    lemma_pow2_strictly_increases(width as nat, 33);
    lemma2_to64();
}

/// Unpacks the numbers from the start of the group at `first_group` on, and returns how many. It
/// leaves out those near the end of `bytes`, and those that do not fill a group. With a constant
/// width, the compiler knows where in the bytes of a group each number is.
fn unpack_groups<const WIDTH: u32>(bytes: &[u8], first_group: usize, numbers: &mut [u32]) -> (count:
    usize)
    requires
        WIDTH <= MAX_WIDTH,
    ensures
        final(numbers).len() == old(numbers).len(),
        count <= final(numbers).len(),
        forall|i: int|
            0 <= i < count ==> #[trigger] final(numbers)[i] == packed_number(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group + i,
            ),
{
    let width = WIDTH as usize;
    if width == 0 || bytes.len() < 8 {
        return 0;
    }
    let groups_in_bytes = (bytes.len() - 8) / width;
    if groups_in_bytes <= first_group {
        return 0;
    }
    let groups_left = groups_in_bytes - first_group;
    let groups_wanted = numbers.len() / GROUP_LEN;
    let group_count = if groups_left < groups_wanted {
        groups_left
    } else {
        groups_wanted
    };
    let reader = if is_faster_at_once(WIDTH) {
        Some(ConstantWidthReader::<WIDTH>::create())
    } else {
        None
    };
    for group in 0..group_count
        invariant
            0 < width == WIDTH <= MAX_WIDTH,
            reader matches Some(reader) ==> reader.is_valid(),
            8 <= bytes.len(),
            groups_in_bytes == (bytes.len() - 8) / width as int,
            first_group + group_count <= groups_in_bytes,
            GROUP_LEN * group_count <= numbers.len(),
            numbers.len() == old(numbers).len(),
            forall|i: int|
                0 <= i < GROUP_LEN * group ==> #[trigger] numbers[i] == packed_number(
                    bytes@,
                    WIDTH as nat,
                    GROUP_LEN * first_group + i,
                ),
    {
        let place = first_group + group;
        proof {
            assert(place * width + width + 8 <= bytes.len()) by (nonlinear_arith)
                requires
                    place + 1 <= groups_in_bytes,
                    groups_in_bytes == (bytes.len() - 8) / width as int,
                    0 < width,
                    8 <= bytes.len(),
            ;
        }
        let start = place * width;
        let ghost before = numbers@;
        match &reader {
            Some(reader) if width + LOADED_BYTES <= bytes.len() - start => {
                reader.unpack(bytes, start, numbers, GROUP_LEN * group);
            },
            _ => {
                let block = read_group::<WIDTH>(bytes, start);
                write_block(numbers, GROUP_LEN * group, block);
                assert forall|i: int| 0 <= i < GROUP_LEN implies #[trigger] numbers[GROUP_LEN
                    * group + i] == number_of_group(bytes@, WIDTH, start, i) as u32 by {
                    assert(numbers[GROUP_LEN * group + i] == block[i]);
                }
            },
        }
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN * (group + 1) implies #[trigger] numbers[i]
                == packed_number(bytes@, WIDTH as nat, GROUP_LEN * first_group + i) by {
                let in_group = i - GROUP_LEN * group;
                if in_group < 0 {
                    assert(numbers[i] == before[i]);
                } else {
                    assert(numbers[GROUP_LEN * group + in_group] == number_of_group(
                        bytes@,
                        WIDTH,
                        start,
                        in_group,
                    ) as u32);
                    numbers_fit_into_32_bits(bytes@, (8 * start + in_group * WIDTH) as nat, WIDTH);
                    assert((GROUP_LEN * first_group + i) * width == 8 * start + in_group * width)
                        by (nonlinear_arith)
                        requires
                            start == (first_group + group) * width,
                            i == GROUP_LEN * group + in_group,
                            GROUP_LEN == 8,
                    ;
                }
            }
        }
    }
    GROUP_LEN * group_count
}

/// Unpacks the numbers from the one at `first` on, as many as `numbers` has places.
pub fn unpack_numbers(bytes: &[u8], width: u32, first: usize, numbers: &mut [u32])
    requires
        width <= MAX_WIDTH,
        first + old(numbers).len() <= u32::MAX,
        (first + old(numbers).len()) * width <= 8 * bytes.len(),
    ensures
        final(numbers).len() == old(numbers).len(),
        forall|i: int|
            0 <= i < final(numbers).len() ==> #[trigger] final(numbers)[i] == packed_number(
                bytes@,
                width as nat,
                first + i,
            ),
{
    let len = numbers.len();
    if width == 0 {
        for i in 0..len
            invariant
                len == numbers.len() == old(numbers).len(),
                forall|earlier: int| 0 <= earlier < i ==> #[trigger] numbers[earlier] == 0,
        {
            numbers[i] = 0;
        }
        proof {
            numbers_without_bits_are_zeros(bytes@);
        }
        return ;
    }
    // Those up to the start of a group.
    let mut done = 0;
    while done < len && !(first + done).is_multiple_of(GROUP_LEN)
        invariant
            width <= MAX_WIDTH,
            len == numbers.len() == old(numbers).len(),
            first + len <= u32::MAX,
            (first + len) * width <= 8 * bytes.len(),
            done <= len,
            forall|i: int|
                0 <= i < done ==> #[trigger] numbers[i] == packed_number(
                    bytes@,
                    width as nat,
                    first + i,
                ),
        decreases len - done,
    {
        proof {
            numbers_end_before(first + done + 1, first + len, width as int, 8 * bytes.len());
        }
        numbers[done] = read_packed_number(bytes, width, first + done);
        done += 1;
    }
    if done < len {
        let ghost before = numbers@;
        let first_group = (first + done) / GROUP_LEN;
        let (_, rest) = numbers.split_at_mut(done);
        let count = unpack_groups_of(bytes, width, first_group, rest);
        proof {
            assert forall|i: int| 0 <= i < done + count implies #[trigger] numbers[i]
                == packed_number(bytes@, width as nat, first + i) by {
                if i < done {
                    assert(numbers[i] == before[i]);
                } else {
                    assert(GROUP_LEN * first_group + (i - done) == first + i);
                }
            }
        }
        done += count;
    }
    while done < len
        invariant
            width <= MAX_WIDTH,
            len == numbers.len() == old(numbers).len(),
            first + len <= u32::MAX,
            (first + len) * width <= 8 * bytes.len(),
            done <= len,
            forall|i: int|
                0 <= i < done ==> #[trigger] numbers[i] == packed_number(
                    bytes@,
                    width as nat,
                    first + i,
                ),
        decreases len - done,
    {
        proof {
            numbers_end_before(first + done + 1, first + len, width as int, 8 * bytes.len());
        }
        numbers[done] = read_packed_number(bytes, width, first + done);
        done += 1;
    }
}

pub proof fn numbers_without_bits_are_zeros(bytes: Seq<u8>)
    ensures
        forall|i: int| #[trigger] packed_number(bytes, 0, i) == 0,
{
    lemma2_to64();
}

proof fn numbers_end_before(count: int, most: int, width: int, bits: int)
    requires
        count <= most,
        0 <= width,
        most * width <= bits,
    ensures
        count * width <= bits,
{
    assert(count * width <= most * width) by (nonlinear_arith)
        requires
            count <= most,
            0 <= width,
    ;
}

/// The number that the bytes from `start` on are, of which there are less than 8.
#[cold]
fn read_last_bytes(bytes: &[u8], start: usize) -> (number: u64)
    requires
        start <= bytes.len() < start + 8,
    ensures
        number == number_of(bytes@.subrange(start as int, bytes.len() as int)),
{
    let mut number = 0;
    let mut next = bytes.len();
    while next > start
        invariant
            start <= next <= bytes.len() < start + 8,
            number == number_of(bytes@.subrange(next as int, bytes.len() as int)),
        decreases next,
    {
        let ghost later = bytes@.subrange(next as int, bytes.len() as int);
        next -= 1;
        let ghost all = bytes@.subrange(next as int, bytes.len() as int);
        proof {
            assert(all.drop_first() =~= later);
            assert(all[0] == bytes[next as int]);
            number_is_bounded(all);
            if all.len() < 8 {
                lemma_pow2_strictly_increases(8 * all.len(), 64);
            }
            lemma2_to64();
        }
        number = number * 256 + bytes[next] as u64;
    }
    number
}

} // verus!

macro_rules! unpack_groups_with_constant_width {
    ($($width:literal)+) => {
        verus! {

        /// `unpack_groups` for a width that is only known while the query runs.
        fn unpack_groups_of(
            bytes: &[u8],
            width: u32,
            first_group: usize,
            numbers: &mut [u32],
        ) -> (count: usize)
            requires
                width <= MAX_WIDTH,
            ensures
                final(numbers).len() == old(numbers).len(),
                count <= final(numbers).len(),
                forall|i: int|
                    0 <= i < count ==> #[trigger] final(numbers)[i] == packed_number(
                        bytes@,
                        width as nat,
                        GROUP_LEN * first_group + i,
                    ),
        {
            match width {
                $($width => unpack_groups::<$width>(bytes, first_group, numbers),)+
                _ => 0,
            }
        }

        } // verus!
    };
}

unpack_groups_with_constant_width! {
    1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
}
