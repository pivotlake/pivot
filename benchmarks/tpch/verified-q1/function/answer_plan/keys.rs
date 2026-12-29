//! Where the bucket of each row is, from the positions of its values in the dictionaries.

use super::buckets::AMOUNT_LIMIT;
use super::bits::pair_at;
use super::bits::two_bytes_are_a_number;
use dispatch::UnaryError;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::simd::bits::find_u16;
use sql_semantics::simd::neon::i8x16;
use sql_semantics::simd::neon::int8x16_t;
use sql_semantics::simd::neon::u16x8;
use sql_semantics::simd::neon::u8x16;
use sql_semantics::simd::neon::uint8x16_t;
use sql_semantics::simd::neon::vdupq_n_s8;
use sql_semantics::simd::neon::vdupq_n_u8;
use sql_semantics::simd::neon::vld1q_u8;
use sql_semantics::simd::neon::vmaxq_u8;
use sql_semantics::simd::neon::vmaxvq_u8;
use sql_semantics::simd::neon::vorrq_u8;
use sql_semantics::simd::neon::vqtbl4q_u8;
use sql_semantics::simd::neon::vreinterpretq_u16_u8;
use sql_semantics::simd::neon::vshlq_u8;
use sql_semantics::simd::neon::vst1q_u16;
use sql_semantics::simd::neon::vst1q_u8;
use sql_semantics::simd::neon::vzip1q_u8;
use sql_semantics::simd::neon::vzip2q_u8;
use vstd::prelude::*;

verus! {

/// The key that a processor makes of four positions: the discount in the lowest bits, the tax in
/// the next four, then the flag, and the status after two more.
pub open spec fn key_of(discount: u8, tax: u8, flag: u8, status: u8) -> int {
    (discount | (tax << 4u8)) as int + 256 * ((flag | (status << 2u8)) as int)
}

/// The key of positions that are small enough is the place of their bucket.
pub proof fn key_is_a_place(discount: u8, tax: u8, flag: u8, status: u8)
    requires
        discount < 16,
        tax < 16,
        flag < 4,
        status < 2,
    ensures
        key_of(discount, tax, flag, status) == discount + 16 * tax + 256 * flag + 1024 * status,
{
    assert((discount | (tax << 4u8)) == discount + 16 * tax) by (bit_vector)
        requires
            discount < 16,
            tax < 16,
    ;
    assert((flag | (status << 2u8)) == flag + 4 * status) by (bit_vector)
        requires
            flag < 4,
            status < 2,
    ;
}

/// Whether each of the first `done` bytes is at most the lane of `largest` that it was read into.
#[verifier::opaque]
pub open spec fn is_covered(codes: Seq<u8>, done: int, largest: uint8x16_t) -> bool {
    forall|row: int| 0 <= row < done ==> (#[trigger] codes[row]) <= u8x16(largest)[row % 16]
}

/// Any register covers no bytes.
pub proof fn nothing_is_covered(codes: Seq<u8>, largest: uint8x16_t)
    ensures
        is_covered(codes, 0, largest),
{
    reveal(is_covered);
}

/// A register that has the largest byte of each lane so far still has it after 16 more bytes.
pub proof fn largest_covers_more(
    codes: Seq<u8>,
    done: int,
    was_largest: uint8x16_t,
    seen: uint8x16_t,
    largest: uint8x16_t,
)
    requires
        0 <= done,
        done % 16 == 0,
        done + 16 <= codes.len(),
        is_covered(codes, done, was_largest),
        forall|lane: int| 0 <= lane < 16 ==> #[trigger] u8x16(seen)[lane] == codes[done + lane],
        forall|lane: int|
            0 <= lane < 16 ==> #[trigger] u8x16(largest)[lane] == (if u8x16(was_largest)[lane] > u8x16(seen)[lane] {
                u8x16(was_largest)[lane]
            } else {
                u8x16(seen)[lane]
            }),
    ensures
        is_covered(codes, done + 16, largest),
{
    reveal(is_covered);
    assert forall|row: int| 0 <= row < done + 16 implies (#[trigger] codes[row]) <= u8x16(largest)[row % 16] by {
        let lane = row % 16;
        assert(u8x16(largest)[lane] >= u8x16(was_largest)[lane]);
        if row >= done {
            assert(lane == row - done);
            assert(u8x16(seen)[lane] == codes[done + lane]);
        }
    }
}

/// No byte is larger than the largest lane of a register that has the largest byte of each lane.
pub proof fn bytes_are_at_most(codes: Seq<u8>, done: int, largest: uint8x16_t, most: u8)
    requires
        is_covered(codes, done, largest),
        most >= u8x16(largest)[0] && most >= u8x16(largest)[1] && most >= u8x16(largest)[2] && most >= u8x16(
            largest,
        )[3] && most >= u8x16(largest)[4] && most >= u8x16(largest)[5] && most >= u8x16(largest)[6] && most >= u8x16(
            largest,
        )[7] && most >= u8x16(largest)[8] && most >= u8x16(largest)[9] && most >= u8x16(largest)[10] && most >= u8x16(
            largest,
        )[11] && most >= u8x16(largest)[12] && most >= u8x16(largest)[13] && most >= u8x16(largest)[14] && most
            >= u8x16(largest)[15],
    ensures
        forall|row: int| 0 <= row < done ==> (#[trigger] codes[row]) <= most,
{
    reveal(is_covered);
    assert forall|row: int| 0 <= row < done implies (#[trigger] codes[row]) <= most by {
        let lane = row % 16;
        assert(lane == 0 || lane == 1 || lane == 2 || lane == 3 || lane == 4 || lane == 5 || lane == 6 || lane == 7
            || lane == 8 || lane == 9 || lane == 10 || lane == 11 || lane == 12 || lane == 13 || lane == 14 || lane
            == 15);
    }
}

/// A table of 64 bytes in four registers.
pub struct SpreadTable {
    pub first: uint8x16_t,
    pub second: uint8x16_t,
    pub third: uint8x16_t,
    pub fourth: uint8x16_t,
}

impl SpreadTable {
    /// Whether the registers have the bytes of `table`.
    pub open spec fn holds(&self, table: Seq<u8>) -> bool {
        &&& table.len() == 64
        &&& forall|position: int| 0 <= position < 16 ==> u8x16(self.first)[position] == #[trigger] table[position]
        &&& forall|position: int|
            16 <= position < 32 ==> u8x16(self.second)[position - 16] == #[trigger] table[position]
        &&& forall|position: int| 32 <= position < 48 ==> u8x16(self.third)[position - 32] == #[trigger] table[position]
        &&& forall|position: int|
            48 <= position < 64 ==> u8x16(self.fourth)[position - 48] == #[trigger] table[position]
    }

    pub fn load(table: &[u8]) -> (spread: SpreadTable)
        requires
            table.len() == 64,
        ensures
            spread.holds(table@),
    {
        let spread = SpreadTable {
            first: vld1q_u8(table, 0),
            second: vld1q_u8(table, 16),
            third: vld1q_u8(table, 32),
            fourth: vld1q_u8(table, 48),
        };
        proof {
            assert forall|position: int| 0 <= position < 16 implies u8x16(spread.first)[position]
                == #[trigger] table@[position] by {
                assert(u8x16(spread.first)[position] == table@[0 + position]);
            }
            assert forall|position: int| 16 <= position < 32 implies u8x16(spread.second)[position - 16]
                == #[trigger] table@[position] by {
                assert(u8x16(spread.second)[position - 16] == table@[16 + (position - 16)]);
            }
            assert forall|position: int| 32 <= position < 48 implies u8x16(spread.third)[position - 32]
                == #[trigger] table@[position] by {
                assert(u8x16(spread.third)[position - 32] == table@[32 + (position - 32)]);
            }
            assert forall|position: int| 48 <= position < 64 implies u8x16(spread.fourth)[position - 48]
                == #[trigger] table@[position] by {
                assert(u8x16(spread.fourth)[position - 48] == table@[48 + (position - 48)]);
            }
        }
        spread
    }

    /// The byte of the table at each of `positions`, and zero for those after the table.
    #[inline(always)]
    pub fn find(&self, positions: uint8x16_t, table: Ghost<Seq<u8>>) -> (found: uint8x16_t)
        requires
            self.holds(table@),
        ensures
            forall|lane: int|
                0 <= lane < 16 ==> #[trigger] u8x16(found)[lane] == byte_or_zero(table@, u8x16(positions)[lane]),
    {
        let found = vqtbl4q_u8(self.first, self.second, self.third, self.fourth, positions);
        proof {
            assert forall|lane: int| 0 <= lane < 16 implies #[trigger] u8x16(found)[lane] == byte_or_zero(
                table@,
                u8x16(positions)[lane],
            ) by {
                let position = u8x16(positions)[lane] as int;
                if position < 16 {
                    assert(u8x16(self.first)[position] == table@[position]);
                } else if position < 32 {
                    assert(u8x16(self.second)[position - 16] == table@[position]);
                } else if position < 48 {
                    assert(u8x16(self.third)[position - 32] == table@[position]);
                } else if position < 64 {
                    assert(u8x16(self.fourth)[position - 48] == table@[position]);
                }
            }
        }
        found
    }
}

/// The byte of a table of 64 at `position`, or zero if that is after the table.
pub open spec fn byte_or_zero(table: Seq<u8>, position: u8) -> u8 {
    if position < 64 {
        table[position as int]
    } else {
        0
    }
}

/// For each entry of a dictionary of at most 64 small numbers, its two bytes.
pub struct AmountTable {
    pub low: Vec<u8>,
    pub high: Vec<u8>,
}

impl AmountTable {
    /// The number that the table has for the entry at `position`, and zero after the table.
    pub open spec fn amount_at(&self, position: u8) -> int {
        byte_or_zero(self.low@, position) + 256 * byte_or_zero(self.high@, position)
    }

    pub open spec fn is_of(&self, digits: Seq<i64>) -> bool {
        &&& self.low@.len() == 64
        &&& self.high@.len() == 64
        &&& digits.len() <= 64
        &&& forall|position: int|
            0 <= position < digits.len() ==> (#[trigger] self.low@[position]) + 256 * self.high@[position]
                == digits[position]
        &&& forall|position: int|
            0 <= position < 64 ==> (#[trigger] self.low@[position]) + 256 * self.high@[position] < AMOUNT_LIMIT
    }

    /// The table of the entries with these digits. Fails if there are more than 64, or one is not
    /// below the limit of an amount.
    pub fn new(digits: &Vec<i64>) -> (result: Result<AmountTable, UnaryError>)
        ensures
            result matches Ok(table) ==> table.is_of(digits@),
    {
        if digits.len() > 64 {
            return Err(create_error("a dictionary has more quantities than this function adds up"));
        }
        let mut low = vec![0u8; 64];
        let mut high = vec![0u8; 64];
        let mut position: usize = 0;
        while position < digits.len()
            invariant
                position <= digits.len() <= 64,
                low@.len() == 64,
                high@.len() == 64,
                forall|earlier: int|
                    0 <= earlier < position ==> (#[trigger] low@[earlier]) + 256 * high@[earlier] == digits@[earlier],
                forall|any: int| 0 <= any < 64 ==> (#[trigger] low@[any]) + 256 * high@[any] < AMOUNT_LIMIT,
            decreases digits.len() - position,
        {
            let amount = digits[position];
            if amount < 0 || amount >= 0x4000 {
                return Err(create_error("a quantity is larger than this function adds up"));
            }
            low.set(position, (amount % 256) as u8);
            high.set(position, (amount / 256) as u8);
            position = position + 1;
        }
        Ok(AmountTable { low, high })
    }
}

/// How many entries the dictionary of each column has.
pub struct DictionarySizes {
    pub discounts: usize,
    pub taxes: usize,
    pub flags: usize,
    pub statuses: usize,
    pub quantities: usize,
}

/// The positions in the dictionaries of the rows that were read.
pub struct CodeBatch<'a> {
    pub discounts: &'a [u8],
    pub taxes: &'a [u8],
    pub flags: &'a [u8],
    pub statuses: &'a [u8],
    pub quantities: &'a [u8],
}

impl CodeBatch<'_> {
    pub open spec fn has_rows(&self, count: int) -> bool {
        &&& count <= self.discounts@.len()
        &&& count <= self.taxes@.len()
        &&& count <= self.flags@.len()
        &&& count <= self.statuses@.len()
        &&& count <= self.quantities@.len()
    }

    /// Whether `amounts` has the number that the table has for the quantity of the row.
    pub open spec fn has_amount_at(&self, amounts: Seq<u16>, table: AmountTable, row: int) -> bool {
        amounts[row] == table.amount_at(self.quantities@[row])
    }

    /// Whether `keys` has the key of the positions of the row.
    pub open spec fn has_packed_key_at(&self, keys: Seq<u8>, row: int) -> bool {
        pair_at(keys, row) == key_of(self.discounts@[row], self.taxes@[row], self.flags@[row], self.statuses@[row])
    }

    /// The rows that are covered by registers whose largest lanes are below the sizes of the
    /// dictionaries have positions that the dictionaries have, and their keys are the places of
    /// their buckets.
    pub proof fn covered_rows_have_keys(
        &self,
        keys: Seq<u8>,
        sizes: DictionarySizes,
        done: int,
        largest: DictionarySizes,
    )
        requires
            sizes.discounts <= 16,
            sizes.taxes <= 16,
            sizes.flags <= 4,
            sizes.statuses <= 2,
            largest.discounts < sizes.discounts,
            largest.taxes < sizes.taxes,
            largest.flags < sizes.flags,
            largest.statuses < sizes.statuses,
            largest.quantities < sizes.quantities,
            forall|row: int| 0 <= row < done ==> (#[trigger] self.discounts@[row]) <= largest.discounts,
            forall|row: int| 0 <= row < done ==> (#[trigger] self.taxes@[row]) <= largest.taxes,
            forall|row: int| 0 <= row < done ==> (#[trigger] self.flags@[row]) <= largest.flags,
            forall|row: int| 0 <= row < done ==> (#[trigger] self.statuses@[row]) <= largest.statuses,
            forall|row: int| 0 <= row < done ==> (#[trigger] self.quantities@[row]) <= largest.quantities,
            forall|row: int| 0 <= row < done ==> #[trigger] self.has_packed_key_at(keys, row),
        ensures
            forall|row: int| 0 <= row < done ==> #[trigger] self.has_key_at(keys, sizes, row),
    {
        assert forall|row: int| 0 <= row < done implies #[trigger] self.has_key_at(keys, sizes, row) by {
            assert(self.has_packed_key_at(keys, row));
            assert(self.discounts@[row] <= largest.discounts);
            assert(self.taxes@[row] <= largest.taxes);
            assert(self.flags@[row] <= largest.flags);
            assert(self.statuses@[row] <= largest.statuses);
            assert(self.quantities@[row] <= largest.quantities);
            key_is_a_place(self.discounts@[row], self.taxes@[row], self.flags@[row], self.statuses@[row]);
        }
    }

    /// Whether the dictionaries have the positions of the row, and `keys` has the place of its bucket.
    pub open spec fn has_key_at(&self, keys: Seq<u8>, sizes: DictionarySizes, row: int) -> bool {
        &&& pair_at(keys, row) == self.discounts@[row] + 16 * self.taxes@[row] + 256 * self.flags@[row] + 1024
            * self.statuses@[row]
        &&& self.discounts@[row] < sizes.discounts
        &&& self.taxes@[row] < sizes.taxes
        &&& self.flags@[row] < sizes.flags
        &&& self.statuses@[row] < sizes.statuses
        &&& self.quantities@[row] < sizes.quantities
    }
}

/// For how many rows there are keys at once.
pub const KEY_ROWS: usize = 1008;

/// The place of the bucket of each row that was read, unless the row is after the last day.
pub struct BucketKeys {
    /// Two bytes for each row, the less significant one first.
    pub keys: Vec<u8>,
    /// The quantity of each row that was read, and then room for four more.
    pub amounts: Vec<u16>,
}

impl BucketKeys {
    pub fn new() -> (keys: BucketKeys)
        ensures
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
    {
        BucketKeys { keys: vec![0u8; 2 * KEY_ROWS], amounts: vec![0u16; KEY_ROWS + 4] }
    }

    /// Writes 16 numbers of two bytes each, whose less significant bytes `low` has.
    #[inline(always)]
    fn store_pairs(values: &mut [u16], to: usize, low: uint8x16_t, high: uint8x16_t)
        requires
            to + 16 <= old(values).len(),
        ensures
            final(values).len() == old(values).len(),
            forall|k: int|
                to <= k < to + 16 ==> (#[trigger] final(values)@[k]) == u8x16(low)[k - to] + 256 * u8x16(high)[k - to],
            forall|k: int|
                0 <= k < old(values).len() && !(to <= k < to + 16) ==> #[trigger] final(values)@[k] == old(values)@[k],
    {
        let first_bytes = vzip1q_u8(low, high);
        let second_bytes = vzip2q_u8(low, high);
        let first = vreinterpretq_u16_u8(first_bytes);
        let second = vreinterpretq_u16_u8(second_bytes);
        vst1q_u16(values, to, first);
        let ghost values_between = values@;
        vst1q_u16(values, to + 8, second);
        proof {
            assert forall|k: int| to <= k < to + 16 implies (#[trigger] values@[k]) == u8x16(low)[k - to] + 256 * u8x16(
                high,
            )[k - to] by {
                let lane = k - to;
                if lane < 8 {
                    assert(u8x16(first_bytes)[2 * lane] == u8x16(low)[lane]);
                    assert(u8x16(first_bytes)[2 * lane + 1] == u8x16(high)[lane]);
                    let pair = u8x16(first_bytes)@.subrange(2 * lane, 2 * lane + 2);
                    two_bytes_are_a_number(pair);
                    assert(pair[0] == u8x16(low)[lane] && pair[1] == u8x16(high)[lane]);
                    assert(u16x8(first)[lane] == find_u16(u8x16(first_bytes), lane));
                    assert(values_between[to + lane] == u16x8(first)[lane]);
                    assert(values@[k] == values_between[k]);
                } else {
                    let half = lane - 8;
                    assert(u8x16(second_bytes)[2 * half] == u8x16(low)[lane]);
                    assert(u8x16(second_bytes)[2 * half + 1] == u8x16(high)[lane]);
                    let pair = u8x16(second_bytes)@.subrange(2 * half, 2 * half + 2);
                    two_bytes_are_a_number(pair);
                    assert(pair[0] == u8x16(low)[lane] && pair[1] == u8x16(high)[lane]);
                    assert(u16x8(second)[half] == find_u16(u8x16(second_bytes), half));
                    assert(values@[(to + 8) + half] == u16x8(second)[half]);
                }
            }
        }
    }

    /// Writes the keys of 16 rows whose positions the registers have, from row `to` on.
    #[inline(always)]
    fn fill_step(
        keys: &mut [u8],
        to: usize,
        discount: uint8x16_t,
        tax: uint8x16_t,
        flag: uint8x16_t,
        status: uint8x16_t,
        four: int8x16_t,
        two: int8x16_t,
    )
        requires
            2 * to + 32 <= old(keys).len(),
            forall|lane: int| 0 <= lane < 16 ==> #[trigger] i8x16(four)[lane] == 4,
            forall|lane: int| 0 <= lane < 16 ==> #[trigger] i8x16(two)[lane] == 2,
        ensures
            final(keys).len() == old(keys).len(),
            forall|row: int|
                to <= row < to + 16 ==> #[trigger] pair_at(final(keys)@, row) == key_of(
                    u8x16(discount)[row - to],
                    u8x16(tax)[row - to],
                    u8x16(flag)[row - to],
                    u8x16(status)[row - to],
                ),
            forall|i: int|
                0 <= i < old(keys).len() && !(2 * to <= i < 2 * to + 32) ==> #[trigger] final(keys)@[i] == old(keys)@[i],
    {
        let moved_tax = vshlq_u8(tax, four);
        let low = vorrq_u8(discount, moved_tax);
        let moved_status = vshlq_u8(status, two);
        let high = vorrq_u8(flag, moved_status);
        let first_bytes = vzip1q_u8(low, high);
        let second_bytes = vzip2q_u8(low, high);
        vst1q_u8(keys, 2 * to, first_bytes);
        let ghost keys_between = keys@;
        vst1q_u8(keys, 2 * to + 16, second_bytes);
        proof {
            assert forall|row: int| to <= row < to + 16 implies #[trigger] pair_at(keys@, row) == key_of(
                u8x16(discount)[row - to],
                u8x16(tax)[row - to],
                u8x16(flag)[row - to],
                u8x16(status)[row - to],
            ) by {
                let lane = row - to;
                assert(i8x16(four)[lane] == 4);
                assert(i8x16(two)[lane] == 2);
                assert(u8x16(moved_tax)[lane] == u8x16(tax)[lane] << 4u8);
                assert(u8x16(low)[lane] == u8x16(discount)[lane] | u8x16(moved_tax)[lane]);
                assert(u8x16(moved_status)[lane] == u8x16(status)[lane] << 2u8);
                assert(u8x16(high)[lane] == u8x16(flag)[lane] | u8x16(moved_status)[lane]);
                if lane < 8 {
                    assert(u8x16(first_bytes)[2 * lane] == u8x16(low)[lane]);
                    assert(u8x16(first_bytes)[2 * lane + 1] == u8x16(high)[lane]);
                    assert(keys_between[2 * to + 2 * lane] == u8x16(first_bytes)[2 * lane]);
                    assert(keys_between[2 * to + (2 * lane + 1)] == u8x16(first_bytes)[2 * lane + 1]);
                    assert(keys@[2 * row] == keys_between[2 * row]);
                    assert(keys@[2 * row + 1] == keys_between[2 * row + 1]);
                } else {
                    let half = lane - 8;
                    assert(u8x16(second_bytes)[2 * half] == u8x16(low)[lane]);
                    assert(u8x16(second_bytes)[2 * half + 1] == u8x16(high)[lane]);
                    assert(keys@[(2 * to + 16) + 2 * half] == u8x16(second_bytes)[2 * half]);
                    assert(keys@[(2 * to + 16) + (2 * half + 1)] == u8x16(second_bytes)[2 * half + 1]);
                }
            }
        }
    }

    /// Writes the amounts of 16 rows, whose positions in the dictionary of quantities the register
    /// has.
    #[inline(always)]
    fn fill_amount_step(
        amounts: &mut [u16],
        to: usize,
        quantity: uint8x16_t,
        low_table: &SpreadTable,
        high_table: &SpreadTable,
        table: Ghost<AmountTable>,
    )
        requires
            to + 16 <= old(amounts).len(),
            low_table.holds(table@.low@),
            high_table.holds(table@.high@),
        ensures
            final(amounts).len() == old(amounts).len(),
            forall|k: int|
                to <= k < to + 16 ==> (#[trigger] final(amounts)@[k]) == table@.amount_at(u8x16(quantity)[k - to]),
            forall|k: int|
                0 <= k < old(amounts).len() && !(to <= k < to + 16) ==> #[trigger] final(amounts)@[k] == old(
                    amounts,
                )@[k],
    {
        let low = low_table.find(quantity, Ghost(table@.low@));
        let high = high_table.find(quantity, Ghost(table@.high@));
        Self::store_pairs(amounts, to, low, high);
        proof {
            assert forall|k: int| to <= k < to + 16 implies (#[trigger] amounts@[k]) == table@.amount_at(
                u8x16(quantity)[k - to],
            ) by {
                let lane = k - to;
                assert(u8x16(low)[lane] == byte_or_zero(table@.low@, u8x16(quantity)[lane]));
                assert(u8x16(high)[lane] == byte_or_zero(table@.high@, u8x16(quantity)[lane]));
            }
        }
    }

    /// Writes the keys and amounts of the first rows, 16 at a time, and returns of how many it
    /// did. Fails if one of them has a position that is not below the number of entries of its
    /// dictionary.
    fn fill_blocks(
        &mut self,
        codes: &CodeBatch<'_>,
        count: usize,
        sizes: &DictionarySizes,
        table: &AmountTable,
    ) -> (result: Result<usize, UnaryError>)
        requires
            2 * count <= old(self).keys@.len(),
            2 * count <= usize::MAX,
            count <= old(self).amounts@.len(),
            codes.has_rows(count as int),
            sizes.discounts <= 16,
            sizes.taxes <= 16,
            sizes.flags <= 4,
            sizes.statuses <= 2,
            table.low@.len() == 64,
            table.high@.len() == 64,
        ensures
            final(self).keys@.len() == old(self).keys@.len(),
            final(self).amounts@.len() == old(self).amounts@.len(),
            result matches Ok(done) ==> {
                &&& done <= count
                &&& forall|row: int| 0 <= row < done ==> #[trigger] codes.has_key_at(final(self).keys@, *sizes, row)
                &&& forall|row: int|
                    0 <= row < done ==> #[trigger] codes.has_amount_at(final(self).amounts@, *table, row)
            },
    {
        let discounts = codes.discounts;
        let taxes = codes.taxes;
        let flags = codes.flags;
        let statuses = codes.statuses;
        let quantities = codes.quantities;
        let four = vdupq_n_s8(4);
        let two = vdupq_n_s8(2);
        let low_table = SpreadTable::load(table.low.as_slice());
        let high_table = SpreadTable::load(table.high.as_slice());
        let mut largest_discount = vdupq_n_u8(0);
        let mut largest_tax = vdupq_n_u8(0);
        let mut largest_flag = vdupq_n_u8(0);
        let mut largest_status = vdupq_n_u8(0);
        let mut largest_quantity = vdupq_n_u8(0);
        proof {
            nothing_is_covered(discounts@, largest_discount);
            nothing_is_covered(taxes@, largest_tax);
            nothing_is_covered(flags@, largest_flag);
            nothing_is_covered(statuses@, largest_status);
            nothing_is_covered(quantities@, largest_quantity);
        }
        let mut i: usize = 0;
        while count - i >= 16
            invariant
                i <= count,
                i % 16 == 0,
                2 * count <= self.keys@.len(),
                2 * count <= usize::MAX,
                count <= self.amounts@.len(),
                codes.has_rows(count as int),
                discounts == codes.discounts,
                taxes == codes.taxes,
                flags == codes.flags,
                statuses == codes.statuses,
                quantities == codes.quantities,
                forall|lane: int| 0 <= lane < 16 ==> #[trigger] i8x16(four)[lane] == 4,
                forall|lane: int| 0 <= lane < 16 ==> #[trigger] i8x16(two)[lane] == 2,
                low_table.holds(table.low@),
                high_table.holds(table.high@),
                self.keys@.len() == old(self).keys@.len(),
                self.amounts@.len() == old(self).amounts@.len(),
                is_covered(discounts@, i as int, largest_discount),
                is_covered(taxes@, i as int, largest_tax),
                is_covered(flags@, i as int, largest_flag),
                is_covered(statuses@, i as int, largest_status),
                is_covered(quantities@, i as int, largest_quantity),
                forall|row: int| 0 <= row < i ==> #[trigger] codes.has_packed_key_at(self.keys@, row),
                forall|row: int| 0 <= row < i ==> #[trigger] codes.has_amount_at(self.amounts@, *table, row),
            decreases count - i,
        {
            let discount = vld1q_u8(discounts, i);
            let tax = vld1q_u8(taxes, i);
            let flag = vld1q_u8(flags, i);
            let status = vld1q_u8(statuses, i);
            let quantity = vld1q_u8(quantities, i);
            let ghost was_largest_discount = largest_discount;
            let ghost was_largest_tax = largest_tax;
            let ghost was_largest_flag = largest_flag;
            let ghost was_largest_status = largest_status;
            let ghost was_largest_quantity = largest_quantity;
            let ghost keys_then = self.keys@;
            let ghost amounts_then = self.amounts@;
            largest_discount = vmaxq_u8(largest_discount, discount);
            largest_tax = vmaxq_u8(largest_tax, tax);
            largest_flag = vmaxq_u8(largest_flag, flag);
            largest_status = vmaxq_u8(largest_status, status);
            largest_quantity = vmaxq_u8(largest_quantity, quantity);
            Self::fill_step(self.keys.as_mut_slice(), i, discount, tax, flag, status, four, two);
            Self::fill_amount_step(self.amounts.as_mut_slice(), i, quantity, &low_table, &high_table, Ghost(*table));
            proof {
                largest_covers_more(discounts@, i as int, was_largest_discount, discount, largest_discount);
                largest_covers_more(taxes@, i as int, was_largest_tax, tax, largest_tax);
                largest_covers_more(flags@, i as int, was_largest_flag, flag, largest_flag);
                largest_covers_more(statuses@, i as int, was_largest_status, status, largest_status);
                largest_covers_more(quantities@, i as int, was_largest_quantity, quantity, largest_quantity);
                assert forall|row: int| 0 <= row < i + 16 implies #[trigger] codes.has_packed_key_at(
                    self.keys@,
                    row,
                ) by {
                    if row >= i {
                        let lane = row - i;
                        assert(u8x16(discount)[lane] == discounts@[i + lane]);
                        assert(u8x16(tax)[lane] == taxes@[i + lane]);
                        assert(u8x16(flag)[lane] == flags@[i + lane]);
                        assert(u8x16(status)[lane] == statuses@[i + lane]);
                        assert(pair_at(self.keys@, row) == key_of(
                            u8x16(discount)[row - i],
                            u8x16(tax)[row - i],
                            u8x16(flag)[row - i],
                            u8x16(status)[row - i],
                        ));
                    } else {
                        assert(codes.has_packed_key_at(keys_then, row));
                        assert(self.keys@[2 * row] == keys_then[2 * row]);
                        assert(self.keys@[2 * row + 1] == keys_then[2 * row + 1]);
                    }
                }
                assert forall|row: int| 0 <= row < i + 16 implies #[trigger] codes.has_amount_at(
                    self.amounts@,
                    *table,
                    row,
                ) by {
                    if row >= i {
                        let lane = row - i;
                        assert(u8x16(quantity)[lane] == quantities@[i + lane]);
                        assert(self.amounts@[row] == table.amount_at(u8x16(quantity)[row - i]));
                    } else {
                        assert(codes.has_amount_at(amounts_then, *table, row));
                        assert(self.amounts@[row] == amounts_then[row]);
                    }
                }
            }
            i = i + 16;
        }
        let most_discount = vmaxvq_u8(largest_discount);
        let most_tax = vmaxvq_u8(largest_tax);
        let most_flag = vmaxvq_u8(largest_flag);
        let most_status = vmaxvq_u8(largest_status);
        let most_quantity = vmaxvq_u8(largest_quantity);
        if i > 0 && (most_discount as usize >= sizes.discounts || most_tax as usize >= sizes.taxes || most_flag as usize
            >= sizes.flags || most_status as usize >= sizes.statuses || most_quantity as usize >= sizes.quantities) {
            return Err(create_error("a page has a position that its dictionary does not have"));
        }
        proof {
            if i > 0 {
                bytes_are_at_most(discounts@, i as int, largest_discount, most_discount);
                bytes_are_at_most(taxes@, i as int, largest_tax, most_tax);
                bytes_are_at_most(flags@, i as int, largest_flag, most_flag);
                bytes_are_at_most(statuses@, i as int, largest_status, most_status);
                bytes_are_at_most(quantities@, i as int, largest_quantity, most_quantity);
                codes.covered_rows_have_keys(
                    self.keys@,
                    *sizes,
                    i as int,
                    DictionarySizes {
                        discounts: most_discount as usize,
                        taxes: most_tax as usize,
                        flags: most_flag as usize,
                        statuses: most_status as usize,
                        quantities: most_quantity as usize,
                    },
                );
            }
        }
        Ok(i)
    }

    /// Writes the key and the amount of each of the first `count` rows. Fails if a row has a
    /// position that is not below the number of entries of its dictionary.
    pub fn fill(&mut self, codes: &CodeBatch<'_>, count: usize, sizes: &DictionarySizes, table: &AmountTable) -> (result:
        Result<(), UnaryError>)
        requires
            2 * count <= old(self).keys@.len(),
            2 * count <= usize::MAX,
            count <= old(self).amounts@.len(),
            codes.has_rows(count as int),
            sizes.discounts <= 16,
            sizes.taxes <= 16,
            sizes.flags <= 4,
            sizes.statuses <= 2,
            sizes.quantities <= 64,
            table.low@.len() == 64,
            table.high@.len() == 64,
        ensures
            final(self).keys@.len() == old(self).keys@.len(),
            final(self).amounts@.len() == old(self).amounts@.len(),
            result is Ok ==> {
                &&& forall|row: int| 0 <= row < count ==> #[trigger] codes.has_key_at(final(self).keys@, *sizes, row)
                &&& forall|row: int|
                    0 <= row < count ==> #[trigger] codes.has_amount_at(final(self).amounts@, *table, row)
            },
    {
        let mut i = self.fill_blocks(codes, count, sizes, table)?;
        let discounts = codes.discounts;
        let taxes = codes.taxes;
        let flags = codes.flags;
        let statuses = codes.statuses;
        let quantities = codes.quantities;
        while i < count
            invariant
                i <= count,
                2 * count <= self.keys@.len(),
                2 * count <= usize::MAX,
                count <= self.amounts@.len(),
                codes.has_rows(count as int),
                discounts == codes.discounts,
                taxes == codes.taxes,
                flags == codes.flags,
                statuses == codes.statuses,
                quantities == codes.quantities,
                sizes.discounts <= 16,
                sizes.taxes <= 16,
                sizes.flags <= 4,
                sizes.statuses <= 2,
                sizes.quantities <= 64,
                table.low@.len() == 64,
                table.high@.len() == 64,
                self.keys@.len() == old(self).keys@.len(),
                self.amounts@.len() == old(self).amounts@.len(),
                forall|row: int| 0 <= row < i ==> #[trigger] codes.has_key_at(self.keys@, *sizes, row),
                forall|row: int| 0 <= row < i ==> #[trigger] codes.has_amount_at(self.amounts@, *table, row),
            decreases count - i,
        {
            let discount = discounts[i];
            let tax = taxes[i];
            let flag = flags[i];
            let status = statuses[i];
            let quantity = quantities[i];
            if discount as usize >= sizes.discounts || tax as usize >= sizes.taxes || flag as usize >= sizes.flags
                || status as usize >= sizes.statuses || quantity as usize >= sizes.quantities {
                return Err(create_error("a page has a position that its dictionary does not have"));
            }
            let ghost keys_then = self.keys@;
            let ghost amounts_then = self.amounts@;
            self.keys.set(2 * i, discount + 16 * tax);
            self.keys.set(2 * i + 1, flag + 4 * status);
            self.amounts.set(i, table.low[quantity as usize] as u16 + 256 * (table.high[quantity as usize] as u16));
            proof {
                assert forall|row: int| 0 <= row < i + 1 implies #[trigger] codes.has_key_at(self.keys@, *sizes, row) by {
                    if row < i {
                        assert(codes.has_key_at(keys_then, *sizes, row));
                    }
                }
                assert forall|row: int| 0 <= row < i + 1 implies #[trigger] codes.has_amount_at(
                    self.amounts@,
                    *table,
                    row,
                ) by {
                    if row < i {
                        assert(codes.has_amount_at(amounts_then, *table, row));
                    }
                }
            }
            i = i + 1;
        }
        Ok(())
    }
}

} // verus!
