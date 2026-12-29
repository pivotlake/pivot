//! Sums of the rows of a row group by the positions that their values have in the dictionaries.

use super::model::GroupSums;
use super::model::Totals;
use super::model::group_totals;
use super::row_values::RowValues;
use super::row_values::Terms;
use super::row_values::totals_of_values;
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::simd::neon::uint64x2_t;
use sql_semantics::simd::neon::uint32x4_t;
use sql_semantics::simd::neon::u64x2;
use sql_semantics::simd::neon::u32x4;
use sql_semantics::simd::neon::u16x8;
use sql_semantics::simd::neon::vld1q_u64;
use sql_semantics::simd::neon::vst1q_u64;
use sql_semantics::simd::neon::vaddq_u64;
use sql_semantics::simd::neon::vld1q_u32;
use sql_semantics::simd::neon::vld1q_u16;
use sql_semantics::simd::neon::vmovl_low_u16;
use sql_semantics::simd::neon::vzip1q_u32;
use sql_semantics::simd::neon::vzip2q_u32;
use sql_semantics::simd::neon::vreinterpretq_u64_u32;
use super::bits::four_pairs_are_read;
use super::bits::four_twelves_are_read;
use super::bits::twelve_bits_are_in_two_bytes;
use super::bits::last_four_twelves_are_read;
use super::bits::pair_at;
use sql_semantics::pipeline::bytes::read_u64;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::simd::prefetch::prefetch;
use sql_semantics::simd::neon::vextq_u32;
use sql_semantics::simd::neon::vzip1q_u16;
use sql_semantics::simd::neon::vzip2q_u16;
use sql_semantics::simd::neon::vreinterpretq_u32_u16;
use sql_semantics::simd::neon::vmovl_low_u32;
use sql_semantics::simd::neon::vmovl_high_u32;
use sql_semantics::simd::neon::vdupq_laneq_u32;
use sql_semantics::simd::neon::vdupq_n_u16;
use sql_semantics::simd::neon::uint16x8_t;
use sql_semantics::simd::neon::vmaxq_u32;
use sql_semantics::simd::neon::vmaxvq_u32;
use sql_semantics::simd::neon::vdupq_n_u32;
use super::gather::GatherPlan;
use super::prices::PriceSums;
use super::prices::part_difference;
use super::prices::PREFETCH_AHEAD;
use super::sums::short_after;
use super::sums::short_of;
use super::sums::shorts_from;
use vstd::prelude::*;

verus! {

/// A bucket for each return flag, line status, discount and tax as the dictionaries of a row group
/// have them, and as many again that stay empty unless a page has a position that its dictionary
/// does not have.
pub const BUCKET_COUNT: usize = 4096;

/// The bucket of the rows that are too late to count.
pub const LATE_BUCKET: usize = 2047;

/// The bucket of the rows whose day is at a position that the dictionary does not have.
pub const NO_ENTRY: usize = 4095;

/// The most rows that a row group can have here.
pub const MOST_ROWS: usize = 0x2_0000;

/// No price that is added up is this large.
pub const PRICE_LIMIT: u64 = 0x100_0000;

/// No quantity that is added up is this large.
pub const AMOUNT_LIMIT: u64 = 0x4000;

/// What a row counts as in the second sum of its bucket, above the quantities.
pub const ONE_ROW: u64 = 0x8000_0000;

/// What a row adds to a bucket.
pub ghost struct Entry {
    pub place: int,
    pub price: int,
    pub amount: int,
}

impl Entry {
    pub open spec fn is_small(self) -> bool {
        &&& 0 <= self.place < BUCKET_COUNT
        &&& 0 <= self.price < PRICE_LIMIT
        &&& 0 <= self.amount < AMOUNT_LIMIT
    }
}

pub ghost struct BucketSums {
    pub row_count: int,
    pub price: int,
    pub amount: int,
}

/// What the rows with `entries` add to the bucket at `place`.
pub open spec fn bucket_sums(entries: Seq<Entry>, place: int) -> BucketSums
    decreases entries.len(),
{
    if entries.len() == 0 {
        BucketSums { row_count: 0, price: 0, amount: 0 }
    } else {
        let earlier = bucket_sums(entries.drop_last(), place);
        let last = entries.last();
        if last.place == place {
            BucketSums {
                row_count: earlier.row_count + 1,
                price: earlier.price + last.price,
                amount: earlier.amount + last.amount,
            }
        } else {
            earlier
        }
    }
}

pub proof fn bucket_is_bounded(entries: Seq<Entry>, place: int)
    requires
        forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).is_small(),
    ensures
        0 <= bucket_sums(entries, place).row_count <= entries.len(),
        0 <= bucket_sums(entries, place).price <= bucket_sums(entries, place).row_count * (PRICE_LIMIT - 1),
        0 <= bucket_sums(entries, place).amount <= bucket_sums(entries, place).row_count * (AMOUNT_LIMIT - 1),
    decreases entries.len(),
{
    if entries.len() > 0 {
        let earlier = entries.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).is_small() by {
            assert(entries[i].is_small());
        }
        bucket_is_bounded(earlier, place);
        assert(entries.last().is_small());
    }
}

/// A bucket that no row is in has nothing.
pub proof fn bucket_without_rows_is_empty(entries: Seq<Entry>, place: int)
    requires
        forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).place != place,
    ensures
        bucket_sums(entries, place) == (BucketSums { row_count: 0, price: 0, amount: 0 }),
    decreases entries.len(),
{
    if entries.len() > 0 {
        let earlier = entries.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).place != place by {
            assert(entries[i].place != place);
        }
        bucket_without_rows_is_empty(earlier, place);
        assert(entries.last() == entries[entries.len() - 1]);
    }
}

/// A bucket counts each row that is in it.
pub proof fn bucket_counts_its_rows(entries: Seq<Entry>, place: int, i: int)
    requires
        forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j]).is_small(),
        0 <= i < entries.len(),
        entries[i].place == place,
    ensures
        bucket_sums(entries, place).row_count >= 1,
        bucket_sums(entries, place).amount >= 0,
    decreases entries.len(),
{
    let earlier = entries.drop_last();
    assert forall|j: int| 0 <= j < earlier.len() implies (#[trigger] earlier[j]).is_small() by {
        assert(entries[j].is_small());
    }
    bucket_is_bounded(earlier, place);
    bucket_is_bounded(entries, place);
    if i < entries.len() - 1 {
        assert(earlier[i] == entries[i]);
        bucket_counts_its_rows(earlier, place, i);
    } else {
        assert(entries.last() == entries[i]);
    }
}

/// What the dictionaries of a row group have at each position.
pub ghost struct Codes {
    pub flags: Seq<u8>,
    pub statuses: Seq<u8>,
    pub discounts: Seq<int>,
    pub taxes: Seq<int>,
}

impl Codes {
    /// Whether the dictionaries are small enough for the buckets, and leave the last one free.
    pub open spec fn is_valid(self) -> bool {
        &&& self.flags.len() <= 4
        &&& self.statuses.len() <= 2
        &&& self.discounts.len() <= 16
        &&& self.taxes.len() <= 16
        &&& !(self.flags.len() == 4 && self.statuses.len() == 2 && self.discounts.len() == 16 && self.taxes.len()
            == 16)
    }

    /// Whether `place` is the bucket of positions that the dictionaries have.
    pub open spec fn has_bucket(self, place: int) -> bool {
        &&& 0 <= place < 2048
        &&& place % 16 < self.discounts.len()
        &&& place / 16 % 16 < self.taxes.len()
        &&& place / 256 % 4 < self.flags.len()
        &&& place / 1024 < self.statuses.len()
    }

    /// Whether the rows of the bucket at `place` have this return flag and line status.
    pub open spec fn is_bucket_of(self, place: int, flag: u8, status: u8) -> bool {
        &&& self.has_bucket(place)
        &&& self.flags[place / 256 % 4] == flag
        &&& self.statuses[place / 1024] == status
    }

    /// What the rows of the bucket at `place` add to the sums of their group.
    pub open spec fn bucket_totals(self, sums: BucketSums, place: int, terms: Terms) -> Totals {
        let discounted_price = sums.price * (terms.one_for_discount - self.discounts[place % 16]);
        Totals {
            row_count: sums.row_count,
            quantity: sums.amount,
            price: sums.price,
            discounted_price,
            charge: discounted_price * (terms.one_for_tax + self.taxes[place / 16 % 16]),
            discount: sums.row_count * self.discounts[place % 16],
        }
    }

    /// The sums of a group over the first `count` buckets.
    pub open spec fn folded(self, entries: Seq<Entry>, terms: Terms, flag: u8, status: u8, count: int) -> Totals
        decreases count,
    {
        if count <= 0 {
            Totals::zero()
        } else {
            let earlier = self.folded(entries, terms, flag, status, count - 1);
            if self.is_bucket_of(count - 1, flag, status) {
                earlier.plus(self.bucket_totals(bucket_sums(entries, count - 1), count - 1, terms))
            } else {
                earlier
            }
        }
    }

    /// The buckets of positions that the dictionaries do not have add nothing to a group.
    pub proof fn other_buckets_add_nothing(
        self,
        entries: Seq<Entry>,
        terms: Terms,
        flag: u8,
        status: u8,
        from: int,
        to: int,
    )
        requires
            0 <= from <= to,
            forall|place: int| from <= place < to ==> !self.has_bucket(place),
        ensures
            self.folded(entries, terms, flag, status, to) == self.folded(entries, terms, flag, status, from),
        decreases to - from,
    {
        if from < to {
            self.other_buckets_add_nothing(entries, terms, flag, status, from, to - 1);
            assert(!self.has_bucket(to - 1));
        }
    }

    /// The buckets from `place` up to `next`, none of which is of positions that the dictionaries
    /// have, add nothing to a group, and their sums are zero unless they are of the rows after the
    /// last day.
    pub proof fn skipped_buckets_are_empty(
        self,
        entries: Seq<Entry>,
        values: Seq<RowValues>,
        terms: Terms,
        sums: Seq<u64>,
        place: int,
        next: int,
    )
        requires
            0 <= place <= next <= 2048,
            sums.len() == 2 * BUCKET_COUNT,
            self.are_entries_of(entries, values, terms),
            forall|other: int| place <= other < next ==> !self.has_bucket(other),
            forall|other: int|
                place <= other < BUCKET_COUNT ==> has_sums_of(sums, other, #[trigger] bucket_sums(entries, other)),
        ensures
            forall|flag: u8, status: u8| #[trigger]
                self.folded(entries, terms, flag, status, next) == self.folded(entries, terms, flag, status, place),
            forall|i: int|
                2 * place <= i < 2 * next && i != 2 * LATE_BUCKET && i != 2 * LATE_BUCKET + 1 ==> #[trigger] sums[i] == 0,
    {
        assert forall|flag: u8, status: u8| #[trigger]
            self.folded(entries, terms, flag, status, next) == self.folded(entries, terms, flag, status, place) by {
            self.other_buckets_add_nothing(entries, terms, flag, status, place, next);
        }
        assert forall|i: int|
            2 * place <= i < 2 * next && i != 2 * LATE_BUCKET && i != 2 * LATE_BUCKET + 1 implies #[trigger] sums[i]
            == 0 by {
            let other = i / 2;
            assert forall|j: int| 0 <= j < entries.len() implies (#[trigger] entries[j]).place != other by {
                assert(self.is_entry_of(entries[j], values[j], terms));
            }
            bucket_without_rows_is_empty(entries, other);
            assert(has_sums_of(sums, other, bucket_sums(entries, other)));
        }
    }

    /// Whether `entry` is what the row with `values` adds to a bucket.
    pub open spec fn is_entry_of(self, entry: Entry, values: RowValues, terms: Terms) -> bool {
        if values.day <= terms.last_day {
            &&& self.has_bucket(entry.place)
            &&& values.discount == self.discounts[entry.place % 16]
            &&& values.tax == self.taxes[entry.place / 16 % 16]
            &&& values.flag == self.flags[entry.place / 256 % 4]
            &&& values.status == self.statuses[entry.place / 1024]
            &&& values.price == entry.price
            &&& values.quantity == entry.amount
        } else {
            entry.place == LATE_BUCKET
        }
    }

    pub open spec fn are_entries_of(self, entries: Seq<Entry>, values: Seq<RowValues>, terms: Terms) -> bool {
        &&& entries.len() == values.len()
        &&& forall|i: int| 0 <= i < entries.len() ==> self.is_entry_of(#[trigger] entries[i], values[i], terms)
    }

    /// Where the bucket is of the rows with these positions in the dictionaries.
    pub proof fn row_has_its_bucket(self, discount: int, tax: int, flag: int, status: int)
        requires
            self.is_valid(),
            0 <= discount < self.discounts.len(),
            0 <= tax < self.taxes.len(),
            0 <= flag < self.flags.len(),
            0 <= status < self.statuses.len(),
        ensures
            ({
                let place = discount + 16 * tax + 256 * flag + 1024 * status;
                &&& self.has_bucket(place)
                &&& place != LATE_BUCKET
                &&& place % 16 == discount
                &&& place / 16 % 16 == tax
                &&& place / 256 % 4 == flag
                &&& place / 1024 == status
            }),
    {
        let discount_bits = discount as u16;
        let tax_bits = tax as u16;
        let flag_bits = flag as u16;
        let status_bits = status as u16;
        let place = (discount + 16 * tax + 256 * flag + 1024 * status) as u16;
        assert(place % 16 == discount_bits && place / 16 % 16 == tax_bits && place / 256 % 4 == flag_bits && place
            / 1024 == status_bits && place < 2048 && (place == 2047 ==> discount_bits == 15 && tax_bits == 15
            && flag_bits == 3 && status_bits == 1)) by (bit_vector)
            requires
                discount_bits < 16,
                tax_bits < 16,
                flag_bits < 4,
                status_bits < 2,
                place == discount_bits + 16 * tax_bits + 256 * flag_bits + 1024 * status_bits,
        ;
    }

    /// One more row adds what it has for the group to the bucket that it is in.
    proof fn fold_with_one_more(
        self,
        entries: Seq<Entry>,
        entry: Entry,
        values: RowValues,
        terms: Terms,
        flag: u8,
        status: u8,
        count: int,
    )
        requires
            self.is_valid(),
            self.is_entry_of(entry, values, terms),
            0 <= count <= 2048,
        ensures
            self.folded(entries.push(entry), terms, flag, status, count) == self.folded(
                entries,
                terms,
                flag,
                status,
                count,
            ).plus(
                if entry.place < count {
                    values.totals_in(terms, flag, status)
                } else {
                    Totals::zero()
                },
            ),
        decreases count,
    {
        if count > 0 {
            self.fold_with_one_more(entries, entry, values, terms, flag, status, count - 1);
            let place = count - 1;
            let more = entries.push(entry);
            assert(more.drop_last() =~= entries);
            let before = bucket_sums(entries, place);
            if entry.place == place && self.is_bucket_of(place, flag, status) {
                let discount = self.discounts[place % 16];
                let kept = terms.one_for_discount - discount;
                let taxed = terms.one_for_tax + self.taxes[place / 16 % 16];
                assert((before.price + entry.price) * kept == before.price * kept + entry.price * kept)
                    by (nonlinear_arith);
                assert((before.price * kept + entry.price * kept) * taxed == before.price * kept * taxed
                    + entry.price * kept * taxed) by (nonlinear_arith);
                assert((before.row_count + 1) * discount == before.row_count * discount + discount)
                    by (nonlinear_arith);
                assert(values.day <= terms.last_day);
            }
        }
    }

    /// The buckets have the sums of each group, if every row is in its own.
    pub proof fn buckets_are_folded(
        self,
        entries: Seq<Entry>,
        values: Seq<RowValues>,
        terms: Terms,
        flag: u8,
        status: u8,
    )
        requires
            self.is_valid(),
            self.are_entries_of(entries, values, terms),
        ensures
            self.folded(entries, terms, flag, status, 2048) == totals_of_values(values, terms, flag, status),
        decreases entries.len(),
    {
        if entries.len() == 0 {
            self.nothing_is_folded(terms, flag, status, 2048);
            assert(entries =~= Seq::empty());
        } else {
            let (earlier, earlier_values) = (entries.drop_last(), values.drop_last());
            assert forall|i: int| 0 <= i < earlier.len() implies self.is_entry_of(
                #[trigger] earlier[i],
                earlier_values[i],
                terms,
            ) by {
                assert(self.is_entry_of(entries[i], values[i], terms));
            }
            self.buckets_are_folded(earlier, earlier_values, terms, flag, status);
            assert(self.is_entry_of(entries[entries.len() - 1], values[entries.len() - 1], terms));
            self.fold_with_one_more(earlier, entries.last(), values.last(), terms, flag, status, 2048);
            assert(earlier.push(entries.last()) =~= entries);
        }
    }

    proof fn nothing_is_folded(self, terms: Terms, flag: u8, status: u8, count: int)
        ensures
            self.folded(Seq::empty(), terms, flag, status, count) == Totals::zero(),
        decreases count,
    {
        if count > 0 {
            self.nothing_is_folded(terms, flag, status, count - 1);
            let kept = terms.one_for_discount - self.discounts[(count - 1) % 16];
            let taxed = terms.one_for_tax + self.taxes[(count - 1) / 16 % 16];
            assert(0 * kept == 0 && 0 * kept * taxed == 0) by (nonlinear_arith);
            assert(0 * self.discounts[(count - 1) % 16] == 0) by (nonlinear_arith);
        }
    }
}

/// What the dictionaries have, as they are read.
pub open spec fn codes_of(flags: Seq<u8>, statuses: Seq<u8>, discounts: Seq<i64>, taxes: Seq<i64>) -> Codes {
    Codes {
        flags,
        statuses,
        discounts: discounts.map_values(|digits: i64| digits as int),
        taxes: taxes.map_values(|digits: i64| digits as int),
    }
}

/// Whether the two sums of the bucket at `place` are those of `bucket`.
pub open spec fn has_sums_of(sums: Seq<u64>, place: int, bucket: BucketSums) -> bool {
    &&& sums[2 * place] == bucket.price
    &&& sums[2 * place + 1] == bucket.amount + bucket.row_count * ONE_ROW
}

/// For each position in a dictionary of days, what is added to the place of the bucket of a row
/// with that day, so that rows after the last day are in a bucket of their own.
pub struct MarkTable {
    pub marks: [u16; 4096],
}

impl MarkTable {
    pub open spec fn is_valid(&self) -> bool {
        forall|position: int|
            0 <= position < 4096 ==> (#[trigger] self.marks@[position]) == 0 || self.marks@[position] == LATE_BUCKET
                || self.marks@[position] == NO_ENTRY
    }

    /// A table that has no entry at any position.
    pub fn new() -> (table: MarkTable)
        ensures
            table.is_valid(),
            forall|position: int| 0 <= position < 4096 ==> #[trigger] table.marks@[position] == NO_ENTRY,
    {
        MarkTable { marks: [NO_ENTRY as u16; 4096] }
    }
}

/// What row `k` of those that were read adds: its key says where its bucket is unless the entry
/// of the dictionary of days at its position has a mark, and its price is at `first + k`.
pub open spec fn entry_of_row(
    keys: Seq<u8>,
    positions: Seq<u8>,
    marks: Seq<u16>,
    amounts: Seq<u16>,
    prices: Seq<u32>,
    first: int,
    k: int,
) -> Entry {
    Entry {
        place: if marks[pair_at(positions, k)] == 0 {
            pair_at(keys, k)
        } else {
            marks[pair_at(positions, k)] as int
        },
        price: prices[first + k] as int,
        amount: amounts[k] as int,
    }
}

/// What four rows add to their buckets, each as a register with the price and then the amount
/// below one for the row.
pub struct RowRecords {
    pub first: uint64x2_t,
    pub second: uint64x2_t,
    pub third: uint64x2_t,
    pub fourth: uint64x2_t,
}

impl RowRecords {
    pub open spec fn record_at(&self, lane: int) -> uint64x2_t {
        if lane == 0 {
            self.first
        } else if lane == 1 {
            self.second
        } else if lane == 2 {
            self.third
        } else {
            self.fourth
        }
    }

    /// The amounts of the eight rows from `amount_start` on, each with one for its row: those of
    /// the first four rows, and those of the last four.
    #[inline(always)]
    pub fn load_amounts(amounts: &[u16], amount_start: usize, one_row: uint16x8_t) -> (loaded: (uint32x4_t, uint32x4_t))
        requires
            amount_start + 8 <= amounts.len(),
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
        ensures
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(loaded.0)[lane] == amounts@[amount_start + lane] + ONE_ROW,
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(loaded.1)[lane] == amounts@[amount_start + 4 + lane] + ONE_ROW,
    {
        let narrow = vld1q_u16(amounts, amount_start);
        let low_zipped = vzip1q_u16(narrow, one_row);
        let high_zipped = vzip2q_u16(narrow, one_row);
        let low = vreinterpretq_u32_u16(low_zipped);
        let high = vreinterpretq_u32_u16(high_zipped);
        proof {
            assert(u16x8(narrow)[0] == amounts@[amount_start + 0]);
            assert(u16x8(narrow)[1] == amounts@[amount_start + 1]);
            assert(u16x8(narrow)[2] == amounts@[amount_start + 2]);
            assert(u16x8(narrow)[3] == amounts@[amount_start + 3]);
            assert(u16x8(narrow)[4] == amounts@[amount_start + 4]);
            assert(u16x8(narrow)[5] == amounts@[amount_start + 5]);
            assert(u16x8(narrow)[6] == amounts@[amount_start + 6]);
            assert(u16x8(narrow)[7] == amounts@[amount_start + 7]);
            assert(u16x8(one_row)[0] == 0x8000 && u16x8(one_row)[1] == 0x8000);
            assert(u16x8(one_row)[2] == 0x8000 && u16x8(one_row)[3] == 0x8000);
            assert(u16x8(one_row)[4] == 0x8000 && u16x8(one_row)[5] == 0x8000);
            assert(u16x8(one_row)[6] == 0x8000 && u16x8(one_row)[7] == 0x8000);
            assert(u16x8(low_zipped)[0] == u16x8(narrow)[0] && u16x8(low_zipped)[1] == u16x8(one_row)[0]);
            assert(u16x8(low_zipped)[2] == u16x8(narrow)[1] && u16x8(low_zipped)[3] == u16x8(one_row)[1]);
            assert(u16x8(low_zipped)[4] == u16x8(narrow)[2] && u16x8(low_zipped)[5] == u16x8(one_row)[2]);
            assert(u16x8(low_zipped)[6] == u16x8(narrow)[3] && u16x8(low_zipped)[7] == u16x8(one_row)[3]);
            assert(u16x8(high_zipped)[0] == u16x8(narrow)[4] && u16x8(high_zipped)[1] == u16x8(one_row)[4]);
            assert(u16x8(high_zipped)[2] == u16x8(narrow)[5] && u16x8(high_zipped)[3] == u16x8(one_row)[5]);
            assert(u16x8(high_zipped)[4] == u16x8(narrow)[6] && u16x8(high_zipped)[5] == u16x8(one_row)[6]);
            assert(u16x8(high_zipped)[6] == u16x8(narrow)[7] && u16x8(high_zipped)[7] == u16x8(one_row)[7]);
            assert(u32x4(low)[0] == u16x8(low_zipped)[2 * 0int] as u32 | (u16x8(low_zipped)[2 * 0int + 1] as u32) << 16);
            assert(u32x4(low)[1] == u16x8(low_zipped)[2 * 1int] as u32 | (u16x8(low_zipped)[2 * 1int + 1] as u32) << 16);
            assert(u32x4(low)[2] == u16x8(low_zipped)[2 * 2int] as u32 | (u16x8(low_zipped)[2 * 2int + 1] as u32) << 16);
            assert(u32x4(low)[3] == u16x8(low_zipped)[2 * 3int] as u32 | (u16x8(low_zipped)[2 * 3int + 1] as u32) << 16);
            assert(u32x4(high)[0] == u16x8(high_zipped)[2 * 0int] as u32 | (u16x8(high_zipped)[2 * 0int + 1] as u32) << 16);
            assert(u32x4(high)[1] == u16x8(high_zipped)[2 * 1int] as u32 | (u16x8(high_zipped)[2 * 1int + 1] as u32) << 16);
            assert(u32x4(high)[2] == u16x8(high_zipped)[2 * 2int] as u32 | (u16x8(high_zipped)[2 * 2int + 1] as u32) << 16);
            assert(u32x4(high)[3] == u16x8(high_zipped)[2 * 3int] as u32 | (u16x8(high_zipped)[2 * 3int + 1] as u32) << 16);
            amount_is_below_one_row(u16x8(narrow)[0]);
            amount_is_below_one_row(u16x8(narrow)[1]);
            amount_is_below_one_row(u16x8(narrow)[2]);
            amount_is_below_one_row(u16x8(narrow)[3]);
            amount_is_below_one_row(u16x8(narrow)[4]);
            amount_is_below_one_row(u16x8(narrow)[5]);
            amount_is_below_one_row(u16x8(narrow)[6]);
            amount_is_below_one_row(u16x8(narrow)[7]);
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(low)[lane] == amounts@[amount_start + lane]
                + ONE_ROW by {
                if lane == 0 {
                } else if lane == 1 {
                } else if lane == 2 {
                } else {
                    assert(lane == 3);
                }
            }
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(high)[lane] == amounts@[amount_start + 4 + lane]
                + ONE_ROW by {
                if lane == 0 {
                } else if lane == 1 {
                } else if lane == 2 {
                } else {
                    assert(lane == 3);
                }
            }
        }
        (low, high)
    }

    /// The registers of four rows whose prices are the lanes of `price` and whose amounts, each
    /// with one for its row, are the lanes of `amount`.
    #[inline(always)]
    pub fn from_pairs(price: uint32x4_t, amount: uint32x4_t) -> (records: RowRecords)
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> {
                    &&& u64x2(#[trigger] records.record_at(lane))[0] == u32x4(price)[lane]
                    &&& u64x2(records.record_at(lane))[1] == u32x4(amount)[lane]
                },
    {
        let low = vzip1q_u32(price, amount);
        let high = vzip2q_u32(price, amount);
        let records = RowRecords {
            first: vmovl_low_u32(low),
            second: vmovl_high_u32(low),
            third: vmovl_low_u32(high),
            fourth: vmovl_high_u32(high),
        };
        proof {
            assert(u32x4(low)[0] == u32x4(price)[0] && u32x4(low)[1] == u32x4(amount)[0]);
            assert(u32x4(low)[2] == u32x4(price)[1] && u32x4(low)[3] == u32x4(amount)[1]);
            assert(u32x4(high)[0] == u32x4(price)[2] && u32x4(high)[1] == u32x4(amount)[2]);
            assert(u32x4(high)[2] == u32x4(price)[3] && u32x4(high)[3] == u32x4(amount)[3]);
            assert(u64x2(records.first)[0] == u32x4(low)[0] as u64 && u64x2(records.first)[1] == u32x4(low)[1] as u64);
            assert(u64x2(records.second)[0] == u32x4(low)[0int + 2] as u64 && u64x2(records.second)[1] == u32x4(low)[1int + 2] as u64);
            assert(u64x2(records.third)[0] == u32x4(high)[0] as u64 && u64x2(records.third)[1] == u32x4(high)[1] as u64);
            assert(u64x2(records.fourth)[0] == u32x4(high)[0int + 2] as u64 && u64x2(records.fourth)[1] == u32x4(high)[1int + 2] as u64);
            assert forall|lane: int| 0 <= lane < 4 implies {
                &&& u64x2(#[trigger] records.record_at(lane))[0] == u32x4(price)[lane]
                &&& u64x2(records.record_at(lane))[1] == u32x4(amount)[lane]
            } by {
                if lane == 0 {
                } else if lane == 1 {
                } else if lane == 2 {
                } else {
                    assert(lane == 3);
                }
            }
        }
        records
    }

    /// The registers of four rows whose prices are the lanes of `price` and whose amounts start at
    /// `amount_start`.
    #[inline(always)]
    pub fn from_lanes(price: uint32x4_t, amounts: &[u16], amount_start: usize, one_row: uint16x8_t) -> (records:
        RowRecords)
        requires
            amount_start + 8 <= amounts.len(),
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> {
                    &&& u64x2(#[trigger] records.record_at(lane))[0] == u32x4(price)[lane]
                    &&& u64x2(records.record_at(lane))[1] == amounts@[amount_start + lane] + ONE_ROW
                },
    {
        let narrow_amount = vld1q_u16(amounts, amount_start);
        let zipped = vzip1q_u16(narrow_amount, one_row);
        let amount = vreinterpretq_u32_u16(zipped);
        let low = vzip1q_u32(price, amount);
        let high = vzip2q_u32(price, amount);
        let records = RowRecords {
            first: vmovl_low_u32(low),
            second: vmovl_high_u32(low),
            third: vmovl_low_u32(high),
            fourth: vmovl_high_u32(high),
        };
        proof {
            assert(u16x8(narrow_amount)[0] == amounts@[amount_start + 0]);
            assert(u16x8(narrow_amount)[1] == amounts@[amount_start + 1]);
            assert(u16x8(narrow_amount)[2] == amounts@[amount_start + 2]);
            assert(u16x8(narrow_amount)[3] == amounts@[amount_start + 3]);
            assert(u16x8(one_row)[0] == 0x8000 && u16x8(one_row)[1] == 0x8000);
            assert(u16x8(one_row)[2] == 0x8000 && u16x8(one_row)[3] == 0x8000);
            assert(u16x8(zipped)[0] == u16x8(narrow_amount)[0] && u16x8(zipped)[1] == u16x8(one_row)[0]);
            assert(u16x8(zipped)[2] == u16x8(narrow_amount)[1] && u16x8(zipped)[3] == u16x8(one_row)[1]);
            assert(u16x8(zipped)[4] == u16x8(narrow_amount)[2] && u16x8(zipped)[5] == u16x8(one_row)[2]);
            assert(u16x8(zipped)[6] == u16x8(narrow_amount)[3] && u16x8(zipped)[7] == u16x8(one_row)[3]);
            assert(u32x4(amount)[0] == u16x8(zipped)[2 * 0int] as u32 | (u16x8(zipped)[2 * 0int + 1] as u32) << 16);
            assert(u32x4(amount)[1] == u16x8(zipped)[2 * 1int] as u32 | (u16x8(zipped)[2 * 1int + 1] as u32) << 16);
            assert(u32x4(amount)[2] == u16x8(zipped)[2 * 2int] as u32 | (u16x8(zipped)[2 * 2int + 1] as u32) << 16);
            assert(u32x4(amount)[3] == u16x8(zipped)[2 * 3int] as u32 | (u16x8(zipped)[2 * 3int + 1] as u32) << 16);
            amount_is_below_one_row(u16x8(narrow_amount)[0]);
            amount_is_below_one_row(u16x8(narrow_amount)[1]);
            amount_is_below_one_row(u16x8(narrow_amount)[2]);
            amount_is_below_one_row(u16x8(narrow_amount)[3]);
            assert(u32x4(low)[0] == u32x4(price)[0] && u32x4(low)[1] == u32x4(amount)[0]);
            assert(u32x4(low)[2] == u32x4(price)[1] && u32x4(low)[3] == u32x4(amount)[1]);
            assert(u32x4(high)[0] == u32x4(price)[2] && u32x4(high)[1] == u32x4(amount)[2]);
            assert(u32x4(high)[2] == u32x4(price)[3] && u32x4(high)[3] == u32x4(amount)[3]);
            assert(u64x2(records.first)[0] == u32x4(low)[0] as u64 && u64x2(records.first)[1] == u32x4(low)[1] as u64);
            assert(u64x2(records.second)[0] == u32x4(low)[0int + 2] as u64 && u64x2(records.second)[1] == u32x4(low)[1int + 2] as u64);
            assert(u64x2(records.third)[0] == u32x4(high)[0] as u64 && u64x2(records.third)[1] == u32x4(high)[1] as u64);
            assert(u64x2(records.fourth)[0] == u32x4(high)[0int + 2] as u64 && u64x2(records.fourth)[1] == u32x4(high)[1int + 2] as u64);
            assert forall|lane: int| 0 <= lane < 4 implies {
                &&& u64x2(#[trigger] records.record_at(lane))[0] == u32x4(price)[lane]
                &&& u64x2(records.record_at(lane))[1] == amounts@[amount_start + lane] + ONE_ROW
            } by {
                if lane == 0 {
                } else if lane == 1 {
                } else if lane == 2 {
                } else {
                    assert(lane == 3);
                }
            }
        }
        records
    }

    /// The registers of the rows whose prices and amounts start at `price_start` and `amount_start`.
    #[inline(always)]
    pub fn load(prices: &[u32], price_start: usize, amounts: &[u16], amount_start: usize, one_row: uint16x8_t) -> (records:
        RowRecords)
        requires
            price_start + 4 <= prices.len(),
            amount_start + 8 <= amounts.len(),
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> {
                    &&& u64x2(#[trigger] records.record_at(lane))[0] == prices@[price_start + lane]
                    &&& u64x2(records.record_at(lane))[1] == amounts@[amount_start + lane] + ONE_ROW
                },
    {
        let price = vld1q_u32(prices, price_start);
        let narrow_amount = vld1q_u16(amounts, amount_start);
        let zipped = vzip1q_u16(narrow_amount, one_row);
        let amount = vreinterpretq_u32_u16(zipped);
        let low = vzip1q_u32(price, amount);
        let high = vzip2q_u32(price, amount);
        let records = RowRecords {
            first: vmovl_low_u32(low),
            second: vmovl_high_u32(low),
            third: vmovl_low_u32(high),
            fourth: vmovl_high_u32(high),
        };
        proof {
            assert(u32x4(price)[0] == prices@[price_start + 0]);
            assert(u32x4(price)[1] == prices@[price_start + 1]);
            assert(u32x4(price)[2] == prices@[price_start + 2]);
            assert(u32x4(price)[3] == prices@[price_start + 3]);
            assert(u16x8(narrow_amount)[0] == amounts@[amount_start + 0]);
            assert(u16x8(narrow_amount)[1] == amounts@[amount_start + 1]);
            assert(u16x8(narrow_amount)[2] == amounts@[amount_start + 2]);
            assert(u16x8(narrow_amount)[3] == amounts@[amount_start + 3]);
            assert(u16x8(one_row)[0] == 0x8000 && u16x8(one_row)[1] == 0x8000);
            assert(u16x8(one_row)[2] == 0x8000 && u16x8(one_row)[3] == 0x8000);
            assert(u16x8(zipped)[0] == u16x8(narrow_amount)[0] && u16x8(zipped)[1] == u16x8(one_row)[0]);
            assert(u16x8(zipped)[2] == u16x8(narrow_amount)[1] && u16x8(zipped)[3] == u16x8(one_row)[1]);
            assert(u16x8(zipped)[4] == u16x8(narrow_amount)[2] && u16x8(zipped)[5] == u16x8(one_row)[2]);
            assert(u16x8(zipped)[6] == u16x8(narrow_amount)[3] && u16x8(zipped)[7] == u16x8(one_row)[3]);
            assert(u32x4(amount)[0] == u16x8(zipped)[2 * 0int] as u32 | (u16x8(zipped)[2 * 0int + 1] as u32) << 16);
            assert(u32x4(amount)[1] == u16x8(zipped)[2 * 1int] as u32 | (u16x8(zipped)[2 * 1int + 1] as u32) << 16);
            assert(u32x4(amount)[2] == u16x8(zipped)[2 * 2int] as u32 | (u16x8(zipped)[2 * 2int + 1] as u32) << 16);
            assert(u32x4(amount)[3] == u16x8(zipped)[2 * 3int] as u32 | (u16x8(zipped)[2 * 3int + 1] as u32) << 16);
            amount_is_below_one_row(u16x8(narrow_amount)[0]);
            amount_is_below_one_row(u16x8(narrow_amount)[1]);
            amount_is_below_one_row(u16x8(narrow_amount)[2]);
            amount_is_below_one_row(u16x8(narrow_amount)[3]);
            assert(u32x4(low)[0] == u32x4(price)[0] && u32x4(low)[1] == u32x4(amount)[0]);
            assert(u32x4(low)[2] == u32x4(price)[1] && u32x4(low)[3] == u32x4(amount)[1]);
            assert(u32x4(high)[0] == u32x4(price)[2] && u32x4(high)[1] == u32x4(amount)[2]);
            assert(u32x4(high)[2] == u32x4(price)[3] && u32x4(high)[3] == u32x4(amount)[3]);
            assert(u64x2(records.first)[0] == u32x4(low)[0] as u64 && u64x2(records.first)[1] == u32x4(low)[1] as u64);
            assert(u64x2(records.second)[0] == u32x4(low)[0int + 2] as u64 && u64x2(records.second)[1] == u32x4(low)[1int + 2] as u64);
            assert(u64x2(records.third)[0] == u32x4(high)[0] as u64 && u64x2(records.third)[1] == u32x4(high)[1] as u64);
            assert(u64x2(records.fourth)[0] == u32x4(high)[0int + 2] as u64 && u64x2(records.fourth)[1] == u32x4(high)[1int + 2] as u64);
            assert forall|lane: int| 0 <= lane < 4 implies {
                &&& u64x2(#[trigger] records.record_at(lane))[0] == prices@[price_start + lane]
                &&& u64x2(records.record_at(lane))[1] == amounts@[amount_start + lane] + ONE_ROW
            } by {
                if lane == 0 {
                } else if lane == 1 {
                } else if lane == 2 {
                } else {
                    assert(lane == 3);
                }
            }
        }
        records
    }
}

/// An amount with the half of a number above it that has only its highest bit is the amount below
/// one for the row.
pub proof fn amount_is_below_one_row(amount: u16)
    ensures
        (amount as u32 | (0x8000u16 as u32) << 16) as u64 == amount as u64 + 0x8000_0000u64,
{
    assert((amount as u32 | (0x8000u16 as u32) << 16) as u64 == amount as u64 + 0x8000_0000u64) by (bit_vector);
}

/// The sums of the rows of a row group, by bucket.
pub struct Buckets {
    /// For each bucket, the sum of the prices, and then the sum of the quantities below the number
    /// of rows.
    pub sums: Vec<u64>,
    /// What each row added.
    pub entries: Ghost<Seq<Entry>>,
}

impl Buckets {
    pub open spec fn is_valid(&self) -> bool {
        &&& self.sums@.len() == 2 * BUCKET_COUNT
        &&& self.entries@.len() <= MOST_ROWS
        &&& forall|i: int| 0 <= i < self.entries@.len() ==> (#[trigger] self.entries@[i]).is_small()
        &&& forall|place: int|
            0 <= place < BUCKET_COUNT ==> has_sums_of(self.sums@, place, #[trigger] bucket_sums(self.entries@, place))
    }

    pub fn new() -> (buckets: Buckets)
        ensures
            buckets.is_valid(),
            buckets.entries@ == Seq::<Entry>::empty(),
    {
        Buckets { sums: vec![0u64; 2 * BUCKET_COUNT], entries: Ghost(Seq::empty()) }
    }

    /// Adds a row to the bucket at `place`.
    #[inline(always)]
    pub fn add(&mut self, place: usize, price: u64, amount: u64)
        requires
            old(self).is_valid(),
            place < BUCKET_COUNT,
            price < PRICE_LIMIT,
            amount < AMOUNT_LIMIT,
            old(self).entries@.len() < MOST_ROWS,
        ensures
            final(self).is_valid(),
            final(self).entries@ == old(self).entries@.push(
                Entry { place: place as int, price: price as int, amount: amount as int },
            ),
    {
        let ghost entries = self.entries@;
        let ghost more = entries.push(Entry { place: place as int, price: price as int, amount: amount as int });
        proof {
            bucket_is_bounded(entries, place as int);
            assert(more.drop_last() =~= entries);
            assert(has_sums_of(self.sums@, place as int, bucket_sums(entries, place as int)));
        }
        let price_sum = self.sums[2 * place];
        let packed = self.sums[2 * place + 1];
        self.sums.set(2 * place, price_sum + price);
        self.sums.set(2 * place + 1, packed + amount + ONE_ROW);
        self.entries = Ghost(more);
        proof {
            assert forall|other: int| 0 <= other < BUCKET_COUNT implies has_sums_of(
                self.sums@,
                other,
                #[trigger] bucket_sums(more, other),
            ) by {
                assert(has_sums_of(old(self).sums@, other, bucket_sums(entries, other)));
            }
            assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).is_small() by {
                if i < entries.len() {
                    assert(more[i] == entries[i]);
                }
            }
        }
    }

    /// Adds a row to the bucket at `place`, whose price and amount below one for the row
    /// `record` has.
    #[inline(always)]
    pub fn add_record(&mut self, place: usize, record: uint64x2_t, price: Ghost<int>, amount: Ghost<int>)
        requires
            old(self).is_valid(),
            place < BUCKET_COUNT,
            0 <= price@ < PRICE_LIMIT,
            0 <= amount@ < AMOUNT_LIMIT,
            old(self).entries@.len() < MOST_ROWS,
            u64x2(record)[0] == price@,
            u64x2(record)[1] == amount@ + ONE_ROW,
        ensures
            final(self).is_valid(),
            final(self).entries@ == old(self).entries@.push(
                Entry { place: place as int, price: price@, amount: amount@ },
            ),
    {
        let ghost entries = self.entries@;
        let ghost more = entries.push(Entry { place: place as int, price: price@, amount: amount@ });
        let ghost sums_before = self.sums@;
        proof {
            bucket_is_bounded(entries, place as int);
            assert(more.drop_last() =~= entries);
            assert(has_sums_of(self.sums@, place as int, bucket_sums(entries, place as int)));
        }
        let sums = vld1q_u64(self.sums.as_slice(), 2 * place);
        let larger = vaddq_u64(sums, record);
        proof {
            assert(u64x2(sums)[0] == sums_before[2 * place + 0]);
            assert(u64x2(sums)[1] == sums_before[2 * place + 1]);
            assert(u64x2(larger)[0] == u64x2(sums)[0].wrapping_add(u64x2(record)[0]));
            assert(u64x2(larger)[1] == u64x2(sums)[1].wrapping_add(u64x2(record)[1]));
            assert(u64x2(larger)[0] == sums_before[2 * place] + price@);
            assert(u64x2(larger)[1] == sums_before[2 * place + 1] + amount@ + ONE_ROW);
        }
        vst1q_u64(self.sums.as_mut_slice(), 2 * place, larger);
        self.entries = Ghost(more);
        proof {
            assert(self.sums@[2 * place + 0] == u64x2(larger)[0]);
            assert(self.sums@[2 * place + 1] == u64x2(larger)[1]);
            assert forall|other: int| 0 <= other < BUCKET_COUNT implies has_sums_of(
                self.sums@,
                other,
                #[trigger] bucket_sums(more, other),
            ) by {
                assert(has_sums_of(sums_before, other, bucket_sums(entries, other)));
                if other != place {
                    assert(self.sums@[2 * other] == sums_before[2 * other]);
                    assert(self.sums@[2 * other + 1] == sums_before[2 * other + 1]);
                }
            }
            assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).is_small() by {
                if i < entries.len() {
                    assert(more[i] == entries[i]);
                }
            }
        }
    }

    /// Adds eight rows to their buckets: row `row` of those that `keys` and `amounts` are of
    /// and the seven after it, whose prices are the lanes of `first_prices` and then those of
    /// `second_prices`. The positions of their days are group `group` of eight numbers of 12 bits
    /// in `packed`, which starts at the byte `date_at`.
    #[inline(always)]
    fn add_eight_rows(
        &mut self,
        keys: &[u8],
        packed: &[u8],
        date_at: usize,
        marks: &MarkTable,
        amounts: &[u16],
        row: usize,
        first_prices: uint32x4_t,
        second_prices: uint32x4_t,
        one_row: uint16x8_t,
        pairs: Ghost<Seq<u8>>,
        shorts: Ghost<Seq<u32>>,
        first: Ghost<int>,
        group: Ghost<int>,
    )
        requires
            old(self).is_valid(),
            old(self).entries@.len() + 8 <= MOST_ROWS,
            2 * (row + 8) <= keys.len(),
            row + 8 <= amounts.len(),
            0 <= group@,
            date_at == 12 * group@,
            date_at + 12 <= packed.len(),
            marks.is_valid(),
            0 <= first@ + row,
            first@ + row + 8 <= shorts@.len(),
            forall|j: int| row <= j < row + 8 ==> #[trigger] pair_at(keys@, j) < 2048,
            forall|j: int| row <= j < row + 8 ==> #[trigger] amounts@[j] < AMOUNT_LIMIT,
            pair_at(pairs@, row + 0) == packed_number(packed@, 12, 8 * group@),
            pair_at(pairs@, row + 1) == packed_number(packed@, 12, 8 * group@ + 1),
            pair_at(pairs@, row + 2) == packed_number(packed@, 12, 8 * group@ + 2),
            pair_at(pairs@, row + 3) == packed_number(packed@, 12, 8 * group@ + 3),
            pair_at(pairs@, row + 4) == packed_number(packed@, 12, 8 * group@ + 4),
            pair_at(pairs@, row + 5) == packed_number(packed@, 12, 8 * group@ + 5),
            pair_at(pairs@, row + 6) == packed_number(packed@, 12, 8 * group@ + 6),
            pair_at(pairs@, row + 7) == packed_number(packed@, 12, 8 * group@ + 7),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(first_prices)[lane] == shorts@[first@ + row + lane],
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(second_prices)[lane] == shorts@[first@ + row + 4 + lane],
            forall|at: int| first@ + row <= at < first@ + row + 8 ==> #[trigger] shorts@[at] < PRICE_LIMIT,
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
        ensures
            final(self).is_valid(),
            final(self).entries@ == old(self).entries@ + Seq::new(
                8,
                |j: int| entry_of_row(keys@, pairs@, marks.marks@, amounts@, shorts@, first@, row + j),
            ),
    {
        let ghost pairs = pairs@;
        let ghost shorts = shorts@;
        let ghost first = first@;
        let ghost group = group@;
        let ghost entries_then = self.entries@;
        let row_amounts = RowRecords::load_amounts(amounts, row, one_row);
        let records = RowRecords::from_pairs(first_prices, row_amounts.0);
        let next_records = RowRecords::from_pairs(second_prices, row_amounts.1);
        let four_keys = read_u64(keys, 2 * row);
        let next_keys = read_u64(keys, 2 * row + 8);
        let low = read_u64(packed, date_at);
        let high = read_u64(packed, date_at + 4);
        proof {
            four_pairs_are_read(keys@, row as int, four_keys);
            four_pairs_are_read(keys@, row + 4, next_keys);
            four_twelves_are_read(packed@, group, low);
            last_four_twelves_are_read(packed@, group, high);
            assert(pair_at(keys@, row + 0) < 2048 && pair_at(keys@, row + 1) < 2048);
            assert(pair_at(keys@, row + 2) < 2048 && pair_at(keys@, row + 3) < 2048);
            assert(pair_at(keys@, row + 4) < 2048 && pair_at(keys@, row + 4 + 1) < 2048);
            assert(pair_at(keys@, row + 4 + 2) < 2048 && pair_at(keys@, row + 4 + 3) < 2048);
            assert(four_keys >> 0u64 == four_keys) by (bit_vector);
            assert(next_keys >> 0u64 == next_keys) by (bit_vector);
            assert(low >> 0u64 == low) by (bit_vector);
        }
        let first_place = Self::find_packed_place(four_keys, 0, low, 0, marks);
        let second_place = Self::find_packed_place(four_keys, 16, low, 12, marks);
        let third_place = Self::find_packed_place(four_keys, 32, low, 24, marks);
        let fourth_place = Self::find_packed_place(four_keys, 48, low, 36, marks);
        let next_first_place = Self::find_packed_place(next_keys, 0, high, 16, marks);
        let next_second_place = Self::find_packed_place(next_keys, 16, high, 28, marks);
        let next_third_place = Self::find_packed_place(next_keys, 32, high, 40, marks);
        let next_fourth_place = Self::find_packed_place(next_keys, 48, high, 52, marks);
        proof {
            assert(records.record_at(0) == records.first);
            assert(records.record_at(1) == records.second);
            assert(records.record_at(2) == records.third);
            assert(records.record_at(3) == records.fourth);
            assert(next_records.record_at(0) == next_records.first);
            assert(next_records.record_at(1) == next_records.second);
            assert(next_records.record_at(2) == next_records.third);
            assert(next_records.record_at(3) == next_records.fourth);
            assert(u32x4(first_prices)[0] == shorts[first + row + 0] && u32x4(first_prices)[1] == shorts[first + row + 1]);
            assert(u32x4(first_prices)[2] == shorts[first + row + 2] && u32x4(first_prices)[3] == shorts[first + row + 3]);
            assert(u32x4(second_prices)[0] == shorts[first + row + 4 + 0] && u32x4(second_prices)[1] == shorts[first + row
                + 4 + 1]);
            assert(u32x4(second_prices)[2] == shorts[first + row + 4 + 2] && u32x4(second_prices)[3] == shorts[first + row
                + 4 + 3]);
            assert(u32x4(row_amounts.0)[0] == amounts@[row + 0] + ONE_ROW && u32x4(row_amounts.0)[1] == amounts@[row + 1]
                + ONE_ROW);
            assert(u32x4(row_amounts.0)[2] == amounts@[row + 2] + ONE_ROW && u32x4(row_amounts.0)[3] == amounts@[row + 3]
                + ONE_ROW);
            assert(u32x4(row_amounts.1)[0] == amounts@[row + 4 + 0] + ONE_ROW && u32x4(row_amounts.1)[1] == amounts@[row
                + 4 + 1] + ONE_ROW);
            assert(u32x4(row_amounts.1)[2] == amounts@[row + 4 + 2] + ONE_ROW && u32x4(row_amounts.1)[3] == amounts@[row
                + 4 + 3] + ONE_ROW);
            let made = |j: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, first, row + j);
            assert(made(0).place == first_place);
            assert(made(1).place == second_place);
            assert(made(2).place == third_place);
            assert(made(3).place == fourth_place);
            assert(made(4).place == next_first_place);
            assert(made(5).place == next_second_place);
            assert(made(6).place == next_third_place);
            assert(made(7).place == next_fourth_place);
        }
        self.add_record(first_place, records.first, Ghost(shorts[first + row + 0] as int), Ghost(amounts@[row + 0] as int));
        self.add_record(second_place, records.second, Ghost(shorts[first + row + 1] as int), Ghost(amounts@[row + 1] as int));
        self.add_record(third_place, records.third, Ghost(shorts[first + row + 2] as int), Ghost(amounts@[row + 2] as int));
        self.add_record(fourth_place, records.fourth, Ghost(shorts[first + row + 3] as int), Ghost(amounts@[row + 3] as int));
        self.add_record(
            next_first_place,
            next_records.first,
            Ghost(shorts[first + row + 4] as int),
            Ghost(amounts@[row + 4] as int),
        );
        self.add_record(
            next_second_place,
            next_records.second,
            Ghost(shorts[first + row + 5] as int),
            Ghost(amounts@[row + 5] as int),
        );
        self.add_record(
            next_third_place,
            next_records.third,
            Ghost(shorts[first + row + 6] as int),
            Ghost(amounts@[row + 6] as int),
        );
        self.add_record(
            next_fourth_place,
            next_records.fourth,
            Ghost(shorts[first + row + 7] as int),
            Ghost(amounts@[row + 7] as int),
        );
        proof {
            let made = |j: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, first, row + j);
            assert(self.entries@ =~= entries_then.push(made(0)).push(made(1)).push(made(2)).push(made(3)).push(
                made(4),
            ).push(made(5)).push(made(6)).push(made(7)));
            assert(self.entries@ =~= entries_then + Seq::new(
                8,
                |j: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, first, row + j),
            ));
        }
    }

    /// Adds rows to their buckets, eight at a time, whose prices are decoded here from the bytes of
    /// a part of their page: as many of `count` rows as whole steps can read, the first of which is
    /// row `from` of those that `keys` and `amounts` are of. `carry` has the price of the first
    /// row in every lane, and the numbers of the part lead from it to the prices after it. The
    /// positions of the days of the rows are in `packed`, 12 bits each, from number `used` on, and
    /// `pairs` has them for all rows. Returns how many rows were added, and the price of the row
    /// after them in every lane.
    #[inline(never)]
    pub fn add_decoded_rows(
        &mut self,
        keys: &[u8],
        packed: &[u8],
        used: usize,
        marks: &MarkTable,
        amounts: &[u16],
        from: usize,
        count: usize,
        bytes: &[u8],
        plan: &GatherPlan,
        smallest: uint32x4_t,
        carry: uint32x4_t,
        pairs: Ghost<Seq<u8>>,
        first_number: Ghost<int>,
        differences: Ghost<Seq<int>>,
        exact_smallest: Ghost<int>,
    ) -> (result: Result<(usize, uint32x4_t), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).entries@.len() + count <= MOST_ROWS,
            used % 8 == 0,
            used + count <= u32::MAX,
            12 * (used + count) <= 8 * packed.len(),
            2 * (from + count) <= keys.len(),
            from + count + 4 <= amounts.len(),
            marks.is_valid(),
            plan.is_valid(),
            differences@.len() == count,
            forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
            forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
            forall|k: int|
                0 <= k < count ==> pair_at(pairs@, from + k) == #[trigger] packed_number(packed@, 12, used + k),
            forall|k: int|
                0 <= k < count ==> differences@[k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    k,
                ),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(carry)[lane] == short_after(first_number@, differences@, 0),
            short_after(first_number@, differences@, 0) < PRICE_LIMIT,
        ensures
            result matches Ok((added, next)) ==> {
                &&& final(self).is_valid()
                &&& added <= count
                &&& added % 8 == 0
                &&& added * plan.width <= 8 * bytes.len()
                &&& forall|j: int|
                    0 <= j <= added ==> #[trigger] short_after(first_number@, differences@, j as nat) < PRICE_LIMIT
                &&& forall|lane: int|
                    0 <= lane < 4 ==> #[trigger] u32x4(next)[lane] == short_after(
                        first_number@,
                        differences@,
                        added as nat,
                    )
                &&& final(self).entries@ == old(self).entries@ + Seq::new(
                    added as nat,
                    |k: int|
                        entry_of_row(
                            keys@,
                            pairs@,
                            marks.marks@,
                            amounts@,
                            shorts_from(first_number@, differences@),
                            0 - from,
                            from + k,
                        ),
                )
            },
    {
        let ghost before_entries = self.entries@;
        let ghost pairs = pairs@;
        let ghost shorts = shorts_from(first_number@, differences@);
        let one_row = vdupq_n_u16(0x8000);
        proof {
            assert(self.entries@ =~= before_entries + Seq::new(
                0 as nat,
                |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, 0 - from, from + k),
            ));
            assert(0 * plan.width == 0) by (nonlinear_arith);
        }
        if count < 8 || bytes.len() < plan.trailing_first_start + 16 {
            return Ok((0, carry));
        }
        let last_at = bytes.len() - plan.trailing_first_start - 16;
        let zero = vdupq_n_u32(0);
        let width = plan.width as usize;
        let mask = plan.mask;
        let trailing_first_start = plan.trailing_first_start;
        let trailing_second_start = plan.trailing_second_start;
        let trailing_first_places = plan.trailing_first_places;
        let trailing_first_shifts = plan.trailing_first_shifts;
        let trailing_second_places = plan.trailing_second_places;
        let trailing_second_shifts = plan.trailing_second_shifts;
        let date_start = used / 8 * 12;
        proof {
            assert(0nat * plan.width == 8 * 0) by (nonlinear_arith);
            assert forall|step_k: int| 0 <= step_k < 8 implies differences@[0 + step_k] == #[trigger] part_difference(
                bytes@,
                plan.width as nat,
                exact_smallest@,
                0nat + 0nat + step_k,
            ) by {
                assert(differences@[step_k] == part_difference(bytes@, plan.width as nat, exact_smallest@, step_k));
            }
        }
        let first_step = PriceSums::decode_step(
            bytes,
            0,
            plan,
            0,
            plan.first_places,
            plan.first_shifts,
            plan.second_start,
            plan.second_places,
            plan.second_shifts,
            mask,
            smallest,
            carry,
            zero,
            Ghost(0nat),
            Ghost(0nat),
            first_number,
            differences,
            Ghost(0int),
            exact_smallest,
        );
        let first_larger = vmaxq_u32(first_step.0, first_step.1);
        let first_most = vmaxvq_u32(first_larger);
        if first_most >= 0x100_0000 {
            return Err(create_error("a price is larger than this function adds up"));
        }
        let first_prices = vextq_u32::<3>(carry, first_step.0);
        let second_prices = vextq_u32::<3>(first_step.0, first_step.1);
        let mut behind = vdupq_laneq_u32::<2>(first_step.1);
        proof {
            assert(u32x4(first_larger)[0] >= u32x4(first_step.0)[0] && u32x4(first_larger)[0] >= u32x4(first_step.1)[0]);
            assert(u32x4(first_larger)[1] >= u32x4(first_step.0)[1] && u32x4(first_larger)[1] >= u32x4(first_step.1)[1]);
            assert(u32x4(first_larger)[2] >= u32x4(first_step.0)[2] && u32x4(first_larger)[2] >= u32x4(first_step.1)[2]);
            assert(u32x4(first_larger)[3] >= u32x4(first_step.0)[3] && u32x4(first_larger)[3] >= u32x4(first_step.1)[3]);
            assert(u32x4(first_step.0)[0] == short_after(first_number@, differences@, (0 + 1 + 0) as nat));
            assert(u32x4(first_step.0)[1] == short_after(first_number@, differences@, (0 + 1 + 1) as nat));
            assert(u32x4(first_step.0)[2] == short_after(first_number@, differences@, (0 + 1 + 2) as nat));
            assert(u32x4(first_step.0)[3] == short_after(first_number@, differences@, (0 + 1 + 3) as nat));
            assert(u32x4(first_step.1)[0] == short_after(first_number@, differences@, (0 + 5 + 0) as nat));
            assert(u32x4(first_step.1)[1] == short_after(first_number@, differences@, (0 + 5 + 1) as nat));
            assert(u32x4(first_step.1)[2] == short_after(first_number@, differences@, (0 + 5 + 2) as nat));
            assert(u32x4(first_step.1)[3] == short_after(first_number@, differences@, (0 + 5 + 3) as nat));
            assert(u32x4(carry)[3] == short_after(first_number@, differences@, 0nat));
            assert(short_after(first_number@, differences@, 0nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 1nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 2nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 3nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 4nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 5nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 6nat) < PRICE_LIMIT);
            assert(short_after(first_number@, differences@, 7nat) < PRICE_LIMIT);
            assert(u32x4(first_prices)[0] == shorts[0]);
            assert(u32x4(first_prices)[1] == shorts[1]);
            assert(u32x4(first_prices)[2] == shorts[2]);
            assert(u32x4(first_prices)[3] == shorts[3]);
            assert(u32x4(second_prices)[0] == shorts[4]);
            assert(u32x4(second_prices)[1] == shorts[5]);
            assert(u32x4(second_prices)[2] == shorts[6]);
            assert(u32x4(second_prices)[3] == shorts[7]);
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(behind)[lane] == short_after(
                first_number@,
                differences@,
                7nat,
            ) by {
                assert(u32x4(behind)[lane] == u32x4(first_step.1)[2]);
            }
            let group = (used / 8) as int;
            assert(used == 8 * group && date_start == 12 * group);
            assert(pair_at(pairs, from + 0) == packed_number(packed@, 12, used + 0));
            assert(pair_at(pairs, from + 1) == packed_number(packed@, 12, used + 1));
            assert(pair_at(pairs, from + 2) == packed_number(packed@, 12, used + 2));
            assert(pair_at(pairs, from + 3) == packed_number(packed@, 12, used + 3));
            assert(pair_at(pairs, from + 4) == packed_number(packed@, 12, used + 4));
            assert(pair_at(pairs, from + 5) == packed_number(packed@, 12, used + 5));
            assert(pair_at(pairs, from + 6) == packed_number(packed@, 12, used + 6));
            assert(pair_at(pairs, from + 7) == packed_number(packed@, 12, used + 7));
            assert forall|at: int| 0 - from + from <= at < 0 - from + from + 8 implies #[trigger] shorts[at]
                < PRICE_LIMIT by {
                assert(shorts[at] == short_after(first_number@, differences@, at as nat));
            }
        }
        self.add_eight_rows(
            keys,
            packed,
            date_start,
            marks,
            amounts,
            from,
            first_prices,
            second_prices,
            one_row,
            Ghost(pairs),
            Ghost(shorts),
            Ghost(0 - from),
            Ghost((used / 8) as int),
        );
        let mut k: usize = 8;
        let mut at: usize = width;
        let mut date_at: usize = date_start + 12;
        proof {
            assert(self.entries@ =~= before_entries + Seq::new(
                8 as nat,
                |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, 0 - from, from + k),
            ));
            assert(8 * width == 8 * width);
            assert forall|j: int| 0 <= j < 8 implies #[trigger] short_after(first_number@, differences@, j as nat)
                < PRICE_LIMIT by {
                if j == 0 {
                } else if j == 1 {
                } else if j == 2 {
                } else if j == 3 {
                } else if j == 4 {
                } else if j == 5 {
                } else if j == 6 {
                } else {
                    assert(j == 7);
                }
            }
        }
        while count - k >= 8 && at <= last_at
            invariant
                k % 8 == 0,
                8 <= k <= count,
                k * width == 8 * at,
                at <= 4 * k,
                at <= last_at + width,
                8 * date_at == 12 * (used + k),
                (used + k) % 8 == 0,
                self.is_valid(),
                before_entries.len() + count <= MOST_ROWS,
                used + count <= u32::MAX,
                12 * (used + count) <= 8 * packed.len(),
                2 * (from + count) <= keys.len(),
                from + count + 4 <= amounts.len(),
                marks.is_valid(),
                plan.is_valid(),
                width == plan.width,
                mask == plan.mask,
                trailing_first_start == plan.trailing_first_start,
                trailing_second_start == plan.trailing_second_start,
                trailing_first_places == plan.trailing_first_places,
                trailing_first_shifts == plan.trailing_first_shifts,
                trailing_second_places == plan.trailing_second_places,
                trailing_second_shifts == plan.trailing_second_shifts,
                last_at + plan.trailing_first_start + 16 == bytes.len(),
                differences@.len() == count,
                shorts == shorts_from(first_number@, differences@),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(zero)[lane] == 0,
                forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int|
                    0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] packed_number(packed@, 12, used + k),
                forall|k: int|
                    0 <= k < count ==> differences@[k] == #[trigger] part_difference(
                        bytes@,
                        plan.width as nat,
                        exact_smallest@,
                        k,
                    ),
                forall|lane: int|
                    0 <= lane < 4 ==> #[trigger] u32x4(behind)[lane] == short_after(
                        first_number@,
                        differences@,
                        (k - 1) as nat,
                    ),
                forall|j: int| 0 <= j < k ==> #[trigger] short_after(first_number@, differences@, j as nat) < PRICE_LIMIT,
                self.entries@ == before_entries + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, 0 - from, from + k),
                ),
            decreases count - k,
        {
            prefetch(bytes, at + PREFETCH_AHEAD);
            proof {
                assert(8 * width <= 8 * at && (k - 8) * width == 8 * (at - width)) by (nonlinear_arith)
                    requires
                        k * width == 8 * at,
                        k >= 8,
                ;
                assert forall|step_k: int| 0 <= step_k < 8 implies differences@[k - 1 + step_k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    (k - 8) as nat + 7nat + step_k,
                ) by {
                    assert(differences@[k - 1 + step_k] == part_difference(
                        bytes@,
                        plan.width as nat,
                        exact_smallest@,
                        k - 1 + step_k,
                    ));
                }
            }
            let step = PriceSums::decode_step(
                bytes,
                at - width,
                plan,
                trailing_first_start,
                trailing_first_places,
                trailing_first_shifts,
                trailing_second_start,
                trailing_second_places,
                trailing_second_shifts,
                mask,
                smallest,
                behind,
                zero,
                Ghost((k - 8) as nat),
                Ghost(7nat),
                first_number,
                differences,
                Ghost(k - 1),
                exact_smallest,
            );
            let larger = vmaxq_u32(step.0, step.1);
            let most = vmaxvq_u32(larger);
            if most >= 0x100_0000 {
                return Err(create_error("a price is larger than this function adds up"));
            }
            proof {
                assert(u32x4(larger)[0] >= u32x4(step.0)[0] && u32x4(larger)[0] >= u32x4(step.1)[0]);
                assert(u32x4(larger)[1] >= u32x4(step.0)[1] && u32x4(larger)[1] >= u32x4(step.1)[1]);
                assert(u32x4(larger)[2] >= u32x4(step.0)[2] && u32x4(larger)[2] >= u32x4(step.1)[2]);
                assert(u32x4(larger)[3] >= u32x4(step.0)[3] && u32x4(larger)[3] >= u32x4(step.1)[3]);
                assert(u32x4(step.0)[0] == short_after(first_number@, differences@, (k - 1 + 1 + 0) as nat));
                assert(u32x4(step.0)[1] == short_after(first_number@, differences@, (k - 1 + 1 + 1) as nat));
                assert(u32x4(step.0)[2] == short_after(first_number@, differences@, (k - 1 + 1 + 2) as nat));
                assert(u32x4(step.0)[3] == short_after(first_number@, differences@, (k - 1 + 1 + 3) as nat));
                assert(u32x4(step.1)[0] == short_after(first_number@, differences@, (k - 1 + 5 + 0) as nat));
                assert(u32x4(step.1)[1] == short_after(first_number@, differences@, (k - 1 + 5 + 1) as nat));
                assert(u32x4(step.1)[2] == short_after(first_number@, differences@, (k - 1 + 5 + 2) as nat));
                assert(u32x4(step.1)[3] == short_after(first_number@, differences@, (k - 1 + 5 + 3) as nat));
                assert(short_after(first_number@, differences@, (k + 0) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 1) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 2) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 3) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 4) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 5) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 6) as nat) < PRICE_LIMIT);
                assert(short_after(first_number@, differences@, (k + 7) as nat) < PRICE_LIMIT);
                assert(u32x4(step.0)[0] == shorts[k + 0]);
                assert(u32x4(step.0)[1] == shorts[k + 1]);
                assert(u32x4(step.0)[2] == shorts[k + 2]);
                assert(u32x4(step.0)[3] == shorts[k + 3]);
                assert(u32x4(step.1)[0] == shorts[k + 4]);
                assert(u32x4(step.1)[1] == shorts[k + 5]);
                assert(u32x4(step.1)[2] == shorts[k + 6]);
                assert(u32x4(step.1)[3] == shorts[k + 7]);
                let group = (used + k) / 8;
                assert(used + k == 8 * group && date_at == 12 * group);
                assert(pair_at(pairs, from + (k + 0)) == packed_number(packed@, 12, used + (k + 0)));
                assert(pair_at(pairs, from + (k + 1)) == packed_number(packed@, 12, used + (k + 1)));
                assert(pair_at(pairs, from + (k + 2)) == packed_number(packed@, 12, used + (k + 2)));
                assert(pair_at(pairs, from + (k + 3)) == packed_number(packed@, 12, used + (k + 3)));
                assert(pair_at(pairs, from + (k + 4)) == packed_number(packed@, 12, used + (k + 4)));
                assert(pair_at(pairs, from + (k + 5)) == packed_number(packed@, 12, used + (k + 5)));
                assert(pair_at(pairs, from + (k + 6)) == packed_number(packed@, 12, used + (k + 6)));
                assert(pair_at(pairs, from + (k + 7)) == packed_number(packed@, 12, used + (k + 7)));
                assert forall|at: int| 0 - from + (from + k) <= at < 0 - from + (from + k) + 8 implies #[trigger] shorts[at]
                    < PRICE_LIMIT by {
                    assert(shorts[at] == short_after(first_number@, differences@, at as nat));
                    if at == k {
                    } else if at == k + 1 {
                    } else if at == k + 2 {
                    } else if at == k + 3 {
                    } else if at == k + 4 {
                    } else if at == k + 5 {
                    } else if at == k + 6 {
                    } else {
                        assert(at == k + 7);
                    }
                }
            }
            let ghost entries_then = self.entries@;
            self.add_eight_rows(
                keys,
                packed,
                date_at,
                marks,
                amounts,
                from + k,
                step.0,
                step.1,
                one_row,
                Ghost(pairs),
                Ghost(shorts),
                Ghost(0 - from),
                Ghost(((used + k) / 8) as int),
            );
            proof {
                assert(self.entries@ =~= before_entries + Seq::new(
                    (k + 8) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, shorts, 0 - from, from + k),
                ));
                assert forall|j: int| 0 <= j < k + 8 implies #[trigger] short_after(first_number@, differences@, j as nat)
                    < PRICE_LIMIT by {
                    if j < k {
                    } else if j == k {
                    } else if j == k + 1 {
                    } else if j == k + 2 {
                    } else if j == k + 3 {
                    } else if j == k + 4 {
                    } else if j == k + 5 {
                    } else if j == k + 6 {
                    } else {
                        assert(j == k + 7);
                    }
                }
                assert((k + 8) * width == 8 * (at + width)) by (nonlinear_arith)
                    requires
                        k * width == 8 * at,
                ;
            }
            behind = step.2;
            k = k + 8;
            at = at + width;
            date_at = date_at + 12;
        }
        proof {
            assert(8 * width <= 8 * at && (k - 8) * width == 8 * (at - width)) by (nonlinear_arith)
                requires
                    k * width == 8 * at,
                    k >= 8,
            ;
            assert(differences@[k - 1] == part_difference(bytes@, plan.width as nat, exact_smallest@, k - 1));
        }
        let next = PriceSums::decode_one(
            bytes,
            at - width,
            plan,
            trailing_first_start,
            trailing_first_places,
            trailing_first_shifts,
            mask,
            smallest,
            behind,
            Ghost((k - 8) as nat),
            Ghost(7nat),
            first_number,
            differences,
            Ghost(k - 1),
            exact_smallest,
        );
        let next_most = vmaxvq_u32(next);
        if next_most >= 0x100_0000 {
            return Err(create_error("a price is larger than this function adds up"));
        }
        proof {
            assert(u32x4(next)[0] == short_after(first_number@, differences@, (k - 1 + 1) as nat));
            assert forall|j: int| 0 <= j <= k implies #[trigger] short_after(first_number@, differences@, j as nat)
                < PRICE_LIMIT by {
                if j < k {
                } else {
                    assert(j == k);
                }
            }
        }
        Ok((k, next))
    }

    /// Adds `count` rows to their buckets, the first of which is row `from` of those that `keys` and
    /// `amounts` are of. `keys` has two bytes for each row: where its bucket is unless the day of the
    /// row has a mark. `positions` has two bytes for each of the `count` rows, the position of its
    /// day in the dictionary, as `pairs` has them for all rows. The prices of the rows are in `prices`
    /// from `price_start` on.
    pub fn add_rows(
        &mut self,
        keys: &[u8],
        positions: &[u8],
        marks: &MarkTable,
        amounts: &[u16],
        prices: &[u32],
        price_start: usize,
        from: usize,
        count: usize,
        pairs: Ghost<Seq<u8>>,
    )
        requires
            old(self).is_valid(),
            old(self).entries@.len() + count <= MOST_ROWS,
            2 * (from + count) <= keys.len(),
            2 * count <= positions.len(),
            from + count + 4 <= amounts.len(),
            price_start + count <= prices.len(),
            marks.is_valid(),
            forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
            forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
            forall|k: int| 0 <= k < count ==> #[trigger] pair_at(positions@, k) < 4096,
            forall|k: int| 0 <= k < count ==> pair_at(pairs@, from + k) == #[trigger] pair_at(positions@, k),
            forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
        ensures
            final(self).is_valid(),
            final(self).entries@ == old(self).entries@ + Seq::new(
                count as nat,
                |k: int| entry_of_row(keys@, pairs@, marks.marks@, amounts@, prices@, price_start - from, from + k),
            ),
    {
        let ghost before = self.entries@;
        let ghost pairs = pairs@;
        let one_row = vdupq_n_u16(0x8000);
        proof {
            assert(self.entries@ =~= before + Seq::new(
                    0 as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
        }
        let mut k: usize = 0;
        while count - k >= 8
            invariant
                k <= count,
                self.is_valid(),
                before.len() + count <= MOST_ROWS,
                2 * (from + count) <= keys.len(),
                2 * count <= positions.len(),
                from + count + 4 <= amounts.len(),
                price_start + count <= prices.len(),
                marks.is_valid(),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int| 0 <= k < count ==> #[trigger] pair_at(positions@, k) < 4096,
                forall|k: int| 0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] pair_at(positions@, k),
                forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                self.entries@ == before + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ),
            decreases count - k,
        {
            let records = RowRecords::load(prices, price_start + k, amounts, from + k, one_row);
            let next_records = RowRecords::load(prices, price_start + k + 4, amounts, from + k + 4, one_row);
            let four_keys = read_u64(keys, 2 * (from + k));
            let four_positions = read_u64(positions, 2 * k);
            let next_keys = read_u64(keys, 2 * (from + k) + 8);
            let next_positions = read_u64(positions, 2 * k + 8);
            proof {
                four_pairs_are_read(keys@, from + k, four_keys);
                four_pairs_are_read(positions@, k as int, four_positions);
                four_pairs_are_read(keys@, from + k + 4, next_keys);
                four_pairs_are_read(positions@, k + 4, next_positions);
                assert(pair_at(keys@, from + k + 0) < 2048 && pair_at(positions@, k + 0) < 4096 && pair_at(pairs, from + k + 0)
                    == pair_at(positions@, k + 0));
                assert(pair_at(keys@, from + k + 1) < 2048 && pair_at(positions@, k + 1) < 4096 && pair_at(pairs, from + k + 1)
                    == pair_at(positions@, k + 1));
                assert(pair_at(keys@, from + k + 2) < 2048 && pair_at(positions@, k + 2) < 4096 && pair_at(pairs, from + k + 2)
                    == pair_at(positions@, k + 2));
                assert(pair_at(keys@, from + k + 3) < 2048 && pair_at(positions@, k + 3) < 4096 && pair_at(pairs, from + k + 3)
                    == pair_at(positions@, k + 3));
                assert(pair_at(keys@, from + k + 4) < 2048 && pair_at(positions@, k + 4) < 4096 && pair_at(pairs, from + k + 4)
                    == pair_at(positions@, k + 4));
                assert(pair_at(keys@, from + k + 5) < 2048 && pair_at(positions@, k + 5) < 4096 && pair_at(pairs, from + k + 5)
                    == pair_at(positions@, k + 5));
                assert(pair_at(keys@, from + k + 6) < 2048 && pair_at(positions@, k + 6) < 4096 && pair_at(pairs, from + k + 6)
                    == pair_at(positions@, k + 6));
                assert(pair_at(keys@, from + k + 7) < 2048 && pair_at(positions@, k + 7) < 4096 && pair_at(pairs, from + k + 7)
                    == pair_at(positions@, k + 7));
                assert(four_keys >> 0u64 == four_keys) by (bit_vector);
                assert(four_positions >> 0u64 == four_positions) by (bit_vector);
                assert(next_keys >> 0u64 == next_keys) by (bit_vector);
                assert(next_positions >> 0u64 == next_positions) by (bit_vector);
            }
            let first_place = Self::find_place(four_keys, four_positions, 0, marks);
            let second_place = Self::find_place(four_keys, four_positions, 16, marks);
            let third_place = Self::find_place(four_keys, four_positions, 32, marks);
            let fourth_place = Self::find_place(four_keys, four_positions, 48, marks);
            let next_first_place = Self::find_place(next_keys, next_positions, 0, marks);
            let next_second_place = Self::find_place(next_keys, next_positions, 16, marks);
            let next_third_place = Self::find_place(next_keys, next_positions, 32, marks);
            let next_fourth_place = Self::find_place(next_keys, next_positions, 48, marks);
            proof {
                assert(prices@[price_start + k + 0] < PRICE_LIMIT);
                assert(prices@[price_start + k + 1] < PRICE_LIMIT);
                assert(prices@[price_start + k + 2] < PRICE_LIMIT);
                assert(prices@[price_start + k + 3] < PRICE_LIMIT);
                assert(prices@[price_start + k + 4] < PRICE_LIMIT);
                assert(prices@[price_start + k + 5] < PRICE_LIMIT);
                assert(prices@[price_start + k + 6] < PRICE_LIMIT);
                assert(prices@[price_start + k + 7] < PRICE_LIMIT);
                assert(records.record_at(0) == records.first);
                assert(records.record_at(1) == records.second);
                assert(records.record_at(2) == records.third);
                assert(records.record_at(3) == records.fourth);
                assert(next_records.record_at(0) == next_records.first);
                assert(next_records.record_at(1) == next_records.second);
                assert(next_records.record_at(2) == next_records.third);
                assert(next_records.record_at(3) == next_records.fourth);
            }
            let ghost entries_then = self.entries@;
            proof {
                let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                assert(made(k + 0).place == first_place);
                assert(made(k + 1).place == second_place);
                assert(made(k + 2).place == third_place);
                assert(made(k + 3).place == fourth_place);
                assert(made(k + 4).place == next_first_place);
                assert(made(k + 5).place == next_second_place);
                assert(made(k + 6).place == next_third_place);
                assert(made(k + 7).place == next_fourth_place);
            }
            self.add_record(
                first_place,
                records.first,
                Ghost(prices@[price_start + k + 0] as int),
                Ghost(amounts@[from + k + 0] as int),
            );
            self.add_record(
                second_place,
                records.second,
                Ghost(prices@[price_start + k + 1] as int),
                Ghost(amounts@[from + k + 1] as int),
            );
            self.add_record(
                third_place,
                records.third,
                Ghost(prices@[price_start + k + 2] as int),
                Ghost(amounts@[from + k + 2] as int),
            );
            self.add_record(
                fourth_place,
                records.fourth,
                Ghost(prices@[price_start + k + 3] as int),
                Ghost(amounts@[from + k + 3] as int),
            );
            self.add_record(
                next_first_place,
                next_records.first,
                Ghost(prices@[price_start + k + 4] as int),
                Ghost(amounts@[from + k + 4] as int),
            );
            self.add_record(
                next_second_place,
                next_records.second,
                Ghost(prices@[price_start + k + 5] as int),
                Ghost(amounts@[from + k + 5] as int),
            );
            self.add_record(
                next_third_place,
                next_records.third,
                Ghost(prices@[price_start + k + 6] as int),
                Ghost(amounts@[from + k + 6] as int),
            );
            self.add_record(
                next_fourth_place,
                next_records.fourth,
                Ghost(prices@[price_start + k + 7] as int),
                Ghost(amounts@[from + k + 7] as int),
            );
            proof {
                let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                assert(self.entries@ =~= entries_then.push(made(k + 0)).push(made(k + 1)).push(made(k + 2)).push(made(k + 3)).push(made(k + 4)).push(made(k + 5)).push(made(k + 6)).push(made(k + 7)));
                assert(self.entries@ =~= before + Seq::new(
                    (k + 8) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
            }
            k = k + 8;
        }
        while count - k >= 4
            invariant
                k <= count,
                self.is_valid(),
                before.len() + count <= MOST_ROWS,
                2 * (from + count) <= keys.len(),
                2 * count <= positions.len(),
                from + count + 4 <= amounts.len(),
                price_start + count <= prices.len(),
                marks.is_valid(),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int| 0 <= k < count ==> #[trigger] pair_at(positions@, k) < 4096,
                forall|k: int| 0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] pair_at(positions@, k),
                forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                self.entries@ == before + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ),
            decreases count - k,
        {
            let records = RowRecords::load(prices, price_start + k, amounts, from + k, one_row);
            let four_keys = read_u64(keys, 2 * (from + k));
            let four_positions = read_u64(positions, 2 * k);
            proof {
                four_pairs_are_read(keys@, from + k, four_keys);
                four_pairs_are_read(positions@, k as int, four_positions);
                assert(pair_at(keys@, from + k + 0) < 2048 && pair_at(positions@, k + 0) < 4096 && pair_at(pairs, from + k + 0)
                    == pair_at(positions@, k + 0));
                assert(pair_at(keys@, from + k + 1) < 2048 && pair_at(positions@, k + 1) < 4096 && pair_at(pairs, from + k + 1)
                    == pair_at(positions@, k + 1));
                assert(pair_at(keys@, from + k + 2) < 2048 && pair_at(positions@, k + 2) < 4096 && pair_at(pairs, from + k + 2)
                    == pair_at(positions@, k + 2));
                assert(pair_at(keys@, from + k + 3) < 2048 && pair_at(positions@, k + 3) < 4096 && pair_at(pairs, from + k + 3)
                    == pair_at(positions@, k + 3));
                assert(four_keys >> 0u64 == four_keys) by (bit_vector);
                assert(four_positions >> 0u64 == four_positions) by (bit_vector);
            }
            let first_place = Self::find_place(four_keys, four_positions, 0, marks);
            let second_place = Self::find_place(four_keys, four_positions, 16, marks);
            let third_place = Self::find_place(four_keys, four_positions, 32, marks);
            let fourth_place = Self::find_place(four_keys, four_positions, 48, marks);
            proof {
                assert(prices@[price_start + k + 0] < PRICE_LIMIT);
                assert(prices@[price_start + k + 1] < PRICE_LIMIT);
                assert(prices@[price_start + k + 2] < PRICE_LIMIT);
                assert(prices@[price_start + k + 3] < PRICE_LIMIT);
                assert(records.record_at(0) == records.first);
                assert(records.record_at(1) == records.second);
                assert(records.record_at(2) == records.third);
                assert(records.record_at(3) == records.fourth);
            }
            let ghost entries_then = self.entries@;
            proof {
                let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                assert(made(k + 0).place == first_place);
                assert(made(k + 1).place == second_place);
                assert(made(k + 2).place == third_place);
                assert(made(k + 3).place == fourth_place);
            }
            self.add_record(
                first_place,
                records.first,
                Ghost(prices@[price_start + k + 0] as int),
                Ghost(amounts@[from + k + 0] as int),
            );
            self.add_record(
                second_place,
                records.second,
                Ghost(prices@[price_start + k + 1] as int),
                Ghost(amounts@[from + k + 1] as int),
            );
            self.add_record(
                third_place,
                records.third,
                Ghost(prices@[price_start + k + 2] as int),
                Ghost(amounts@[from + k + 2] as int),
            );
            self.add_record(
                fourth_place,
                records.fourth,
                Ghost(prices@[price_start + k + 3] as int),
                Ghost(amounts@[from + k + 3] as int),
            );
            proof {
                let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                assert(self.entries@ =~= entries_then.push(made(k + 0)).push(made(k + 1)).push(made(k + 2)).push(made(k + 3)));
                assert(self.entries@ =~= before + Seq::new(
                    (k + 4) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
            }
            k = k + 4;
        }
        while k < count
            invariant
                k <= count,
                self.is_valid(),
                before.len() + count <= MOST_ROWS,
                2 * (from + count) <= keys.len(),
                2 * count <= positions.len(),
                from + count + 4 <= amounts.len(),
                price_start + count <= prices.len(),
                marks.is_valid(),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int| 0 <= k < count ==> #[trigger] pair_at(positions@, k) < 4096,
                forall|k: int| 0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] pair_at(positions@, k),
                forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                self.entries@ == before + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ),
            decreases count - k,
        {
            proof {
                assert(pair_at(keys@, from + k) < 2048 && pair_at(positions@, k as int) < 4096 && pair_at(pairs, from + k)
                    == pair_at(positions@, k as int));
                assert(prices@[price_start + k] < PRICE_LIMIT);
            }
            let key = keys[2 * (from + k)] as usize + 256 * (keys[2 * (from + k) + 1] as usize);
            let position = positions[2 * k] as usize + 256 * (positions[2 * k + 1] as usize);
            let mark = marks.marks[position] as usize;
            let place = if mark == 0 {
                key
            } else {
                mark
            };
            self.add(place, prices[price_start + k] as u64, amounts[from + k] as u64);
            proof {
                assert(self.entries@ =~= before + Seq::new(
                    (k + 1) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
            }
            k = k + 1;
        }
    }

    /// Adds `count` rows to their buckets, the first of which is row `from` of those that `keys` and
    /// `amounts` are of. The positions of their days in the dictionary are in `packed`, 12 bits each,
    /// from number `used` on, and `pairs` has them for all rows. The prices of the rows are in
    /// `prices` from `price_start` on.
    pub fn add_packed_rows(
        &mut self,
        keys: &[u8],
        packed: &[u8],
        used: usize,
        marks: &MarkTable,
        amounts: &[u16],
        prices: &[u32],
        price_start: usize,
        from: usize,
        count: usize,
        pairs: Ghost<Seq<u8>>,
    )
        requires
            old(self).is_valid(),
            old(self).entries@.len() + count <= MOST_ROWS,
            used + count <= u32::MAX,
            12 * (used + count) <= 8 * packed.len(),
            2 * (from + count) <= keys.len(),
            from + count + 4 <= amounts.len(),
            price_start + count <= prices.len(),
            marks.is_valid(),
            forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
            forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
            forall|k: int|
                0 <= k < count ==> pair_at(pairs@, from + k) == #[trigger] packed_number(packed@, 12, used + k),
            forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
        ensures
            final(self).is_valid(),
            final(self).entries@ == old(self).entries@ + Seq::new(
                count as nat,
                |k: int| entry_of_row(keys@, pairs@, marks.marks@, amounts@, prices@, price_start - from, from + k),
            ),
    {
        let ghost before = self.entries@;
        let ghost pairs = pairs@;
        let one_row = vdupq_n_u16(0x8000);
        proof {
            assert(self.entries@ =~= before + Seq::new(
                    0 as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
        }
        let mut k: usize = 0;
        while k < count && (used + k) % 8 != 0
            invariant
                k <= count,
                self.is_valid(),
                before.len() + count <= MOST_ROWS,
                used + count <= u32::MAX,
                12 * (used + count) <= 8 * packed.len(),
                2 * (from + count) <= keys.len(),
                from + count + 4 <= amounts.len(),
                price_start + count <= prices.len(),
                marks.is_valid(),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int|
                    0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] packed_number(packed@, 12, used + k),
                forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                self.entries@ == before + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ),
            decreases count - k,
        {
            let number = used + k;
            let half = number / 2;
            let is_odd = number % 2 == 1;
            let place = 3 * half + number % 2;
            proof {
                assert(pair_at(keys@, from + k) < 2048 && pair_at(pairs, from + (k + 0)) == packed_number(
                    packed@,
                    12,
                    used + (k + 0),
                ));
                assert(prices@[price_start + k] < PRICE_LIMIT);
                twelve_bits_are_in_two_bytes(packed@, half as int, is_odd);
            }
            let two_bytes = packed[place] as usize + 256 * (packed[place + 1] as usize);
            let position = if is_odd {
                two_bytes / 16 % 4096
            } else {
                two_bytes % 4096
            };
            let key = keys[2 * (from + k)] as usize + 256 * (keys[2 * (from + k) + 1] as usize);
            let mark = marks.marks[position] as usize;
            let place = if mark == 0 {
                key
            } else {
                mark
            };
            self.add(place, prices[price_start + k] as u64, amounts[from + k] as u64);
            proof {
                assert(self.entries@ =~= before + Seq::new(
                    (k + 1) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
            }
            k = k + 1;
        }
        if count - k >= 8 {
            let mut at: usize = (used + k) / 8 * 12;
            while count - k >= 8
                invariant
                    (used + k) % 8 == 0,
                    8 * at == 12 * (used + k),
                    k <= count,
                    self.is_valid(),
                    before.len() + count <= MOST_ROWS,
                    used + count <= u32::MAX,
                    12 * (used + count) <= 8 * packed.len(),
                    2 * (from + count) <= keys.len(),
                    from + count + 4 <= amounts.len(),
                    price_start + count <= prices.len(),
                    marks.is_valid(),
                    forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                    forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                    forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                    forall|k: int|
                        0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] packed_number(packed@, 12, used + k),
                    forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                    self.entries@ == before + Seq::new(
                        k as nat,
                        |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                    ),
                decreases count - k,
            {
                prefetch(packed, at + 1024);
                let records = RowRecords::load(prices, price_start + k, amounts, from + k, one_row);
                let next_records = RowRecords::load(prices, price_start + k + 4, amounts, from + k + 4, one_row);
                let four_keys = read_u64(keys, 2 * (from + k));
                let next_keys = read_u64(keys, 2 * (from + k) + 8);
                let low = read_u64(packed, at);
                let high = read_u64(packed, at + 4);
                proof {
                    let group = (used + k) / 8;
                    assert(used + k == 8 * group && at == 12 * group);
                    four_pairs_are_read(keys@, from + k, four_keys);
                    four_pairs_are_read(keys@, from + k + 4, next_keys);
                    four_twelves_are_read(packed@, group as int, low);
                    last_four_twelves_are_read(packed@, group as int, high);
                    assert(pair_at(keys@, from + k + 0) < 2048 && pair_at(pairs, from + (k + 0)) == packed_number(
                        packed@,
                        12,
                        used + (k + 0),
                    ));
                    assert(pair_at(keys@, from + k + 1) < 2048 && pair_at(pairs, from + (k + 1)) == packed_number(
                        packed@,
                        12,
                        used + (k + 1),
                    ));
                    assert(pair_at(keys@, from + k + 2) < 2048 && pair_at(pairs, from + (k + 2)) == packed_number(
                        packed@,
                        12,
                        used + (k + 2),
                    ));
                    assert(pair_at(keys@, from + k + 3) < 2048 && pair_at(pairs, from + (k + 3)) == packed_number(
                        packed@,
                        12,
                        used + (k + 3),
                    ));
                    assert(pair_at(keys@, from + k + 4) < 2048 && pair_at(pairs, from + (k + 4)) == packed_number(
                        packed@,
                        12,
                        used + (k + 4),
                    ));
                    assert(pair_at(keys@, from + k + 5) < 2048 && pair_at(pairs, from + (k + 5)) == packed_number(
                        packed@,
                        12,
                        used + (k + 5),
                    ));
                    assert(pair_at(keys@, from + k + 6) < 2048 && pair_at(pairs, from + (k + 6)) == packed_number(
                        packed@,
                        12,
                        used + (k + 6),
                    ));
                    assert(pair_at(keys@, from + k + 7) < 2048 && pair_at(pairs, from + (k + 7)) == packed_number(
                        packed@,
                        12,
                        used + (k + 7),
                    ));
                    assert(four_keys >> 0u64 == four_keys) by (bit_vector);
                    assert(next_keys >> 0u64 == next_keys) by (bit_vector);
                    assert(low >> 0u64 == low) by (bit_vector);
                }
                let first_place = Self::find_packed_place(four_keys, 0, low, 0, marks);
                let second_place = Self::find_packed_place(four_keys, 16, low, 12, marks);
                let third_place = Self::find_packed_place(four_keys, 32, low, 24, marks);
                let fourth_place = Self::find_packed_place(four_keys, 48, low, 36, marks);
                let next_first_place = Self::find_packed_place(next_keys, 0, high, 16, marks);
                let next_second_place = Self::find_packed_place(next_keys, 16, high, 28, marks);
                let next_third_place = Self::find_packed_place(next_keys, 32, high, 40, marks);
                let next_fourth_place = Self::find_packed_place(next_keys, 48, high, 52, marks);
                proof {
                    assert(prices@[price_start + k + 0] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 1] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 2] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 3] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 4] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 5] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 6] < PRICE_LIMIT);
                    assert(prices@[price_start + k + 7] < PRICE_LIMIT);
                    assert(records.record_at(0) == records.first);
                    assert(records.record_at(1) == records.second);
                    assert(records.record_at(2) == records.third);
                    assert(records.record_at(3) == records.fourth);
                    assert(next_records.record_at(0) == next_records.first);
                    assert(next_records.record_at(1) == next_records.second);
                    assert(next_records.record_at(2) == next_records.third);
                    assert(next_records.record_at(3) == next_records.fourth);
                }
                let ghost entries_then = self.entries@;
                proof {
                    let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                    assert(made(k + 0).place == first_place);
                    assert(made(k + 1).place == second_place);
                    assert(made(k + 2).place == third_place);
                    assert(made(k + 3).place == fourth_place);
                    assert(made(k + 4).place == next_first_place);
                    assert(made(k + 5).place == next_second_place);
                    assert(made(k + 6).place == next_third_place);
                    assert(made(k + 7).place == next_fourth_place);
                }
                self.add_record(
                    first_place,
                    records.first,
                    Ghost(prices@[price_start + k + 0] as int),
                    Ghost(amounts@[from + k + 0] as int),
                );
                self.add_record(
                    second_place,
                    records.second,
                    Ghost(prices@[price_start + k + 1] as int),
                    Ghost(amounts@[from + k + 1] as int),
                );
                self.add_record(
                    third_place,
                    records.third,
                    Ghost(prices@[price_start + k + 2] as int),
                    Ghost(amounts@[from + k + 2] as int),
                );
                self.add_record(
                    fourth_place,
                    records.fourth,
                    Ghost(prices@[price_start + k + 3] as int),
                    Ghost(amounts@[from + k + 3] as int),
                );
                self.add_record(
                    next_first_place,
                    next_records.first,
                    Ghost(prices@[price_start + k + 4] as int),
                    Ghost(amounts@[from + k + 4] as int),
                );
                self.add_record(
                    next_second_place,
                    next_records.second,
                    Ghost(prices@[price_start + k + 5] as int),
                    Ghost(amounts@[from + k + 5] as int),
                );
                self.add_record(
                    next_third_place,
                    next_records.third,
                    Ghost(prices@[price_start + k + 6] as int),
                    Ghost(amounts@[from + k + 6] as int),
                );
                self.add_record(
                    next_fourth_place,
                    next_records.fourth,
                    Ghost(prices@[price_start + k + 7] as int),
                    Ghost(amounts@[from + k + 7] as int),
                );
                proof {
                    let made = |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k);
                    assert(self.entries@ =~= entries_then.push(made(k + 0)).push(made(k + 1)).push(made(k + 2)).push(made(k + 3)).push(made(k + 4)).push(made(k + 5)).push(made(k + 6)).push(made(k + 7)));
                    assert(self.entries@ =~= before + Seq::new(
                        (k + 8) as nat,
                        |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                    ));
                }
                k = k + 8;
                at = at + 12;
            }
        }
        while k < count
            invariant
                k <= count,
                self.is_valid(),
                before.len() + count <= MOST_ROWS,
                used + count <= u32::MAX,
                12 * (used + count) <= 8 * packed.len(),
                2 * (from + count) <= keys.len(),
                from + count + 4 <= amounts.len(),
                price_start + count <= prices.len(),
                marks.is_valid(),
                forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(one_row)[lane] == 0x8000,
                forall|k: int| from <= k < from + count ==> #[trigger] pair_at(keys@, k) < 2048,
                forall|k: int| from <= k < from + count ==> #[trigger] amounts@[k] < AMOUNT_LIMIT,
                forall|k: int|
                    0 <= k < count ==> pair_at(pairs, from + k) == #[trigger] packed_number(packed@, 12, used + k),
                forall|row: int| price_start <= row < price_start + count ==> (#[trigger] prices@[row]) < PRICE_LIMIT,
                self.entries@ == before + Seq::new(
                    k as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ),
            decreases count - k,
        {
            let number = used + k;
            let half = number / 2;
            let is_odd = number % 2 == 1;
            let place = 3 * half + number % 2;
            proof {
                assert(pair_at(keys@, from + k) < 2048 && pair_at(pairs, from + (k + 0)) == packed_number(
                    packed@,
                    12,
                    used + (k + 0),
                ));
                assert(prices@[price_start + k] < PRICE_LIMIT);
                twelve_bits_are_in_two_bytes(packed@, half as int, is_odd);
            }
            let two_bytes = packed[place] as usize + 256 * (packed[place + 1] as usize);
            let position = if is_odd {
                two_bytes / 16 % 4096
            } else {
                two_bytes % 4096
            };
            let key = keys[2 * (from + k)] as usize + 256 * (keys[2 * (from + k) + 1] as usize);
            let mark = marks.marks[position] as usize;
            let place = if mark == 0 {
                key
            } else {
                mark
            };
            self.add(place, prices[price_start + k] as u64, amounts[from + k] as u64);
            proof {
                assert(self.entries@ =~= before + Seq::new(
                    (k + 1) as nat,
                    |k: int| entry_of_row(keys@, pairs, marks.marks@, amounts@, prices@, price_start - from, from + k),
                ));
            }
            k = k + 1;
        }
    }

    /// Whether no row is in the bucket at `place`.
    pub fn is_bucket_empty(&self, place: usize) -> (is_empty: bool)
        requires
            self.is_valid(),
            place < BUCKET_COUNT,
        ensures
            is_empty ==> forall|i: int| 0 <= i < self.entries@.len() ==> (#[trigger] self.entries@[i]).place != place,
    {
        let is_empty = self.sums[2 * place + 1] == 0;
        proof {
            assert(has_sums_of(self.sums@, place as int, bucket_sums(self.entries@, place as int)));
            if is_empty {
                assert forall|i: int| 0 <= i < self.entries@.len() implies (#[trigger] self.entries@[i]).place
                    != place by {
                    if self.entries@[i].place == place {
                        bucket_counts_its_rows(self.entries@, place as int, i);
                        let bucket = bucket_sums(self.entries@, place as int);
                        assert(bucket.row_count * ONE_ROW >= ONE_ROW) by (nonlinear_arith)
                            requires
                                bucket.row_count >= 1,
                        ;
                    }
                }
            }
        }
        is_empty
    }

    /// Where the bucket of a row is, whose key and position are `shift` bits into those of four
    /// rows: at its key, or where the mark of the position says.
    #[inline(always)]
    fn find_place(keys: u64, positions: u64, shift: u64, marks: &MarkTable) -> (place: usize)
        requires
            shift == 0 || shift == 16 || shift == 32 || shift == 48,
            (keys >> shift) & 0xffff < 2048,
            (positions >> shift) & 0xffff < 4096,
            marks.is_valid(),
        ensures
            place == (if marks.marks@[((positions >> shift) & 0xffff) as int] == 0 {
                ((keys >> shift) & 0xffff) as int
            } else {
                marks.marks@[((positions >> shift) & 0xffff) as int] as int
            }),
            place < BUCKET_COUNT,
    {
        let key = (keys >> shift) & 0xffff;
        let position = (positions >> shift) & 4095;
        proof {
            assert((positions >> shift) & 4095 == (positions >> shift) & 0xffff) by (bit_vector)
                requires
                    (positions >> shift) & 0xffff < 4096,
            ;
        }
        let mark = marks.marks[position as usize] as u64;
        proof {
            assert(key | mark == if mark == 0 {
                key
            } else {
                mark
            }) by (bit_vector)
                requires
                    key < 2048,
                    mark == 0 || mark == 2047 || mark == 4095,
            ;
        }
        (key | mark) as usize
    }

    /// Where the bucket of a row is, whose key is `key_shift` bits into those of four rows and whose
    /// position is the 12 bits that are `position_shift` bits into `positions`: at its key, or where
    /// the mark of the position says.
    #[inline(always)]
    fn find_packed_place(keys: u64, key_shift: u64, positions: u64, position_shift: u64, marks: &MarkTable) -> (place:
        usize)
        requires
            key_shift == 0 || key_shift == 16 || key_shift == 32 || key_shift == 48,
            position_shift <= 52,
            (keys >> key_shift) & 0xffff < 2048,
            marks.is_valid(),
        ensures
            place == (if marks.marks@[((positions >> position_shift) & 0xfff) as int] == 0 {
                ((keys >> key_shift) & 0xffff) as int
            } else {
                marks.marks@[((positions >> position_shift) & 0xfff) as int] as int
            }),
            place < BUCKET_COUNT,
    {
        let key = (keys >> key_shift) & 0xffff;
        let position = (positions >> position_shift) & 0xfff;
        proof {
            assert((positions >> position_shift) & 0xfff < 4096) by (bit_vector);
        }
        let mark = marks.marks[position as usize] as u64;
        proof {
            assert(key | mark == if mark == 0 {
                key
            } else {
                mark
            }) by (bit_vector)
                requires
                    key < 2048,
                    mark == 0 || mark == 2047 || mark == 4095,
            ;
        }
        (key | mark) as usize
    }

    /// Adds what the buckets have to the sums of the groups, and empties the buckets. The rows that
    /// were added have `values`.
    pub fn fold_into(
        &mut self,
        groups: &mut Vec<GroupSums>,
        flags: &Vec<u8>,
        statuses: &Vec<u8>,
        discounts: &Vec<i64>,
        taxes: &Vec<i64>,
        one_for_discount: i128,
        one_for_tax: i128,
        values: Ghost<Seq<RowValues>>,
        terms: Ghost<Terms>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            codes_of(flags@, statuses@, discounts@, taxes@).is_valid(),
            codes_of(flags@, statuses@, discounts@, taxes@).are_entries_of(old(self).entries@, values@, terms@),
            terms@.one_for_discount == one_for_discount,
            terms@.one_for_tax == one_for_tax,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).entries@ == Seq::<Entry>::empty()
                &&& forall|flag: u8, status: u8| #[trigger]
                    group_totals(final(groups)@, flag, status) == group_totals(old(groups)@, flag, status).plus(
                        totals_of_values(values@, terms@, flag, status),
                    )
            },
    {
        let ghost codes = codes_of(flags@, statuses@, discounts@, taxes@);
        let ghost entries = self.entries@;
        let ghost groups_before = groups@;
        let mut place: usize = 0;
        while place < 2048
            invariant
                place <= 2048,
                self.sums@.len() == 2 * BUCKET_COUNT,
                self.entries@ == entries,
                entries.len() <= MOST_ROWS,
                forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).is_small(),
                codes == codes_of(flags@, statuses@, discounts@, taxes@),
                codes.is_valid(),
                codes.are_entries_of(entries, values@, terms@),
                terms@.one_for_discount == one_for_discount,
                terms@.one_for_tax == one_for_tax,
                forall|other: int|
                    place <= other < BUCKET_COUNT ==> has_sums_of(
                        self.sums@,
                        other,
                        #[trigger] bucket_sums(entries, other),
                    ),
                forall|i: int|
                    0 <= i < 2 * place && i != 2 * LATE_BUCKET && i != 2 * LATE_BUCKET + 1 ==> #[trigger] self.sums@[i]
                        == 0,
                forall|flag: u8, status: u8| #[trigger]
                    group_totals(groups@, flag, status) == group_totals(groups_before, flag, status).plus(
                        codes.folded(entries, terms@, flag, status, place as int),
                    ),
            decreases 2048 - place,
        {
            let next = if place % 16 >= discounts.len() {
                place - place % 16 + 16
            } else if place / 16 % 16 >= taxes.len() {
                (place / 256 + 1) * 256
            } else if place / 256 % 4 >= flags.len() {
                (place / 1024 + 1) * 1024
            } else if place / 1024 >= statuses.len() {
                2048
            } else {
                place
            };
            if next > place {
                proof {
                    assert forall|other: int| place <= other < next implies !codes.has_bucket(other) by {}
                    codes.skipped_buckets_are_empty(entries, values@, terms@, self.sums@, place as int, next as int);
                    assert forall|flag: u8, status: u8| #[trigger]
                        group_totals(groups@, flag, status) == group_totals(groups_before, flag, status).plus(
                            codes.folded(entries, terms@, flag, status, next as int),
                        ) by {
                        assert(codes.folded(entries, terms@, flag, status, next as int) == codes.folded(
                            entries,
                            terms@,
                            flag,
                            status,
                            place as int,
                        ));
                    }
                }
                place = next;
                continue;
            }
            let ghost bucket = bucket_sums(entries, place as int);
            let ghost groups_then = groups@;
            let ghost sums_then = self.sums@;
            proof {
                bucket_is_bounded(entries, place as int);
                assert(has_sums_of(self.sums@, place as int, bucket));
            }
            let price_sum = self.sums[2 * place];
            let packed = self.sums[2 * place + 1];
            let discount_place = place % 16;
            let tax_place = place / 16 % 16;
            let flag_place = place / 256 % 4;
            let status_place = place / 1024;
            let ghost mut added_totals = Totals::zero();
            if price_sum != 0 || packed != 0 {
                if discount_place < discounts.len() && tax_place < taxes.len() && flag_place < flags.len()
                    && status_place < statuses.len() {
                    let row_count = packed >> 31;
                    let amount = packed & 0x7fff_ffff;
                    proof {
                        assert(row_count == packed / 0x8000_0000 && amount == packed % 0x8000_0000) by (bit_vector)
                            requires
                                row_count == packed >> 31,
                                amount == packed & 0x7fff_ffff,
                        ;
                        assert(row_count == bucket.row_count && amount == bucket.amount);
                    }
                    let discount = discounts[discount_place] as i128;
                    let Some(kept_share) = one_for_discount.checked_sub(discount) else {
                        return Err(create_error("a discount is too large to subtract"));
                    };
                    let Some(discounted_price) = (price_sum as i128).checked_mul(kept_share) else {
                        return Err(create_error("the prices are too large to take the discount off"));
                    };
                    let Some(taxed_share) = one_for_tax.checked_add(taxes[tax_place] as i128) else {
                        return Err(create_error("a tax is too large to add"));
                    };
                    let Some(charge) = discounted_price.checked_mul(taxed_share) else {
                        return Err(create_error("the prices are too large to put the tax on"));
                    };
                    let Some(discount_sum) = (row_count as i128).checked_mul(discount) else {
                        return Err(create_error("the discounts are too large to add up"));
                    };
                    let added = GroupSums {
                        flag: flags[flag_place],
                        status: statuses[status_place],
                        row_count,
                        quantity: amount as i128,
                        price: price_sum as i128,
                        discounted_price,
                        charge,
                        discount: discount_sum,
                    };
                    added.add_to(groups)?;
                    proof {
                        added_totals = added.totals();
                        assert(codes.has_bucket(place as int));
                        assert(codes.discounts[discount_place as int] == discount);
                        assert(codes.taxes[tax_place as int] == taxes[tax_place as int]);
                        assert(added_totals == codes.bucket_totals(bucket, place as int, terms@));
                    }
                }
                self.sums.set(2 * place, 0);
                self.sums.set(2 * place + 1, 0);
            } else {
                proof {
                    assert(bucket.price == 0 && bucket.row_count == 0 && bucket.amount == 0);
                    let kept = terms@.one_for_discount - codes.discounts[place as int % 16];
                    let taxed = terms@.one_for_tax + codes.taxes[place as int / 16 % 16];
                    assert(0 * kept == 0 && 0 * kept * taxed == 0) by (nonlinear_arith);
                    assert(0 * codes.discounts[place as int % 16] == 0) by (nonlinear_arith);
                    assert(codes.bucket_totals(bucket, place as int, terms@) == Totals::zero());
                }
            }
            proof {
                assert forall|flag: u8, status: u8| #[trigger]
                    group_totals(groups@, flag, status) == group_totals(groups_before, flag, status).plus(
                        codes.folded(entries, terms@, flag, status, place + 1),
                    ) by {
                    assert(group_totals(groups_then, flag, status) == group_totals(
                        groups_before,
                        flag,
                        status,
                    ).plus(codes.folded(entries, terms@, flag, status, place as int)));
                    if codes.is_bucket_of(place as int, flag, status) {
                        assert(codes.flags[flag_place as int] == flags[flag_place as int]);
                        assert(codes.statuses[status_place as int] == statuses[status_place as int]);
                    }
                }
                assert forall|other: int| place + 1 <= other < BUCKET_COUNT implies has_sums_of(
                    self.sums@,
                    other,
                    #[trigger] bucket_sums(entries, other),
                ) by {
                    assert(has_sums_of(sums_then, other, bucket_sums(entries, other)));
                }
            }
            place += 1;
        }
        let ghost sums_after = self.sums@;
        self.sums.set(2 * LATE_BUCKET, 0);
        self.sums.set(2 * LATE_BUCKET + 1, 0);
        proof {
            let none = Seq::<Entry>::empty();
            assert forall|other: int| 0 <= other < BUCKET_COUNT implies has_sums_of(
                self.sums@,
                other,
                #[trigger] bucket_sums(none, other),
            ) by {
                if other >= 2048 {
                    assert forall|i: int| 0 <= i < entries.len() implies (#[trigger] entries[i]).place != other by {
                        assert(codes.is_entry_of(entries[i], values@[i], terms@));
                    }
                    bucket_without_rows_is_empty(entries, other);
                    assert(has_sums_of(sums_after, other, bucket_sums(entries, other)));
                    assert(self.sums@[2 * other] == sums_after[2 * other]);
                    assert(self.sums@[2 * other + 1] == sums_after[2 * other + 1]);
                } else {
                    assert(self.sums@[2 * other] == 0 && self.sums@[2 * other + 1] == 0);
                }
            }
            assert forall|flag: u8, status: u8| #[trigger]
                group_totals(groups@, flag, status) == group_totals(groups_before, flag, status).plus(
                    totals_of_values(values@, terms@, flag, status),
                ) by {
                codes.buckets_are_folded(entries, values@, terms@, flag, status);
            }
        }
        self.entries = Ghost(Seq::empty());
        Ok(())
    }
}

} // verus!
