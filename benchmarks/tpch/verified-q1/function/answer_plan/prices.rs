//! Reads the prices of a page that has the differences between them, into 32 bits each.

use super::bits::wide_number_is_small;
use super::gather::GatherPlan;
use super::gather::GatherPlans;
use super::gather::is_gather_lane;
use super::sums::are_small_differences;
use super::sums::short_after;
use super::sums::short_of;
use super::sums::short_of_sum;
use super::sums::signed_is_short;
use super::sums::small_shorts_are_the_page;
use super::sums::sum_has_one_more;
use super::sums::sum_of_shorts_is_short;
use super::sums::sums_are_equal;
use super::sums::sums_depend_on_first;
use super::sums::sum_of_joined;
use super::sums::small_shorts_are_the_numbers;
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::read_long_packed_number;
use sql_semantics::scan::decoding::varints::read_signed_varint;
use sql_semantics::scan::decoding::varints::read_varint;
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::delta_encoding::DeltaHeader;
use sql_semantics::scan::delta_encoding::add_differences;
use sql_semantics::scan::delta_encoding::delta_header;
use sql_semantics::scan::delta_encoding::differences_in_blocks;
use sql_semantics::scan::delta_encoding::differences_in_parts;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::delta_encoding::smaller_of;
use sql_semantics::scan::delta_encoding::signed_varint;
use sql_semantics::scan::delta_encoding::sum_of_first;
use sql_semantics::scan::page_encoding::after;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::scan::page_encoding::unpack;
use sql_semantics::facts::packed_bits::number_after;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::simd::neon::u32x4;
use sql_semantics::simd::prefetch::prefetch;
use sql_semantics::simd::neon::uint32x4_t;
use sql_semantics::simd::neon::uint8x16_t;
use sql_semantics::simd::neon::int32x4_t;
use sql_semantics::simd::neon::vaddq_u32;
use sql_semantics::simd::neon::vdupq_laneq_u32;
use sql_semantics::simd::neon::vdupq_n_u32;
use sql_semantics::simd::neon::vextq_u32;
use sql_semantics::simd::neon::vmaxq_u32;
use sql_semantics::simd::neon::vmaxvq_u32;
use sql_semantics::simd::neon::vst1q_u32;
use vstd::arithmetic::div_mod::lemma_small_mod;
use vstd::arithmetic::div_mod::lemma_div_denominator;
use vstd::arithmetic::power2::lemma_pow2_pos;
use vstd::arithmetic::power2::lemma2_to64;
use vstd::arithmetic::power2::lemma_pow2_adds;
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// How many bytes before they are read the bytes of a page are asked for.
pub const PREFETCH_AHEAD: usize = 1024;

/// The difference at `i` of a part whose numbers have `width` bits.
pub open spec fn part_difference(bytes: Seq<u8>, width: nat, smallest: int, i: int) -> int {
    smallest + packed_number(bytes, width, i)
}

/// Whether each of the first `count` prices has the lowest 32 bits of the number that the
/// differences before it lead to.
#[verifier::opaque]
pub open spec fn are_shorts_of(prices: Seq<u32>, first_number: int, differences: Seq<int>, count: int) -> bool {
    forall|i: int| 0 <= i < count ==> #[trigger] prices[i] == short_after(first_number, differences, i as nat)
}

/// The largest lane.
pub open spec fn largest_lane(register: uint32x4_t) -> u32 {
    let lanes = u32x4(register);
    let low = if lanes[0] > lanes[1] {
        lanes[0]
    } else {
        lanes[1]
    };
    let high = if lanes[2] > lanes[3] {
        lanes[2]
    } else {
        lanes[3]
    };
    if low > high {
        low
    } else {
        high
    }
}

/// Whether none of the first `count` prices is larger than the largest lane.
#[verifier::opaque]
pub open spec fn are_prices_covered(prices: Seq<u32>, count: int, largest: uint32x4_t) -> bool {
    forall|i: int| 0 <= i < count ==> (#[trigger] prices[i]) <= largest_lane(largest)
}

/// The sums of the first lanes of four differences are the lowest 32 bits of the sums of what
/// these are the lowest 32 bits of.
pub proof fn prefix_sums_are_shorts(
    differences: [u32; 4],
    exact: Seq<int>,
    moved: [u32; 4],
    pairs: [u32; 4],
    moved_pairs: [u32; 4],
    sums: [u32; 4],
)
    requires
        exact.len() == 4,
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] differences[lane] == short_of(exact[lane]),
        moved[0] == 0 && moved[1] == differences[0] && moved[2] == differences[1] && moved[3] == differences[2],
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] pairs[lane] == differences[lane].wrapping_add(moved[lane]),
        moved_pairs[0] == 0 && moved_pairs[1] == 0 && moved_pairs[2] == pairs[0] && moved_pairs[3] == pairs[1],
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] sums[lane] == pairs[lane].wrapping_add(moved_pairs[lane]),
    ensures
        sums[0] == short_of(exact[0]),
        sums[1] == short_of(exact[0] + exact[1]),
        sums[2] == short_of(exact[0] + exact[1] + exact[2]),
        sums[3] == short_of(exact[0] + exact[1] + exact[2] + exact[3]),
{
    assert(pairs[0] == differences[0].wrapping_add(moved[0]));
    assert(pairs[1] == differences[1].wrapping_add(moved[1]));
    assert(pairs[2] == differences[2].wrapping_add(moved[2]));
    assert(pairs[3] == differences[3].wrapping_add(moved[3]));
    assert(sums[0] == pairs[0].wrapping_add(moved_pairs[0]));
    assert(sums[1] == pairs[1].wrapping_add(moved_pairs[1]));
    assert(sums[2] == pairs[2].wrapping_add(moved_pairs[2]));
    assert(sums[3] == pairs[3].wrapping_add(moved_pairs[3]));
    assert(differences[0] == short_of(exact[0]));
    assert(differences[1] == short_of(exact[1]));
    assert(differences[2] == short_of(exact[2]));
    assert(differences[3] == short_of(exact[3]));
    sum_of_shorts_is_short(differences[0], 0);
    sum_of_shorts_is_short(pairs[0], 0);
    short_of_sum(exact[0], 0);
    assert(pairs[0] == short_of(exact[0])) by {
        short_of_sum(exact[0], 0);
    }
    assert(sums[0] == short_of(exact[0])) by {
        short_of_sum(exact[0], 0);
    }
    sum_of_shorts_is_short(differences[1], differences[0]);
    short_of_sum(exact[1], exact[0]);
    assert(pairs[1] == short_of(exact[0] + exact[1]));
    sum_of_shorts_is_short(pairs[1], 0);
    short_of_sum(exact[0] + exact[1], 0);
    assert(sums[1] == short_of(exact[0] + exact[1]));
    sum_of_shorts_is_short(differences[2], differences[1]);
    short_of_sum(exact[2], exact[1]);
    assert(pairs[2] == short_of(exact[2] + exact[1]));
    sum_of_shorts_is_short(pairs[2], pairs[0]);
    short_of_sum(exact[2] + exact[1], exact[0]);
    assert(sums[2] == short_of(exact[0] + exact[1] + exact[2]));
    sum_of_shorts_is_short(differences[3], differences[2]);
    short_of_sum(exact[3], exact[2]);
    assert(pairs[3] == short_of(exact[3] + exact[2]));
    sum_of_shorts_is_short(pairs[3], pairs[1]);
    short_of_sum(exact[3] + exact[2], exact[0] + exact[1]);
    assert(sums[3] == short_of(exact[0] + exact[1] + exact[2] + exact[3]));
}

/// A number and the sum of the differences after it lead to the number after these.
pub proof fn short_follows(first_number: int, all: Seq<int>, start: nat, count: nat, sum: int, value: u32)
    requires
        sum == sum_of_first(all, start + count) - sum_of_first(all, start),
        value == short_of(short_after(first_number, all, start) + short_of(sum)),
    ensures
        value == short_after(first_number, all, start + count),
{
    short_of_sum(first_number + sum_of_first(all, start), sum);
}

/// What the eight prices of a step are: the lowest 32 bits of the numbers that the differences
/// lead to, when the sums of the first four and of the last four are added to the number before.
pub proof fn step_prices_follow(
    first_number: int,
    all: Seq<int>,
    start: int,
    before: [u32; 4],
    first_sums: [u32; 4],
    second_sums: [u32; 4],
    first_total: [u32; 4],
    first_values: [u32; 4],
    second_with_first: [u32; 4],
    second_values: [u32; 4],
)
    requires
        0 <= start,
        start + 8 <= all.len(),
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] before[lane] == short_after(first_number, all, start as nat),
        first_sums[0] == short_of(all[start + 0]),
        first_sums[1] == short_of(all[start + 0] + all[start + 1]),
        first_sums[2] == short_of(all[start + 0] + all[start + 1] + all[start + 2]),
        first_sums[3] == short_of(all[start + 0] + all[start + 1] + all[start + 2] + all[start + 3]),
        second_sums[0] == short_of(all[start + 4]),
        second_sums[1] == short_of(all[start + 4] + all[start + 5]),
        second_sums[2] == short_of(all[start + 4] + all[start + 5] + all[start + 6]),
        second_sums[3] == short_of(all[start + 4] + all[start + 5] + all[start + 6] + all[start + 7]),
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] first_total[lane] == first_sums[3],
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] first_values[lane] == first_sums[lane].wrapping_add(before[lane]),
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] second_with_first[lane] == second_sums[lane].wrapping_add(first_total[lane]),
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] second_values[lane] == second_with_first[lane].wrapping_add(before[lane]),
    ensures
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] first_values[lane] == short_after(
                first_number,
                all,
                (start + 1 + lane) as nat,
            ),
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] second_values[lane] == short_after(
                first_number,
                all,
                (start + 5 + lane) as nat,
            ),
{
    let base = sum_of_first(all, start as nat);
    let last = short_after(first_number, all, start as nat);
    assert(sum_of_first(all, (start + 1) as nat) == base + all[start + 0]);
    assert(sum_of_first(all, (start + 2) as nat) == sum_of_first(all, (start + 1) as nat) + all[start + 1]);
    assert(sum_of_first(all, (start + 3) as nat) == sum_of_first(all, (start + 2) as nat) + all[start + 2]);
    assert(sum_of_first(all, (start + 4) as nat) == sum_of_first(all, (start + 3) as nat) + all[start + 3]);
    assert(sum_of_first(all, (start + 5) as nat) == sum_of_first(all, (start + 4) as nat) + all[start + 4]);
    assert(sum_of_first(all, (start + 6) as nat) == sum_of_first(all, (start + 5) as nat) + all[start + 5]);
    assert(sum_of_first(all, (start + 7) as nat) == sum_of_first(all, (start + 6) as nat) + all[start + 6]);
    assert(sum_of_first(all, (start + 8) as nat) == sum_of_first(all, (start + 7) as nat) + all[start + 7]);
    let first_exact = all[start + 0] + all[start + 1] + all[start + 2] + all[start + 3];
    assert forall|lane: int| 0 <= lane < 4 implies #[trigger] first_values[lane] == short_after(
        first_number,
        all,
        (start + 1 + lane) as nat,
    ) by {
        assert(before[lane] == last);
        let sum = sum_of_first(all, (start + 1 + lane) as nat) - base;
        assert(first_sums[lane] == short_of(sum));
        sum_of_shorts_is_short(first_sums[lane], before[lane]);
        short_follows(first_number, all, start as nat, (1 + lane) as nat, sum, first_values[lane]);
    }
    assert forall|lane: int| 0 <= lane < 4 implies #[trigger] second_values[lane] == short_after(
        first_number,
        all,
        (start + 5 + lane) as nat,
    ) by {
        assert(before[lane] == last);
        assert(first_total[lane] == first_sums[3]);
        let sum = sum_of_first(all, (start + 5 + lane) as nat) - base;
        let second_exact = sum - first_exact;
        assert(second_sums[lane] == short_of(second_exact));
        sum_of_shorts_is_short(second_sums[lane], first_total[lane]);
        short_of_sum(second_exact, first_exact);
        assert(second_with_first[lane] == short_of(sum));
        sum_of_shorts_is_short(second_with_first[lane], before[lane]);
        short_follows(first_number, all, start as nat, (5 + lane) as nat, sum, second_values[lane]);
    }
}

/// What is in the lanes when the smallest difference is added to the numbers of a part: the lowest
/// 32 bits of the differences.
pub proof fn lanes_have_differences(
    numbers: [u32; 4],
    smallest: [u32; 4],
    exact: Seq<int>,
    bytes: Seq<u8>,
    width: nat,
    exact_smallest: int,
    first: int,
)
    requires
        exact.len() == 4,
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] numbers[lane] == packed_number(bytes, width, first + lane),
        forall|lane: int| 0 <= lane < 4 ==> #[trigger] smallest[lane] == short_of(exact_smallest),
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] exact[lane] == part_difference(bytes, width, exact_smallest, first + lane),
    ensures
        forall|lane: int| 0 <= lane < 4 ==> short_of(#[trigger] exact[lane]) == numbers[lane].wrapping_add(smallest[lane]),
{
    assert forall|lane: int| 0 <= lane < 4 implies short_of(#[trigger] exact[lane]) == numbers[lane].wrapping_add(
        smallest[lane],
    ) by {
        let number = numbers[lane];
        assert(number == packed_number(bytes, width, first + lane));
        assert(smallest[lane] == short_of(exact_smallest));
        sum_of_shorts_is_short(number, smallest[lane]);
        short_of_sum(number as int, exact_smallest);
    }
}

/// What the prices are after the two halves of a step were written.
pub proof fn step_is_written(
    earlier: Seq<u32>,
    half_written: Seq<u32>,
    prices: Seq<u32>,
    written: int,
    first_values: [u32; 4],
    second_values: [u32; 4],
    larger: [u32; 4],
    was_largest: uint32x4_t,
    largest: uint32x4_t,
    first_number: int,
    all: Seq<int>,
)
    requires
        0 <= written,
        written + 8 <= earlier.len(),
        half_written.len() == earlier.len(),
        prices.len() == earlier.len(),
        forall|i: int| 0 <= i < 4 ==> #[trigger] half_written[written + i] == first_values[i],
        forall|i: int|
            0 <= i < earlier.len() && !(written <= i < written + 4) ==> #[trigger] half_written[i] == earlier[i],
        forall|i: int| 0 <= i < 4 ==> #[trigger] prices[written + 4 + i] == second_values[i],
        forall|i: int|
            0 <= i < earlier.len() && !(written + 4 <= i < written + 4 + 4) ==> #[trigger] prices[i] == half_written[i],
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] first_values[lane] == short_after(first_number, all, (written + lane) as nat),
        forall|lane: int|
            0 <= lane < 4 ==> #[trigger] second_values[lane] == short_after(
                first_number,
                all,
                (written + 4 + lane) as nat,
            ),
        forall|lane: int|
            0 <= lane < 4 ==> (#[trigger] larger[lane]) >= first_values[lane] && larger[lane] >= second_values[lane],
        forall|lane: int|
            0 <= lane < 4 ==> (#[trigger] u32x4(largest)[lane]) >= u32x4(was_largest)[lane] && u32x4(largest)[lane]
                >= larger[lane],
    ensures
        forall|i: int| 0 <= i < written ==> #[trigger] prices[i] == earlier[i],
        forall|k: int|
            0 <= k < 8 ==> #[trigger] prices[written + k] == short_after(first_number, all, (written + k) as nat),
        forall|k: int| 0 <= k < 8 ==> (#[trigger] prices[written + k]) <= largest_lane(largest),
{
    assert(u32x4(largest)[0] >= larger[0] && u32x4(largest)[1] >= larger[1] && u32x4(largest)[2] >= larger[2]
        && u32x4(largest)[3] >= larger[3]);
    assert forall|k: int| 0 <= k < 8 implies #[trigger] prices[written + k] == short_after(
        first_number,
        all,
        (written + k) as nat,
    ) && prices[written + k] <= largest_lane(largest) by {
        if k < 4 {
            assert(prices[written + k] == half_written[written + k]);
            assert(half_written[written + k] == first_values[k]);
            assert(larger[k] >= first_values[k]);
        } else {
            let lane = k - 4;
            assert(prices[written + 4 + lane] == second_values[lane]);
            assert(larger[lane] >= second_values[lane]);
        }
    }
    assert forall|i: int| 0 <= i < written implies #[trigger] prices[i] == earlier[i] by {
        assert(half_written[i] == earlier[i]);
    }
}

/// Prices that were written after those that are the lowest 32 bits of their numbers.
pub proof fn shorts_are_added(
    earlier: Seq<u32>,
    prices: Seq<u32>,
    first_number: int,
    all: Seq<int>,
    written: int,
    added: int,
)
    requires
        0 <= written,
        0 <= added,
        earlier.len() == prices.len(),
        written + added <= prices.len(),
        are_shorts_of(earlier, first_number, all, written),
        forall|i: int| 0 <= i < written ==> #[trigger] prices[i] == earlier[i],
        forall|k: int|
            0 <= k < added ==> #[trigger] prices[written + k] == short_after(first_number, all, (written + k) as nat),
    ensures
        are_shorts_of(prices, first_number, all, written + added),
{
    reveal(are_shorts_of);
    assert forall|i: int| 0 <= i < written + added implies #[trigger] prices[i] == short_after(
        first_number,
        all,
        i as nat,
    ) by {
        if i >= written {
            assert(prices[written + (i - written)] == short_after(first_number, all, (written + (i - written)) as nat));
        } else {
            assert(prices[i] == earlier[i]);
        }
    }
}

/// Prices that were written after those that a register covers, which has their largest too.
pub proof fn cover_is_extended(
    earlier: Seq<u32>,
    prices: Seq<u32>,
    written: int,
    added: int,
    was_largest: uint32x4_t,
    largest: uint32x4_t,
)
    requires
        0 <= written,
        0 <= added,
        earlier.len() == prices.len(),
        written + added <= prices.len(),
        are_prices_covered(earlier, written, was_largest),
        forall|i: int| 0 <= i < written ==> #[trigger] prices[i] == earlier[i],
        forall|lane: int| 0 <= lane < 4 ==> (#[trigger] u32x4(largest)[lane]) >= u32x4(was_largest)[lane],
        forall|k: int| 0 <= k < added ==> (#[trigger] prices[written + k]) <= largest_lane(largest),
    ensures
        are_prices_covered(prices, written + added, largest),
{
    reveal(are_prices_covered);
    assert(u32x4(largest)[0] >= u32x4(was_largest)[0]);
    assert(u32x4(largest)[1] >= u32x4(was_largest)[1]);
    assert(u32x4(largest)[2] >= u32x4(was_largest)[2]);
    assert(u32x4(largest)[3] >= u32x4(was_largest)[3]);
    assert(largest_lane(largest) >= largest_lane(was_largest));
    assert forall|i: int| 0 <= i < written + added implies (#[trigger] prices[i]) <= largest_lane(largest) by {
        if i >= written {
            assert(prices[written + (i - written)] <= largest_lane(largest));
        } else {
            assert(prices[i] == earlier[i]);
        }
    }
}

/// Sums of numbers that are added to the lowest 32 bits of other sums.
pub struct PriceSums {
    pub zero: uint32x4_t,
}

impl PriceSums {
    /// The sums of the first lanes of what `numbers` are added to: lane `i` has the sum of the
    /// differences in the lanes up to `i`.
    #[inline(always)]
    pub fn add_lanes(numbers: uint32x4_t, smallest: uint32x4_t, zero: uint32x4_t, exact: Ghost<Seq<int>>) -> (sums:
        uint32x4_t)
        requires
            exact@.len() == 4,
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(zero)[lane] == 0,
            forall|lane: int|
                0 <= lane < 4 ==> short_of(#[trigger] exact@[lane]) == u32x4(numbers)[lane].wrapping_add(
                    u32x4(smallest)[lane],
                ),
        ensures
            u32x4(sums)[0] == short_of(exact@[0]),
            u32x4(sums)[1] == short_of(exact@[0] + exact@[1]),
            u32x4(sums)[2] == short_of(exact@[0] + exact@[1] + exact@[2]),
            u32x4(sums)[3] == short_of(exact@[0] + exact@[1] + exact@[2] + exact@[3]),
    {
        let differences = vaddq_u32(numbers, smallest);
        let moved = vextq_u32::<3>(zero, differences);
        let pairs = vaddq_u32(differences, moved);
        let moved_pairs = vextq_u32::<2>(zero, pairs);
        let sums = vaddq_u32(pairs, moved_pairs);
        proof {
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(differences)[lane] == short_of(
                exact@[lane],
            ) by {
                assert(short_of(exact@[lane]) == u32x4(numbers)[lane].wrapping_add(u32x4(smallest)[lane]));
            }
            assert(u32x4(moved)[0] == u32x4(zero)[0 + 3int]);
            assert(u32x4(moved)[1] == u32x4(differences)[1 + 3 - 4]);
            assert(u32x4(moved)[2] == u32x4(differences)[2 + 3 - 4]);
            assert(u32x4(moved)[3] == u32x4(differences)[3 + 3 - 4]);
            assert(u32x4(moved_pairs)[0] == u32x4(zero)[0 + 2int]);
            assert(u32x4(moved_pairs)[1] == u32x4(zero)[1 + 2int]);
            assert(u32x4(moved_pairs)[2] == u32x4(pairs)[2 + 2 - 4]);
            assert(u32x4(moved_pairs)[3] == u32x4(pairs)[3 + 2 - 4]);
            prefix_sums_are_shorts(
                u32x4(differences),
                exact@,
                u32x4(moved),
                u32x4(pairs),
                u32x4(moved_pairs),
                u32x4(sums),
            );
        }
        sums
    }

    /// The price after number `i + first_lane` of a part, in every lane, where number `i` starts at
    /// the byte `at`. The registers say where the four numbers from that one on are, whose bytes
    /// start `start` bytes later. `before` has the price before it in every lane, which is the
    /// one after the first `position` differences.
    #[inline(always)]
    pub fn decode_one(
        bytes: &[u8],
        at: usize,
        plan: &GatherPlan,
        start: usize,
        places: uint8x16_t,
        shifts: int32x4_t,
        mask: uint32x4_t,
        smallest: uint32x4_t,
        before: uint32x4_t,
        i: Ghost<nat>,
        first_lane: Ghost<nat>,
        first_number: Ghost<int>,
        all: Ghost<Seq<int>>,
        position: Ghost<int>,
        exact_smallest: Ghost<int>,
    ) -> (after: uint32x4_t)
        requires
            plan.is_valid(),
            mask == plan.mask,
            start == first_lane@ * plan.width / 8,
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] is_gather_lane(places, shifts, plan.width as nat, first_lane@, lane),
            at + start + 16 <= bytes.len(),
            i@ * plan.width == 8 * at,
            0 <= position@ < all@.len(),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(before)[lane] == short_after(first_number@, all@, position@ as nat),
            all@[position@] == part_difference(
                bytes@,
                plan.width as nat,
                exact_smallest@,
                (i@ + first_lane@) as int,
            ),
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(after)[lane] == short_after(
                    first_number@,
                    all@,
                    (position@ + 1) as nat,
                ),
    {
        let ghost width = plan.width as nat;
        let ghost position = position@;
        let numbers = GatherPlan::gather(bytes, at, start, places, shifts, mask, Ghost(width), first_lane, i);
        let differences = vaddq_u32(numbers, smallest);
        let values = vaddq_u32(differences, before);
        let after = vdupq_laneq_u32::<0>(values);
        proof {
            let exact = Seq::new(
                4,
                |lane: int| part_difference(bytes@, width, exact_smallest@, i@ + first_lane@ + lane),
            );
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] exact[lane] == part_difference(
                bytes@,
                width,
                exact_smallest@,
                i@ + first_lane@ + lane,
            ) && u32x4(numbers)[lane] == packed_number(bytes@, width, i@ + first_lane@ + lane) by {}
            lanes_have_differences(
                u32x4(numbers),
                u32x4(smallest),
                exact,
                bytes@,
                width,
                exact_smallest@,
                i@ as int + first_lane@,
            );
            assert(exact[0] == all@[position]);
            assert(u32x4(differences)[0] == short_of(exact[0]));
            assert(u32x4(before)[0] == short_after(first_number@, all@, position as nat));
            sum_of_shorts_is_short(u32x4(differences)[0], u32x4(before)[0]);
            let earlier = first_number@ + sum_of_first(all@, position as nat);
            short_of_sum(all@[position], earlier);
            sum_has_one_more(all@, position as nat);
            assert(u32x4(values)[0] == short_after(first_number@, all@, (position + 1) as nat));
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(after)[lane] == short_after(
                first_number@,
                all@,
                (position + 1) as nat,
            ) by {
                assert(u32x4(after)[lane] == u32x4(values)[0]);
            }
        }
        after
    }

    /// The eight prices from number `i + first_lane` of a part on, where number `i` starts at the
    /// byte `at`: the first four, the last four, and the last one in every lane. The registers say
    /// where the first four numbers are, whose bytes start `first_start` bytes later, and the last
    /// four, whose bytes start `second_start` bytes later. `before` has the price before them in
    /// every lane, which is the one after the first `start` differences.
    #[inline(always)]
    pub fn decode_step(
        bytes: &[u8],
        at: usize,
        plan: &GatherPlan,
        first_start: usize,
        first_places: uint8x16_t,
        first_shifts: int32x4_t,
        second_start: usize,
        second_places: uint8x16_t,
        second_shifts: int32x4_t,
        mask: uint32x4_t,
        smallest: uint32x4_t,
        before: uint32x4_t,
        zero: uint32x4_t,
        i: Ghost<nat>,
        first_lane: Ghost<nat>,
        first_number: Ghost<int>,
        all: Ghost<Seq<int>>,
        start: Ghost<int>,
        exact_smallest: Ghost<int>,
    ) -> (step: (uint32x4_t, uint32x4_t, uint32x4_t))
        requires
            plan.is_valid(),
            mask == plan.mask,
            first_start == first_lane@ * plan.width / 8,
            second_start == (first_lane@ + 4) * plan.width / 8,
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] is_gather_lane(first_places, first_shifts, plan.width as nat, first_lane@, lane),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] is_gather_lane(
                    second_places,
                    second_shifts,
                    plan.width as nat,
                    first_lane@ + 4,
                    lane,
                ),
            at + first_start + 16 <= bytes.len(),
            at + second_start + 16 <= bytes.len(),
            i@ * plan.width == 8 * at,
            0 <= start@,
            start@ + 8 <= all@.len(),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(zero)[lane] == 0,
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(before)[lane] == short_after(first_number@, all@, start@ as nat),
            forall|k: int|
                0 <= k < 8 ==> all@[start@ + k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    i@ + first_lane@ + k,
                ),
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(step.0)[lane] == short_after(
                    first_number@,
                    all@,
                    (start@ + 1 + lane) as nat,
                ),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(step.1)[lane] == short_after(
                    first_number@,
                    all@,
                    (start@ + 5 + lane) as nat,
                ),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(step.2)[lane] == short_after(first_number@, all@, (start@ + 8) as nat),
    {
        let ghost width = plan.width as nat;
        let ghost start = start@;
        let ghost first_lane = first_lane@;
        let first_numbers = GatherPlan::gather(
            bytes,
            at,
            first_start,
            first_places,
            first_shifts,
            mask,
            Ghost(width),
            Ghost(first_lane),
            i,
        );
        let second_numbers = GatherPlan::gather(
            bytes,
            at,
            second_start,
            second_places,
            second_shifts,
            mask,
            Ghost(width),
            Ghost(first_lane + 4),
            i,
        );
        let ghost first_exact = Seq::new(4, |k: int| all@[start + k]);
        let ghost second_exact = Seq::new(4, |k: int| all@[start + 4 + k]);
        proof {
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] first_exact[lane] == part_difference(
                bytes@,
                width,
                exact_smallest@,
                i@ + first_lane + lane,
            ) && u32x4(first_numbers)[lane] == packed_number(bytes@, width, i@ + first_lane + lane) by {
                assert(all@[start + lane] == part_difference(bytes@, width, exact_smallest@, i@ + first_lane + lane));
            }
            lanes_have_differences(
                u32x4(first_numbers),
                u32x4(smallest),
                first_exact,
                bytes@,
                width,
                exact_smallest@,
                i@ as int + first_lane,
            );
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] second_exact[lane] == part_difference(
                bytes@,
                width,
                exact_smallest@,
                i@ + first_lane + 4 + lane,
            ) && u32x4(second_numbers)[lane] == packed_number(bytes@, width, i@ + first_lane + 4 + lane) by {
                assert(all@[start + (4 + lane)] == part_difference(
                    bytes@,
                    width,
                    exact_smallest@,
                    i@ + first_lane + (4 + lane),
                ));
                assert(u32x4(second_numbers)[lane] == packed_number(bytes@, width, i@ + (first_lane + 4) + lane));
            }
            lanes_have_differences(
                u32x4(second_numbers),
                u32x4(smallest),
                second_exact,
                bytes@,
                width,
                exact_smallest@,
                i@ as int + first_lane + 4,
            );
        }
        let first_sums = PriceSums::add_lanes(first_numbers, smallest, zero, Ghost(first_exact));
        let second_sums = PriceSums::add_lanes(second_numbers, smallest, zero, Ghost(second_exact));
        let first_total = vdupq_laneq_u32::<3>(first_sums);
        let second_with_first = vaddq_u32(second_sums, first_total);
        let first_values = vaddq_u32(first_sums, before);
        let second_values = vaddq_u32(second_with_first, before);
        let next_before = vdupq_laneq_u32::<3>(second_values);
        proof {
            step_prices_follow(
                first_number@,
                all@,
                start,
                u32x4(before),
                u32x4(first_sums),
                u32x4(second_sums),
                u32x4(first_total),
                u32x4(first_values),
                u32x4(second_with_first),
                u32x4(second_values),
            );
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(next_before)[lane] == short_after(
                first_number@,
                all@,
                (start + 8) as nat,
            ) by {
                assert(u32x4(next_before)[lane] == u32x4(second_values)[3]);
                assert(u32x4(second_values)[3] == short_after(first_number@, all@, (start + 5 + 3) as nat));
            }
        }
        (first_values, second_values, next_before)
    }

    /// Reads the eight prices from number `i` of a part on, whose bytes start at `at`, and writes
    /// them from `written` on. `before` has the price before them in every lane. Returns the same
    /// for the next eight, and `largest` with these prices taken in.
    #[inline(always)]
    pub fn read_step(
        bytes: &[u8],
        at: usize,
        plan: &GatherPlan,
        first_places: uint8x16_t,
        first_shifts: int32x4_t,
        second_places: uint8x16_t,
        second_shifts: int32x4_t,
        mask: uint32x4_t,
        prices: &mut [u32],
        written: usize,
        smallest: uint32x4_t,
        before: uint32x4_t,
        largest: uint32x4_t,
        zero: uint32x4_t,
        i: Ghost<nat>,
        first_number: Ghost<int>,
        all: Ghost<Seq<int>>,
        exact_smallest: Ghost<int>,
    ) -> (next: (uint32x4_t, uint32x4_t))
        requires
            plan.is_valid(),
            first_places == plan.first_places,
            first_shifts == plan.first_shifts,
            second_places == plan.second_places,
            second_shifts == plan.second_shifts,
            mask == plan.mask,
            at + plan.second_start + 16 <= bytes.len(),
            i@ * plan.width == 8 * at,
            1 <= written,
            written + 8 <= old(prices).len(),
            written - 1 + 8 <= all@.len(),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(zero)[lane] == 0,
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(before)[lane] == short_after(
                    first_number@,
                    all@,
                    (written - 1) as nat,
                ),
            forall|k: int|
                0 <= k < 8 ==> all@[written - 1 + k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    i@ + k,
                ),
        ensures
            final(prices).len() == old(prices).len(),
            forall|earlier: int| 0 <= earlier < written ==> #[trigger] final(prices)[earlier] == old(prices)[earlier],
            forall|k: int|
                0 <= k < 8 ==> #[trigger] final(prices)[written + k] == short_after(
                    first_number@,
                    all@,
                    (written + k) as nat,
                ),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(next.0)[lane] == short_after(
                    first_number@,
                    all@,
                    (written + 7) as nat,
                ),
            forall|lane: int| 0 <= lane < 4 ==> (#[trigger] u32x4(next.1)[lane]) >= u32x4(largest)[lane],
            forall|k: int| 0 <= k < 8 ==> (#[trigger] final(prices)[written + k]) <= largest_lane(next.1),
    {
        let ghost width = plan.width as nat;
        let ghost start = written - 1;
        proof {
            assert(0 == 0 * width / 8) by (nonlinear_arith);
        }
        let first_numbers = GatherPlan::gather(
            bytes,
            at,
            0,
            first_places,
            first_shifts,
            mask,
            Ghost(width),
            Ghost(0),
            i,
        );
        let second_numbers = GatherPlan::gather(
            bytes,
            at,
            plan.second_start,
            second_places,
            second_shifts,
            mask,
            Ghost(width),
            Ghost(4),
            i,
        );
        let ghost first_exact = Seq::new(4, |k: int| all@[start + k]);
        let ghost second_exact = Seq::new(4, |k: int| all@[start + 4 + k]);
        proof {
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] first_exact[lane] == part_difference(
                bytes@,
                width,
                exact_smallest@,
                i@ + 0 + lane,
            ) && u32x4(first_numbers)[lane] == packed_number(bytes@, width, i@ + 0 + lane) by {
                assert(all@[written - 1 + lane] == part_difference(bytes@, width, exact_smallest@, i@ + lane));
            }
            lanes_have_differences(
                u32x4(first_numbers),
                u32x4(smallest),
                first_exact,
                bytes@,
                width,
                exact_smallest@,
                i@ as int + 0,
            );
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] second_exact[lane] == part_difference(
                bytes@,
                width,
                exact_smallest@,
                i@ + 4 + lane,
            ) && u32x4(second_numbers)[lane] == packed_number(bytes@, width, i@ + 4 + lane) by {
                assert(all@[written - 1 + (4 + lane)] == part_difference(
                    bytes@,
                    width,
                    exact_smallest@,
                    i@ + (4 + lane),
                ));
            }
            lanes_have_differences(
                u32x4(second_numbers),
                u32x4(smallest),
                second_exact,
                bytes@,
                width,
                exact_smallest@,
                i@ as int + 4,
            );
        }
        let first_sums = PriceSums::add_lanes(first_numbers, smallest, zero, Ghost(first_exact));
        let second_sums = PriceSums::add_lanes(second_numbers, smallest, zero, Ghost(second_exact));
        let first_total = vdupq_laneq_u32::<3>(first_sums);
        let second_with_first = vaddq_u32(second_sums, first_total);
        let step_total = vdupq_laneq_u32::<3>(second_with_first);
        let first_values = vaddq_u32(first_sums, before);
        let second_values = vaddq_u32(second_with_first, before);
        let next_before = vaddq_u32(before, step_total);
        let larger = vmaxq_u32(first_values, second_values);
        let next_largest = vmaxq_u32(largest, larger);
        proof {
            step_prices_follow(
                first_number@,
                all@,
                start,
                u32x4(before),
                u32x4(first_sums),
                u32x4(second_sums),
                u32x4(first_total),
                u32x4(first_values),
                u32x4(second_with_first),
                u32x4(second_values),
            );
        }
        vst1q_u32(prices, written, first_values);
        let ghost half_written = prices@;
        vst1q_u32(prices, written + 4, second_values);
        proof {
            step_is_written(
                old(prices)@,
                half_written,
                prices@,
                written as int,
                u32x4(first_values),
                u32x4(second_values),
                u32x4(larger),
                largest,
                next_largest,
                first_number@,
                all@,
            );
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(next_before)[lane] == u32x4(
                second_values,
            )[3] by {
                assert(u32x4(step_total)[lane] == u32x4(second_with_first)[3]);
                assert(u32x4(before)[lane] == u32x4(before)[3]);
                sum_of_shorts_is_short(u32x4(before)[lane], u32x4(step_total)[lane]);
                sum_of_shorts_is_short(u32x4(second_with_first)[3], u32x4(before)[3]);
            }
        }
        (next_before, next_largest)
    }

    /// Reads as many of the `count` prices of a part as whole steps can, and returns how many
    /// these were, and `largest` with these prices taken in. The prices are written from
    /// `written` on.
    #[inline(always)]
    pub fn read_steps(
        bytes: &[u8],
        plan: &GatherPlan,
        prices: &mut [u32],
        written: usize,
        count: usize,
        smallest: uint32x4_t,
        largest: uint32x4_t,
        last: uint32x4_t,
        first_number: Ghost<int>,
        all: Ghost<Seq<int>>,
        exact_smallest: Ghost<int>,
    ) -> (done: (usize, uint32x4_t, uint32x4_t))
        requires
            plan.is_valid(),
            1 <= written,
            written + count <= old(prices).len(),
            count <= u32::MAX,
            written - 1 + count <= all@.len(),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(last)[lane] == short_after(
                    first_number@,
                    all@,
                    (written - 1) as nat,
                ),
            are_shorts_of(old(prices)@, first_number@, all@, written as int),
            are_prices_covered(old(prices)@, written as int, largest),
            forall|k: int|
                0 <= k < count ==> all@[written - 1 + k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    k,
                ),
        ensures
            done.0 <= count,
            final(prices).len() == old(prices).len(),
            are_shorts_of(final(prices)@, first_number@, all@, written + done.0),
            are_prices_covered(final(prices)@, written + done.0, done.1),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(done.2)[lane] == short_after(
                    first_number@,
                    all@,
                    (written + done.0 - 1) as nat,
                ),
    {
        if bytes.len() < plan.second_start + 16 {
            return (0, largest, last);
        }
        let last_at = bytes.len() - plan.second_start - 16;
        let zero = vdupq_n_u32(0);
        let width = plan.width as usize;
        let first_places = plan.first_places;
        let first_shifts = plan.first_shifts;
        let second_places = plan.second_places;
        let second_shifts = plan.second_shifts;
        let mask = plan.mask;
        let mut before = last;
        let mut largest = largest;
        let mut i: usize = 0;
        let mut at: usize = 0;
        while count - i >= 8 && at <= last_at
            invariant
                i <= count,
                at <= 4 * i,
                i * width == 8 * at,
                plan.is_valid(),
                first_places == plan.first_places,
                first_shifts == plan.first_shifts,
                second_places == plan.second_places,
                second_shifts == plan.second_shifts,
                mask == plan.mask,
                width == plan.width,
                last_at + plan.second_start + 16 == bytes.len(),
                1 <= written,
                written + count <= prices.len(),
                prices.len() == old(prices).len(),
                count <= u32::MAX,
                written - 1 + count <= all@.len(),
                forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(zero)[lane] == 0,
                forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest)[lane] == short_of(exact_smallest@),
                forall|lane: int|
                    0 <= lane < 4 ==> #[trigger] u32x4(before)[lane] == short_after(
                        first_number@,
                        all@,
                        (written + i - 1) as nat,
                    ),
                are_shorts_of(prices@, first_number@, all@, written + i),
                are_prices_covered(prices@, written + i, largest),
                forall|k: int|
                    0 <= k < count ==> all@[written - 1 + k] == #[trigger] part_difference(
                        bytes@,
                        plan.width as nat,
                        exact_smallest@,
                        k,
                    ),
            decreases count - i,
        {
            let ghost earlier = prices@;
            let ghost was_largest = largest;
            proof {
                assert forall|k: int| 0 <= k < 8 implies all@[written + i - 1 + k] == #[trigger] part_difference(
                    bytes@,
                    plan.width as nat,
                    exact_smallest@,
                    i as nat + k,
                ) by {
                    assert(all@[written - 1 + (i + k)] == part_difference(
                        bytes@,
                        plan.width as nat,
                        exact_smallest@,
                        i + k,
                    ));
                }
            }
            prefetch(bytes, at + PREFETCH_AHEAD);
            let next = PriceSums::read_step(
                bytes,
                at,
                plan,
                first_places,
                first_shifts,
                second_places,
                second_shifts,
                mask,
                prices,
                written + i,
                smallest,
                before,
                largest,
                zero,
                Ghost(i as nat),
                first_number,
                all,
                exact_smallest,
            );
            before = next.0;
            largest = next.1;
            proof {
                shorts_are_added(earlier, prices@, first_number@, all@, written + i, 8);
                cover_is_extended(earlier, prices@, written + i, 8, was_largest, largest);
                assert((i + 8) * width == 8 * (at + width)) by (nonlinear_arith)
                    requires
                        i * width == 8 * at,
                ;
            }
            i = i + 8;
            at = at + width;
        }
        (i, largest, before)
    }

    /// Reads the prices of a part from number `from` on, one at a time, and returns `largest`
    /// with these prices taken in, and the last price in every lane.
    pub fn read_rest(
        bytes: &[u8],
        width: u32,
        prices: &mut [u32],
        written: usize,
        from: usize,
        count: usize,
        smallest: i64,
        largest: uint32x4_t,
        last: uint32x4_t,
        first_number: Ghost<int>,
        all: Ghost<Seq<int>>,
    ) -> (next: (uint32x4_t, uint32x4_t))
        requires
            width <= 25,
            from <= count <= u32::MAX,
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(last)[lane] == short_after(
                    first_number@,
                    all@,
                    (written + from - 1) as nat,
                ),
            count * width <= 8 * bytes.len(),
            1 <= written,
            written + count <= old(prices).len(),
            written - 1 + count <= all@.len(),
            are_shorts_of(old(prices)@, first_number@, all@, written + from),
            are_prices_covered(old(prices)@, written + from, largest),
            forall|k: int|
                0 <= k < count ==> all@[written - 1 + k] == #[trigger] part_difference(
                    bytes@,
                    width as nat,
                    smallest as int,
                    k,
                ),
        ensures
            final(prices).len() == old(prices).len(),
            are_shorts_of(final(prices)@, first_number@, all@, written + count),
            are_prices_covered(final(prices)@, written + count, next.0),
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(next.1)[lane] == short_after(
                    first_number@,
                    all@,
                    (written + count - 1) as nat,
                ),
    {
        let mut largest = largest;
        let mut last = last;
        let mut i = from;
        while i < count
            invariant
                forall|lane: int|
                    0 <= lane < 4 ==> #[trigger] u32x4(last)[lane] == short_after(
                        first_number@,
                        all@,
                        (written + i - 1) as nat,
                    ),
                width <= 25,
                from <= i <= count <= u32::MAX,
                count * width <= 8 * bytes.len(),
                1 <= written,
                written + count <= prices.len(),
                prices.len() == old(prices).len(),
                written - 1 + count <= all@.len(),
                are_shorts_of(prices@, first_number@, all@, written + i),
                are_prices_covered(prices@, written + i, largest),
                forall|k: int|
                    0 <= k < count ==> all@[written - 1 + k] == #[trigger] part_difference(
                        bytes@,
                        width as nat,
                        smallest as int,
                        k,
                    ),
            decreases count - i,
        {
            proof {
                assert((i + 1) * width <= count * width) by (nonlinear_arith)
                    requires
                        i + 1 <= count,
                ;
                reveal(are_shorts_of);
            }
            let number = read_long_packed_number(bytes, width, i);
            let ghost earlier = prices@;
            let ghost was_largest = largest;
            let previous = prices[written + i - 1];
            let price = previous.wrapping_add(smallest as u32).wrapping_add(number as u32);
            prices[written + i] = price;
            let seen = vdupq_n_u32(price);
            largest = vmaxq_u32(largest, seen);
            last = seen;
            proof {
                let start = (written + i - 1) as nat;
                let difference = all@[start as int];
                assert(all@[written - 1 + i] == part_difference(bytes@, width as nat, smallest as int, i as int));
                wide_number_is_small(bytes@, width as nat, i as int);
                assert(difference == smallest + number);
                assert(previous == short_after(first_number@, all@, start));
                signed_is_short(smallest);
                sum_of_shorts_is_short(previous, smallest as u32);
                sum_of_shorts_is_short(previous.wrapping_add(smallest as u32), number as u32);
                short_of_sum(previous as int, smallest as int);
                short_of_sum(previous + smallest, number as int);
                short_of_sum(previous as int, difference);
                assert(price == short_of(previous + short_of(difference)));
                assert(sum_of_first(all@, start + 1) == sum_of_first(all@, start) + difference);
                short_follows(first_number@, all@, start, 1, difference, price);
                assert forall|k: int| 0 <= k < 1 implies #[trigger] prices@[written + i + k] == short_after(
                    first_number@,
                    all@,
                    (written + i + k) as nat,
                ) by {}
                shorts_are_added(earlier, prices@, first_number@, all@, written + i, 1);
                assert(u32x4(seen)[0] == price);
                assert(u32x4(largest)[0] >= u32x4(seen)[0]);
                assert forall|k: int| 0 <= k < 1 implies (#[trigger] prices@[written + i + k]) <= largest_lane(
                    largest,
                ) by {}
                cover_is_extended(earlier, prices@, written + i, 1, was_largest, largest);
                assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(last)[lane] == short_after(
                    first_number@,
                    all@,
                    (written + i) as nat,
                ) by {
                    assert(u32x4(seen)[lane] == price);
                }
            }
            i = i + 1;
        }
        (largest, last)
    }
}

/// Prices that are the lowest 32 bits of their numbers still are when more differences follow.
pub proof fn shorts_of_longer(prices: Seq<u32>, first_number: int, before: Seq<int>, later: Seq<int>, written: int)
    requires
        written <= before.len() + 1,
        are_shorts_of(prices, first_number, before, written),
    ensures
        are_shorts_of(prices, first_number, before + later, written),
{
    reveal(are_shorts_of);
    assert forall|i: int| 0 <= i < written implies #[trigger] prices[i] == short_after(
        first_number,
        before + later,
        i as nat,
    ) by {
        sums_depend_on_first(before, later, i as nat);
    }
}

/// The differences of a part of numbers of at most 25 bits are small when the smallest one is.
pub proof fn part_has_small_differences(before: Seq<int>, bytes: Seq<u8>, width: nat, smallest: int, count: nat)
    requires
        width <= 25,
        -0x4000_0000 <= smallest < 0x4000_0000,
        are_small_differences(before),
    ensures
        are_small_differences(before + unpack(bytes, width, count).map_values(|number: nat| smallest + number)),
{
    let packed = unpack(bytes, width, count).map_values(|number: nat| smallest + number);
    let all = before + packed;
    assert forall|i: int| 0 <= i < all.len() implies -0x4000_0000 <= #[trigger] all[i] < 0x4400_0000 by {
        if i < before.len() {
            assert(all[i] == before[i]);
        } else {
            let k = i - before.len();
            assert(all[i] == packed[k]);
            wide_number_is_small(bytes, width, k);
        }
    }
}

/// The prices of a whole page are its numbers when none is larger than a register says that
/// covers them, and that has only lanes below 2^24.
pub proof fn page_has_the_prices(
    prices: Seq<u32>,
    first_number: int,
    differences: Seq<int>,
    largest: uint32x4_t,
    most: u32,
)
    requires
        0 <= first_number < 0x100_0000,
        prices.len() > differences.len(),
        are_small_differences(differences),
        are_shorts_of(prices, first_number, differences, differences.len() as int + 1),
        are_prices_covered(prices, differences.len() as int + 1, largest),
        most >= u32x4(largest)[0] && most >= u32x4(largest)[1] && most >= u32x4(largest)[2] && most >= u32x4(
            largest,
        )[3],
        most < 0x100_0000,
    ensures
        forall|i: int|
            0 <= i <= differences.len() ==> (#[trigger] prices[i]) < 0x100_0000 && add_differences(
                first_number,
                differences,
            )[i] == prices[i],
{
    reveal(are_shorts_of);
    reveal(are_prices_covered);
    assert(largest_lane(largest) <= most);
    assert forall|i: int| 0 <= i <= differences.len() implies (#[trigger] prices[i]) < 0x100_0000 && prices[i]
        == short_after(first_number, differences, i as nat) by {}
    small_shorts_are_the_page(first_number, differences, prices);
}

/// What a page starts with, see `DeltaHeader`.
pub struct PriceHeader {
    pub part_len: usize,
    pub part_count: usize,
    pub count: u64,
    pub first_number: i64,
}

impl PriceHeader {
    /// Reads the header, and returns in how many bytes it is.
    pub fn read(bytes: &[u8]) -> (result: Result<(PriceHeader, usize), UnaryError>)
        ensures
            result matches Ok((header, len)) ==> {
                &&& len <= bytes.len()
                &&& 0 < header.part_len <= u32::MAX
                &&& header.part_len % 32 == 0
                &&& 0 < header.part_count <= u32::MAX
                &&& delta_header(bytes@) == Some(
                    DeltaHeader {
                        part_len: header.part_len as nat,
                        part_count: header.part_count as nat,
                        count: header.count as nat,
                        first_number: header.first_number as int,
                        len: len as nat,
                    },
                )
            },
    {
        let (block_len, len) = read_varint(bytes)?;
        let rest = skip_bytes(bytes, len);
        let (part_count, part_count_len) = read_varint(rest)?;
        let rest = skip_bytes(rest, part_count_len);
        let (count, count_len) = read_varint(rest)?;
        let rest = skip_bytes(rest, count_len);
        let (first_number, first_number_len) = read_signed_varint(rest)?;
        proof {
            let second_end = (len + part_count_len) as nat;
            assert(after(bytes@, 0) =~= bytes@);
            assert(after(after(bytes@, len as nat), part_count_len as nat) =~= after(bytes@, second_end));
            assert(after(after(bytes@, second_end), count_len as nat) =~= after(bytes@, second_end + count_len as nat));
        }
        if part_count == 0 || block_len == 0 || block_len > u32::MAX as u64 || part_count > u32::MAX as u64
            || block_len % part_count != 0 {
            return Err(create_error("a page has blocks of an unknown size"));
        }
        let part_len = (block_len / part_count) as usize;
        if part_len % 32 != 0 {
            return Err(create_error("a page has blocks of an unknown size"));
        }
        proof {
            assert(part_len > 0) by (nonlinear_arith)
                requires
                    part_len == block_len / part_count,
                    block_len % part_count == 0,
                    block_len > 0,
                    part_count > 0,
            ;
            assert(part_len <= block_len) by (nonlinear_arith)
                requires
                    part_len == block_len / part_count,
                    part_count > 0,
            ;
        }
        let header = PriceHeader { part_len, part_count: part_count as usize, count, first_number };
        Ok((header, len + part_count_len + count_len + first_number_len))
    }
}

/// Goes through the blocks of a page, and writes each price as 32 bits.
pub struct PriceReader<'a> {
    /// The bytes that were not read yet.
    pub bytes: &'a [u8],
    pub part_len: usize,
    pub part_count: usize,
    /// How many prices were written.
    pub written: usize,
    /// No price that was written is larger than the largest lane.
    pub largest: uint32x4_t,
    /// The last price that was written, in every lane.
    pub last: uint32x4_t,
    pub first_number: Ghost<int>,
    /// The differences that were read.
    pub differences: Ghost<Seq<int>>,
}

impl PriceReader<'_> {
    /// Whether the first of `prices` are the lowest 32 bits of the numbers that the differences
    /// lead to that were read.
    pub open spec fn is_valid(&self, prices: Seq<u32>) -> bool {
        &&& 0 < self.part_len <= u32::MAX
        &&& self.part_len % 32 == 0
        &&& 0 < self.part_count <= u32::MAX
        &&& self.written == self.differences@.len() + 1
        &&& self.written <= prices.len()
        &&& are_shorts_of(prices, self.first_number@, self.differences@, self.written as int)
        &&& are_prices_covered(prices, self.written as int, self.largest)
        &&& are_small_differences(self.differences@)
        &&& forall|lane: int|
            0 <= lane < 4 ==> #[trigger] u32x4(self.last)[lane] == short_after(
                self.first_number@,
                self.differences@,
                self.differences@.len(),
            )
    }

    pub open spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.part_len == other.part_len
        &&& self.part_count == other.part_count
        &&& self.first_number == other.first_number
    }

    /// Reads up to `most` prices of the next part, whose numbers have `width` bits, and skips the
    /// bytes that `slots` such numbers take. Returns how many prices these were and how many bytes
    /// were skipped.
    pub fn read_part(
        &mut self,
        prices: &mut [u32],
        plans: &GatherPlans,
        smallest: i64,
        smallest_lanes: uint32x4_t,
        width: u32,
        most: usize,
        slots: usize,
    ) -> (result: Result<(usize, usize), UnaryError>)
        requires
            old(self).is_valid(old(prices)@),
            plans.is_valid(),
            0 < most <= u32::MAX,
            slots <= u32::MAX,
            old(self).written + most <= old(prices).len(),
            -0x4000_0000 <= smallest < 0x4000_0000,
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(smallest_lanes)[lane] == short_of(smallest as int),
        ensures
            final(prices).len() == old(prices).len(),
            result matches Ok((count, len)) ==> {
                let start = old(self).differences@.len() as int;
                &&& final(self).is_valid(final(prices)@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).written == old(self).written + count
                &&& width <= 64
                &&& count == smaller_of(old(self).part_len as nat, most as nat)
                &&& len == slots * width / 8
                &&& count * width <= 8 * old(self).bytes@.len()
                &&& final(self).bytes@ == after(old(self).bytes@, len as nat)
                &&& final(self).differences@.skip(start) == unpack(
                    old(self).bytes@,
                    width as nat,
                    count as nat,
                ).map_values(|number: nat| smallest + number)
                &&& final(self).differences@ == old(self).differences@ + final(self).differences@.skip(start)
            },
    {
        if width > 25 {
            return Err(create_error("a price takes more bits than this function reads"));
        }
        let count = if self.part_len < most {
            self.part_len
        } else {
            most
        };
        proof {
            assert(count * width <= u32::MAX * 25) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 25,
            ;
            assert(slots * width <= u32::MAX * 25) by (nonlinear_arith)
                requires
                    slots <= u32::MAX,
                    width <= 25,
            ;
        }
        if (count * width as usize + 7) / 8 > self.bytes.len() {
            return Err(create_error("a page ends before a block does"));
        }
        let bytes = self.bytes;
        let written = self.written;
        let ghost first_number = self.first_number@;
        let ghost before = self.differences@;
        let ghost packed = unpack(bytes@, width as nat, count as nat).map_values(|number: nat| smallest + number);
        let ghost all = before + packed;
        proof {
            shorts_of_longer(prices@, first_number, before, packed, written as int);
            part_has_small_differences(before, bytes@, width as nat, smallest as int, count as nat);
            assert forall|k: int| 0 <= k < count implies all[written - 1 + k] == #[trigger] part_difference(
                bytes@,
                width as nat,
                smallest as int,
                k,
            ) by {
                assert(all[before.len() + k] == packed[k]);
            }
        }
        let plan = &plans.plans[width as usize];
        proof {
            sums_depend_on_first(before, packed, before.len());
        }
        let (done, largest, last) = PriceSums::read_steps(
            bytes,
            plan,
            prices,
            written,
            count,
            smallest_lanes,
            self.largest,
            self.last,
            Ghost(first_number),
            Ghost(all),
            Ghost(smallest as int),
        );
        let (largest, last) = PriceSums::read_rest(
            bytes,
            width,
            prices,
            written,
            done,
            count,
            smallest,
            largest,
            last,
            Ghost(first_number),
            Ghost(all),
        );
        let len = slots * width as usize / 8;
        let bytes_left = self.bytes.len();
        self.written = written + count;
        self.largest = largest;
        self.last = last;
        self.differences = Ghost(all);
        self.bytes = if len <= bytes_left {
            skip_bytes(bytes, len)
        } else {
            slice_subrange(bytes, 0, 0)
        };
        proof {
            assert(all.skip(before.len() as int) =~= packed);
            if len > bytes_left {
                assert(self.bytes@ =~= Seq::empty());
            }
        }
        Ok((count, len))
    }

    /// Reads up to `most` prices of the next block, and returns how many these were and in how
    /// many bytes the block is.
    pub fn read_block(&mut self, prices: &mut [u32], plans: &GatherPlans, most: usize) -> (result: Result<
        (usize, usize),
        UnaryError,
    >)
        requires
            old(self).is_valid(old(prices)@),
            plans.is_valid(),
            0 < most <= u32::MAX,
            old(self).written + most <= old(prices).len(),
        ensures
            final(prices).len() == old(prices).len(),
            result matches Ok((count, len)) ==> {
                let part_len = old(self).part_len as nat;
                let part_count = old(self).part_count as nat;
                &&& final(self).is_valid(final(prices)@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).written == old(self).written + count
                &&& 0 < count <= most
                &&& ({
                    let rest = differences_in_blocks(final(self).bytes@, part_len, part_count, (most - count) as nat);
                    let start = old(self).differences@.len() as int;
                    let here = final(self).differences@.skip(start);
                    &&& final(self).differences@ == old(self).differences@ + here
                    &&& rest matches Some((later, later_len)) ==> differences_in_blocks(
                        old(self).bytes@,
                        part_len,
                        part_count,
                        most as nat,
                    ) == Some((here + later, (len + later_len) as nat))
                })
            },
    {
        let first_written = self.written;
        let ghost first_differences = self.differences@;
        let (smallest, smallest_len) = read_signed_varint(self.bytes)?;
        if smallest < -0x4000_0000 || smallest >= 0x4000_0000 {
            return Err(create_error("prices are further apart than this function reads"));
        }
        let smallest_lanes = vdupq_n_u32(smallest as u32);
        let after_smallest = skip_bytes(self.bytes, smallest_len);
        if after_smallest.len() < self.part_count {
            return Err(create_error("a page ends before a block does"));
        }
        let widths = slice_subrange(after_smallest, 0, self.part_count);
        let parts = skip_bytes(after_smallest, self.part_count);
        let ghost old_bytes = self.bytes@;
        self.bytes = parts;
        proof {
            signed_is_short(smallest);
            assert(widths@ =~= after_smallest@.take(self.part_count as int));
            assert(self.part_len * self.part_count <= u32::MAX * u32::MAX) by (nonlinear_arith)
                requires
                    self.part_len <= u32::MAX,
                    self.part_count <= u32::MAX,
            ;
            assert(self.part_len * self.part_count > 0) by (nonlinear_arith)
                requires
                    self.part_len > 0,
                    self.part_count > 0,
            ;
        }
        let block_len = self.part_len * self.part_count;
        let count = if block_len < most {
            block_len
        } else {
            most
        };
        let mut left = count;
        let mut len: usize = 0;
        let mut part = 0;
        let ghost all = differences_in_parts(parts@, widths@, self.part_len as nat, smallest as int, count as nat);
        proof {
            assert(widths@.skip(0) =~= widths@);
            assert(first_differences.skip(first_differences.len() as int) =~= Seq::empty());
            if let Some((differences, _)) = all {
                assert(Seq::<int>::empty() + differences =~= differences);
            }
            assert(first_differences + Seq::<int>::empty() =~= first_differences);
        }
        while part < self.part_count && left > 0
            invariant
                self.is_valid(prices@),
                self.has_same_page(*old(self)),
                plans.is_valid(),
                prices.len() == old(prices).len(),
                -0x4000_0000 <= smallest < 0x4000_0000,
                forall|lane: int|
                    0 <= lane < 4 ==> #[trigger] u32x4(smallest_lanes)[lane] == short_of(smallest as int),
                widths.len() == self.part_count,
                part <= self.part_count,
                left <= count <= most <= u32::MAX,
                count <= self.part_len * self.part_count,
                self.written + left == first_written + count,
                first_written + most <= prices.len(),
                left == 0 || count - left == part * self.part_len,
                self.differences@ == first_differences + self.differences@.skip(first_differences.len() as int),
                self.bytes@ == after(parts@, len as nat),
                ({
                    let rest = differences_in_parts(
                        self.bytes@,
                        widths@.skip(part as int),
                        self.part_len as nat,
                        smallest as int,
                        left as nat,
                    );
                    let here = self.differences@.skip(first_differences.len() as int);
                    rest matches Some((later, later_len)) ==> all == Some((here + later, (len + later_len) as nat))
                }),
            decreases self.part_count - part,
        {
            let ghost before = self.differences@;
            let ghost left_before = left;
            let ghost len_before = len;
            let ghost bytes_before = self.bytes@;
            let width = widths[part] as u32;
            let (count_here, len_here) = self.read_part(prices, plans, smallest, smallest_lanes, width, left, self.part_len)?;
            left -= count_here;
            let Some(longer) = len.checked_add(len_here) else {
                return Err(create_error("a page is longer than it can be"));
            };
            len = longer;
            part += 1;
            proof {
                assert(widths@.skip(part - 1).drop_first() =~= widths@.skip(part as int));
                assert(after(after(parts@, len_before as nat), len_here as nat) =~= after(parts@, len as nat));
                let start = first_differences.len() as int;
                let new = self.differences@.skip(before.len() as int);
                assert(self.differences@.skip(start) =~= before.skip(start) + new);
                assert(self.differences@ =~= first_differences + self.differences@.skip(start));
                let rest = differences_in_parts(
                    self.bytes@,
                    widths@.skip(part as int),
                    self.part_len as nat,
                    smallest as int,
                    left as nat,
                );
                if let Some((later, _)) = rest {
                    assert(self.differences@.skip(start) + later =~= before.skip(start) + (new + later));
                }
                assert(part * self.part_len == (part - 1) * self.part_len + self.part_len) by (nonlinear_arith);
            }
        }
        proof {
            if left > 0 {
                assert(part == self.part_count);
                assert(self.part_count * self.part_len == self.part_len * self.part_count) by (nonlinear_arith);
                assert(false);
            }
            let here = self.differences@.skip(first_differences.len() as int);
            assert(here + Seq::<int>::empty() =~= here);
            assert(all == Some((here, len as nat)));
            assert(after(after_smallest@, self.part_count as nat) == parts@);
        }
        let Some(len) = len.checked_add(smallest_len + self.part_count) else {
            return Err(create_error("a page is longer than it can be"));
        };
        Ok((count, len))
    }

    /// Reads the prices of a page into the first places of `prices`, and returns the numbers that
    /// the page has. Fails if the page does not have `row_count` numbers, or one of them is not a
    /// price that takes less than 24 bits.
    pub fn read_page(bytes: &[u8], prices: &mut [u32], plans: &GatherPlans, row_count: usize) -> (result: Result<
        Ghost<Seq<u64>>,
        UnaryError,
    >)
        requires
            row_count <= old(prices).len(),
            plans.is_valid(),
        ensures
            final(prices).len() == old(prices).len(),
            result matches Ok(numbers) ==> {
                &&& numbers_from_differences(bytes@) matches Some((read, _)) && read == numbers@
                &&& numbers@.len() == row_count
                &&& forall|row: int|
                    0 <= row < row_count ==> (#[trigger] final(prices)[row]) < 0x100_0000 && final(prices)[row]
                        == numbers@[row]
            },
    {
        let (header, header_len) = PriceHeader::read(bytes)?;
        if header.count != row_count as u64 || header.count > u32::MAX as u64 {
            return Err(create_error("a page does not have as many numbers as its row group has rows"));
        }
        if header.count == 0 {
            return Ok(Ghost(Seq::empty()));
        }
        if header.first_number < 0 || header.first_number >= 0x100_0000 {
            return Err(create_error("a price is larger than this function adds up"));
        }
        let first_price = header.first_number as u32;
        prices[0] = first_price;
        let ghost first_number = header.first_number as int;
        let ghost blocks = after(bytes@, header_len as nat);
        let ghost all = differences_in_blocks(
            blocks,
            header.part_len as nat,
            header.part_count as nat,
            (header.count - 1) as nat,
        );
        let mut reader = PriceReader {
            bytes: skip_bytes(bytes, header_len),
            part_len: header.part_len,
            part_count: header.part_count,
            written: 1,
            largest: vdupq_n_u32(first_price),
            last: vdupq_n_u32(first_price),
            first_number: Ghost(first_number),
            differences: Ghost(Seq::empty()),
        };
        let mut left = header.count as usize - 1;
        let mut end = header_len;
        proof {
            reveal(are_shorts_of);
            reveal(are_prices_covered);
            lemma_small_mod(first_number as nat, 0x1_0000_0000);
            assert(sum_of_first(Seq::<int>::empty(), 0) == 0);
            assert(prices@[0] == short_after(first_number, Seq::<int>::empty(), 0));
            assert(u32x4(reader.largest)[0] == first_price);
            assert(largest_lane(reader.largest) >= first_price);
            assert(all matches Some((differences, _)) ==> Seq::<int>::empty() + differences =~= differences);
        }
        while left > 0
            invariant
                left <= u32::MAX,
                plans.is_valid(),
                prices.len() == old(prices).len(),
                reader.is_valid(prices@),
                reader.part_len == header.part_len,
                reader.part_count == header.part_count,
                reader.first_number@ == first_number,
                reader.written + left == header.count,
                header.count <= prices.len(),
                ({
                    let rest = differences_in_blocks(
                        reader.bytes@,
                        header.part_len as nat,
                        header.part_count as nat,
                        left as nat,
                    );
                    rest matches Some((differences, len)) ==> all == Some(
                        (reader.differences@ + differences, (end - header_len + len) as nat),
                    )
                }),
                header_len <= end,
            decreases left,
        {
            let ghost before = reader;
            let ghost left_before = left;
            let (count, len) = reader.read_block(prices, plans, left)?;
            left -= count;
            let Some(next_end) = end.checked_add(len) else {
                return Err(create_error("a page is longer than it can be"));
            };
            end = next_end;
            proof {
                let rest = differences_in_blocks(
                    reader.bytes@,
                    header.part_len as nat,
                    header.part_count as nat,
                    left as nat,
                );
                if let Some((differences, _)) = rest {
                    let here = reader.differences@.skip(before.differences@.len() as int);
                    assert(before.differences@ + (here + differences) =~= reader.differences@ + differences);
                }
            }
        }
        let most = vmaxvq_u32(reader.largest);
        if most >= 0x100_0000 {
            return Err(create_error("a price is larger than this function adds up"));
        }
        let ghost numbers = add_differences(first_number, reader.differences@);
        proof {
            assert(reader.differences@ + Seq::<int>::empty() =~= reader.differences@);
            page_has_the_prices(prices@, first_number, reader.differences@, reader.largest, most);
        }
        Ok(Ghost(numbers))
    }
}

/// How many prices the window of a `PricePage` has room for: the last price of a part and all
/// prices of the next one.
pub const WINDOW_LEN: usize = 1040;

/// Whether the differences that were read, then those of the rest of a block, then those of the
/// blocks after it are the differences of a page, if that rest and these blocks can be read.
/// `bytes` start at the rest of the block, which has `block_left` differences in parts with
/// these `widths`, and `later_count` differences come after the block.
#[verifier::opaque]
pub open spec fn leads_to_page(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    smallest: int,
    block_left: nat,
    later_count: nat,
    part_count: nat,
    part_len: nat,
    differences: Seq<int>,
    page: Option<(Seq<int>, nat)>,
) -> bool {
    differences_in_parts(bytes, widths, part_len, smallest, block_left) matches Some((later, later_len)) ==> (
    differences_in_blocks(after(bytes, later_len), part_len, part_count, later_count) matches Some((last, _)) ==> (
    page matches Some((all, _)) && all == differences + later + last))
}

/// Between two blocks, the next block leads to the page as the blocks from it on do.
pub proof fn block_leads_to_page(
    bytes: Seq<u8>,
    old_widths: Seq<u8>,
    old_smallest: int,
    smallest: int,
    smallest_len: nat,
    part_count: nat,
    part_len: nat,
    left: nat,
    differences: Seq<int>,
    page: Option<(Seq<int>, nat)>,
)
    requires
        left > 0,
        part_count > 0,
        part_len > 0,
        signed_varint(bytes) == Some((smallest, smallest_len)),
        part_count <= after(bytes, smallest_len).len(),
        leads_to_page(bytes, old_widths, old_smallest, 0, left, part_count, part_len, differences, page),
    ensures
        ({
            let widths = after(bytes, smallest_len).take(part_count as int);
            let parts = after(after(bytes, smallest_len), part_count);
            let count = smaller_of(part_len * part_count, left);
            leads_to_page(parts, widths, smallest, count, (left - count) as nat, part_count, part_len, differences, page)
        }),
{
    reveal(leads_to_page);
    let widths = after(bytes, smallest_len).take(part_count as int);
    let parts = after(after(bytes, smallest_len), part_count);
    let count = smaller_of(part_len * part_count, left);
    assert(part_len * part_count > 0) by (nonlinear_arith)
        requires
            part_len > 0,
            part_count > 0,
    ;
    assert(differences_in_parts(bytes, old_widths, part_len, old_smallest, 0) == Some((Seq::<int>::empty(), 0nat)));
    assert(after(bytes, 0) =~= bytes);
    let whole = differences_in_blocks(bytes, part_len, part_count, left);
    if let Some((later, later_len)) = differences_in_parts(parts, widths, part_len, smallest, count) {
        if let Some((last, _)) = differences_in_blocks(
            after(parts, later_len),
            part_len,
            part_count,
            (left - count) as nat,
        ) {
            assert(whole matches Some((both, _)) && both == later + last);
            assert(differences + Seq::<int>::empty() + (later + last) =~= differences + later + last);
        }
    }
}

/// With the differences of the next part of a block, the rest of the block leads to the page as
/// the block did.
pub proof fn part_leads_to_page(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    smallest: int,
    block_left: nat,
    later_count: nat,
    part_count: nat,
    part_len: nat,
    differences: Seq<int>,
    page: Option<(Seq<int>, nat)>,
)
    requires
        widths.len() > 0,
        block_left > 0,
        widths[0] <= 64,
        smaller_of(part_len, block_left) * widths[0] <= 8 * bytes.len(),
        leads_to_page(bytes, widths, smallest, block_left, later_count, part_count, part_len, differences, page),
    ensures
        ({
            let width = widths[0] as nat;
            let count = smaller_of(part_len, block_left);
            let here = unpack(bytes, width, count).map_values(|number: nat| smallest + number);
            leads_to_page(
                after(bytes, part_len * width / 8),
                widths.drop_first(),
                smallest,
                (block_left - count) as nat,
                later_count,
                part_count,
                part_len,
                differences + here,
                page,
            )
        }),
{
    reveal(leads_to_page);
    let width = widths[0] as nat;
    let len = part_len * width / 8;
    let count = smaller_of(part_len, block_left);
    let here = unpack(bytes, width, count).map_values(|number: nat| smallest + number);
    let rest = differences_in_parts(
        after(bytes, len),
        widths.drop_first(),
        part_len,
        smallest,
        (block_left - count) as nat,
    );
    if let Some((later, later_len)) = rest {
        assert(differences_in_parts(bytes, widths, part_len, smallest, block_left) == Some(
            (here + later, len + later_len),
        ));
        assert(after(after(bytes, len), later_len) =~= after(bytes, len + later_len));
        if let Some((last, _)) = differences_in_blocks(
            after(after(bytes, len), later_len),
            part_len,
            part_count,
            later_count,
        ) {
            assert(differences + (here + later) + last =~= differences + here + later + last);
        }
    }
}

/// With nothing left to read, the differences that were read are those of the page.
pub proof fn all_parts_are_the_page(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    smallest: int,
    part_count: nat,
    part_len: nat,
    differences: Seq<int>,
    page: Option<(Seq<int>, nat)>,
)
    requires
        leads_to_page(bytes, widths, smallest, 0, 0, part_count, part_len, differences, page),
    ensures
        page matches Some((all, _)) && all == differences,
{
    reveal(leads_to_page);
    assert(differences_in_parts(bytes, widths, part_len, smallest, 0) == Some((Seq::<int>::empty(), 0nat)));
    assert(differences_in_blocks(after(bytes, 0), part_len, part_count, 0) == Some((Seq::<int>::empty(), 0nat)));
    assert(differences + Seq::<int>::empty() + Seq::<int>::empty() =~= differences);
}

/// A number of a part is the same when the bytes of the numbers before it are skipped.
pub proof fn packed_number_after(bytes: Seq<u8>, width: nat, skipped: nat, first: nat, i: nat)
    requires
        skipped <= bytes.len(),
        8 * skipped == first * width,
    ensures
        packed_number(after(bytes, skipped), width, i as int) == packed_number(bytes, width, (first + i) as int),
{
    let number = number_of(bytes);
    let low = pow2(8 * skipped);
    let shift = i * width;
    let high = pow2(shift);
    assert(i * width >= 0) by (nonlinear_arith)
        requires
            i >= 0,
            width >= 0,
    ;
    number_after(bytes, skipped);
    lemma_pow2_pos(8 * skipped);
    lemma_pow2_pos(shift);
    lemma_pow2_adds(8 * skipped, shift);
    lemma_div_denominator(number as int, low as int, high as int);
    assert(number / low / high == number / (low * high));
    assert((first + i) * width == 8 * skipped + shift) by (nonlinear_arith)
        requires
            8 * skipped == first * width,
            shift == i * width,
    ;
    assert(packed_number(bytes, width, (first + i) as int) == number / pow2(8 * skipped + shift) % pow2(width));
    assert(after(bytes, skipped) == bytes.skip(skipped as int));
    assert(packed_number(after(bytes, skipped), width, i as int) == number / low / high % pow2(width));
}

/// Reads the prices of a page one part at a time, into a window that has the last price before
/// the part and then its prices.
pub struct PricePage<'a> {
    /// Reads the prices of a part. Its first number is the price before them, and its differences
    /// are those of the window.
    pub reader: PriceReader<'a>,
    /// How many numbers a part of a block has.
    pub part_len: usize,
    /// How many bits a number has in each part of the block.
    pub widths: &'a [u8],
    /// How many parts of the block were started.
    pub part: usize,
    /// How many prices of the part were not read yet.
    pub part_left: usize,
    /// How many bits a number of the part has.
    pub width: u32,
    /// How many prices the parts of the block have that were not started.
    pub block_left: usize,
    /// What the differences of the block are added to.
    pub smallest: i64,
    pub smallest_lanes: uint32x4_t,
    /// How many prices of the page were not read yet.
    pub left: usize,
    /// Which row the first price of the window is of.
    pub window_start: usize,
    /// The bytes of the page.
    pub page: Ghost<Seq<u8>>,
    pub header_len: Ghost<nat>,
    /// How many prices the page has.
    pub count: Ghost<nat>,
    pub first_number: Ghost<int>,
    /// The differences before those of the window.
    pub earlier: Ghost<Seq<int>>,
    /// How many prices the block has.
    pub block_count: Ghost<nat>,
    /// The bytes after the part.
    pub next: Ghost<Seq<u8>>,
    /// In how many bytes the numbers of the part are that were not read yet, if the part has all
    /// its numbers.
    pub rest_len: Ghost<nat>,
}

impl<'a> PricePage<'a> {
    /// The differences that were read.
    pub open spec fn differences(&self) -> Seq<int> {
        self.earlier@ + self.reader.differences@
    }

    /// The differences of the part that were not read yet.
    pub open spec fn pending(&self) -> Seq<int> {
        let smallest = self.smallest as int;
        unpack(self.reader.bytes@, self.width as nat, self.part_left as nat).map_values(|number: nat| smallest + number)
    }

    /// The number that the differences that were read lead to for `row`.
    pub open spec fn number_of_row(&self, row: int) -> int {
        self.first_number@ + sum_of_first(self.differences(), row as nat)
    }

    /// The differences of the whole page.
    pub open spec fn page_differences(&self) -> Option<(Seq<int>, nat)> {
        differences_in_blocks(
            after(self.page@, self.header_len@),
            self.part_len as nat,
            self.reader.part_count as nat,
            (self.count@ - 1) as nat,
        )
    }

    pub open spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.page@ == other.page@
        &&& self.header_len@ == other.header_len@
        &&& self.count@ == other.count@
        &&& self.first_number@ == other.first_number@
        &&& self.reader.part_count == other.reader.part_count
        &&& self.part_len == other.part_len
    }

    /// Whether the block and the part that are read are as their numbers say.
    pub open spec fn is_in_block(&self) -> bool {
        &&& self.block_left + self.part_left <= self.left
        &&& self.part_left <= self.part_len
        &&& self.block_count@ == self.part_len * self.reader.part_count || self.left == self.block_left + self.part_left
        &&& self.block_left > 0 ==> {
            &&& self.block_left + self.part * self.part_len == self.block_count@
            &&& self.block_count@ <= self.part_len * self.reader.part_count
        }
        &&& self.block_left > 0 || self.part_left > 0 ==> {
            &&& self.widths@.len() == self.reader.part_count
            &&& self.part <= self.reader.part_count
            &&& -0x4000_0000 <= self.smallest < 0x4000_0000
            &&& forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(self.smallest_lanes)[lane] == short_of(self.smallest as int)
        }
        &&& self.part_left > 0 ==> {
            &&& self.width <= 25
            &&& self.left == self.part_left || {
                &&& self.part_left % 8 == 0
                &&& 8 * self.rest_len@ == self.part_left * self.width
                &&& after(self.reader.bytes@, self.rest_len@) == self.next@
            }
        }
        &&& self.part_left == 0 && self.left > 0 ==> self.reader.bytes@ == self.next@
    }

    /// Whether `window` has the last prices that were read, and what was read is the start of
    /// the page.
    pub open spec fn is_valid(&self, window: Seq<u32>) -> bool {
        &&& delta_header(self.page@) == Some(
            DeltaHeader {
                part_len: self.part_len as nat,
                part_count: self.reader.part_count as nat,
                count: self.count@,
                first_number: self.first_number@,
                len: self.header_len@,
            },
        )
        &&& self.count@ <= u32::MAX
        &&& 0 < self.reader.part_count <= u32::MAX
        &&& 0 < self.part_len <= u32::MAX
        &&& self.part_len % 32 == 0
        &&& self.part_len < WINDOW_LEN
        &&& self.count@ > 0 ==> {
            &&& self.reader.is_valid(window)
            &&& self.reader.part_len == self.part_len
            &&& window.len() == WINDOW_LEN
            &&& self.reader.written <= self.part_len + 1
            &&& self.window_start + self.reader.written + self.left == self.count@
            &&& self.earlier@.len() == self.window_start
            &&& self.reader.first_number@ == self.first_number@ + sum_of_first(self.earlier@, self.earlier@.len())
            &&& 0 <= self.reader.first_number@ < 0x100_0000
            &&& forall|i: int| 0 <= i < self.reader.written ==> (#[trigger] window[i]) < 0x100_0000
            &&& self.is_in_block()
            &&& leads_to_page(
                self.next@,
                self.widths@.skip(self.part as int),
                self.smallest as int,
                self.block_left as nat,
                (self.left - self.part_left - self.block_left) as nat,
                self.reader.part_count as nat,
                self.part_len as nat,
                self.differences() + self.pending(),
                self.page_differences(),
            )
        }
    }

    /// Starts to read the page in `bytes`, which has to have `row_count` prices. The window has
    /// its first price then.
    pub fn open(bytes: &'a [u8], window: &mut [u32], row_count: usize) -> (result: Result<PricePage<'a>, UnaryError>)
        requires
            old(window).len() == WINDOW_LEN,
        ensures
            final(window).len() == WINDOW_LEN,
            result matches Ok(page) ==> {
                &&& page.is_valid(final(window)@)
                &&& page.page@ == bytes@
                &&& page.count@ == row_count
                &&& page.window_start == 0
                &&& page.reader.written == 1
                &&& page.differences() =~= Seq::<int>::empty()
            },
    {
        let (header, header_len) = PriceHeader::read(bytes)?;
        if header.count != row_count as u64 || header.count > u32::MAX as u64 {
            return Err(create_error("a page does not have as many numbers as its row group has rows"));
        }
        if header.count > 0 && (header.first_number < 0 || header.first_number >= 0x100_0000) {
            return Err(create_error("a price is larger than this function adds up"));
        }
        if header.part_len >= WINDOW_LEN {
            return Err(create_error("a page has parts of a size that this function does not read"));
        }
        let first_price = if header.count > 0 {
            header.first_number as u32
        } else {
            0
        };
        window[0] = first_price;
        let ghost first_number = first_price as int;
        let blocks = skip_bytes(bytes, header_len);
        let left = if header.count > 0 {
            header.count as usize - 1
        } else {
            0
        };
        let page = PricePage {
            reader: PriceReader {
                bytes: blocks,
                part_len: header.part_len,
                part_count: header.part_count,
                written: 1,
                largest: vdupq_n_u32(first_price),
                last: vdupq_n_u32(first_price),
                first_number: Ghost(first_number),
                differences: Ghost(Seq::empty()),
            },
            part_len: header.part_len,
            widths: slice_subrange(bytes, 0, 0),
            part: 0,
            part_left: 0,
            width: 0,
            block_left: 0,
            smallest: 0,
            smallest_lanes: vdupq_n_u32(0),
            left,
            window_start: 0,
            page: Ghost(bytes@),
            header_len: Ghost(header_len as nat),
            count: Ghost(header.count as nat),
            first_number: Ghost(header.first_number as int),
            earlier: Ghost(Seq::empty()),
            block_count: Ghost((header.part_len * header.part_count) as nat),
            next: Ghost(blocks@),
            rest_len: Ghost(0),
        };
        proof {
            if header.count > 0 {
                reveal(are_shorts_of);
                reveal(are_prices_covered);
                reveal(leads_to_page);
                lemma_small_mod(first_number as nat, 0x1_0000_0000);
                assert(sum_of_first(Seq::<int>::empty(), 0) == 0);
                assert(window@[0] == short_after(first_number, Seq::<int>::empty(), 0));
                assert(u32x4(page.reader.largest)[0] == first_price);
                assert(largest_lane(page.reader.largest) >= first_price);
                assert(page.differences() =~= Seq::<int>::empty());
                assert(page.pending() =~= Seq::<int>::empty());
                assert(page.differences() + page.pending() =~= Seq::<int>::empty());
                assert(differences_in_parts(blocks@, page.widths@.skip(0), header.part_len as nat, 0, 0) == Some(
                    (Seq::<int>::empty(), 0nat),
                ));
                assert(after(blocks@, 0) =~= blocks@);
                assert(page.page_differences() matches Some((all, _)) ==> Seq::<int>::empty() + Seq::<int>::empty() + all
                    =~= all);
            }
        }
        Ok(page)
    }

    /// The price at `i` of the window is the number of its row, and small.
    pub proof fn window_has_number(&self, window: Seq<u32>, i: int)
        requires
            self.is_valid(window),
            self.count@ > 0,
            0 <= i < self.reader.written,
        ensures
            window[i] < 0x100_0000,
            window[i] as int == self.number_of_row(self.window_start + i),
            0 <= self.window_start + i <= self.differences().len(),
    {
        reveal(are_shorts_of);
        let first = self.reader.first_number@;
        let differences = self.reader.differences@;
        assert forall|j: int| 0 <= j <= i implies #[trigger] short_after(first, differences, j as nat) < 0x100_0000 by {
            assert(window[j] < 0x100_0000);
        }
        small_shorts_are_the_numbers(first, differences, i as nat);
        sum_of_joined(self.earlier@, differences, i as nat);
        assert(window[i] == short_after(first, differences, i as nat));
    }

    /// Makes the last price of the window its first and only one.
    pub fn rebase(&mut self, window: &mut [u32])
        requires
            old(self).is_valid(old(window)@),
            old(self).count@ > 0,
        ensures
            final(window).len() == old(window).len(),
            final(self).is_valid(final(window)@),
            final(self).has_same_page(*old(self)),
            final(self).window_start == old(self).window_start + old(self).reader.written - 1,
            final(self).reader.written == 1,
            final(self).left == old(self).left,
            final(self).part_left == old(self).part_left,
            final(self).differences() == old(self).differences(),
    {
        let written = self.reader.written;
        let ghost first = self.reader.first_number@;
        let ghost differences = self.reader.differences@;
        let ghost earlier = self.earlier@;
        let ghost all_before = self.differences();
        let ghost window_before = window@;
        let ghost pending_before = self.pending();
        let carried = window[written - 1];
        window[0] = carried;
        proof {
            self.window_has_number(window_before, written - 1);
            reveal(are_shorts_of);
            reveal(are_prices_covered);
            assert forall|j: int| 0 <= j <= differences.len() implies #[trigger] short_after(first, differences, j as nat)
                < 0x100_0000 by {
                assert(window_before[j] < 0x100_0000);
            }
            small_shorts_are_the_numbers(first, differences, differences.len());
            sum_of_joined(earlier, differences, differences.len());
            assert(sum_of_first(Seq::<int>::empty(), 0) == 0);
            assert(earlier + differences + Seq::<int>::empty() =~= all_before);
            assert(window_before[written - 1] <= largest_lane(self.reader.largest));
        }
        self.reader.written = 1;
        self.reader.differences = Ghost(Seq::empty());
        self.reader.first_number = Ghost(first + sum_of_first(differences, differences.len()));
        self.earlier = Ghost(earlier + differences);
        self.window_start = self.window_start + written - 1;
        proof {
            assert(self.differences() =~= all_before);
            assert(self.pending() == pending_before);
            assert(self.reader.is_valid(window@));
            assert(self.is_in_block());
        }
    }

    /// Starts the next part if all prices of the one before it were read.
    pub fn open_next(&mut self, window: Ghost<Seq<u32>>) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(window@),
            old(self).count@ > 0,
            old(self).left > 0,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(window@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).reader == (PriceReader { bytes: final(self).reader.bytes, ..old(self).reader })
                &&& final(self).earlier == old(self).earlier
                &&& final(self).window_start == old(self).window_start
                &&& final(self).left == old(self).left
                &&& final(self).part_left > 0
            },
    {
        if self.part_left == 0 {
            if self.block_left == 0 {
                self.open_block(window)?;
            }
            self.open_part(window)?;
        }
        Ok(())
    }

    /// Starts the next block, whose parts come after its smallest difference and their widths.
    fn open_block(&mut self, window: Ghost<Seq<u32>>) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(window@),
            old(self).count@ > 0,
            old(self).left > 0,
            old(self).part_left == 0,
            old(self).block_left == 0,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(window@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).reader == (PriceReader { bytes: final(self).reader.bytes, ..old(self).reader })
                &&& final(self).earlier == old(self).earlier
                &&& final(self).window_start == old(self).window_start
                &&& final(self).left == old(self).left
                &&& final(self).part_left == 0
                &&& final(self).block_left > 0
            },
    {
        let ghost all = self.differences();
        let ghost page_differences = self.page_differences();
        let part_count = self.reader.part_count;
        let part_len = self.part_len;
        proof {
            assert(self.pending() =~= Seq::<int>::empty());
            assert(all + self.pending() =~= all);
            assert(part_len * part_count <= u32::MAX * u32::MAX) by (nonlinear_arith)
                requires
                    part_len <= u32::MAX,
                    part_count <= u32::MAX,
            ;
            assert(part_len * part_count > 0) by (nonlinear_arith)
                requires
                    part_len > 0,
                    part_count > 0,
            ;
        }
        let bytes = self.reader.bytes;
        let (smallest, smallest_len) = read_signed_varint(bytes)?;
        if smallest < -0x4000_0000 || smallest >= 0x4000_0000 {
            return Err(create_error("prices are further apart than this function reads"));
        }
        let after_smallest = skip_bytes(bytes, smallest_len);
        if after_smallest.len() < part_count {
            return Err(create_error("a page ends before a block does"));
        }
        let widths = slice_subrange(after_smallest, 0, part_count);
        let parts = skip_bytes(after_smallest, part_count);
        let block_len = part_len * part_count;
        let count = if block_len < self.left {
            block_len
        } else {
            self.left
        };
        proof {
            signed_is_short(smallest);
            assert(widths@ =~= after_smallest@.take(part_count as int));
            block_leads_to_page(
                bytes@,
                self.widths@.skip(self.part as int),
                self.smallest as int,
                smallest as int,
                smallest_len as nat,
                part_count as nat,
                part_len as nat,
                self.left as nat,
                all,
                page_differences,
            );
            assert(widths@.skip(0) =~= widths@);
        }
        self.widths = widths;
        self.reader.bytes = parts;
        self.part = 0;
        self.block_left = count;
        self.smallest = smallest;
        self.smallest_lanes = vdupq_n_u32(smallest as u32);
        self.block_count = Ghost(count as nat);
        self.next = Ghost(parts@);
        proof {
            assert(self.pending() =~= Seq::<int>::empty());
            assert(self.differences() + self.pending() =~= all);
            assert(self.block_left + self.part * self.part_len == self.block_count@);
            assert(self.block_count@ == self.part_len * self.reader.part_count || self.left == self.block_left);
            assert(self.widths@.len() == self.reader.part_count);
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(self.smallest_lanes)[lane] == short_of(
                self.smallest as int,
            ) by {}
            assert(self.reader.bytes@ == self.next@);
            assert(self.is_in_block());
        }
        Ok(())
    }

    /// Starts the next part of the block.
    fn open_part(&mut self, window: Ghost<Seq<u32>>) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(window@),
            old(self).count@ > 0,
            old(self).left > 0,
            old(self).part_left == 0,
            old(self).block_left > 0,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(window@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).reader == (PriceReader { bytes: final(self).reader.bytes, ..old(self).reader })
                &&& final(self).earlier == old(self).earlier
                &&& final(self).window_start == old(self).window_start
                &&& final(self).left == old(self).left
                &&& final(self).part_left > 0
            },
    {
        let ghost all = self.differences();
        let ghost page_differences = self.page_differences();
        let part_count = self.reader.part_count;
        let part_len = self.part_len;
        let part = self.part;
        let block_left = self.block_left;
        let bytes = self.reader.bytes;
        let widths = self.widths;
        let ghost smallest = self.smallest as int;
        proof {
            assert(self.pending() =~= Seq::<int>::empty());
            assert(all + self.pending() =~= all);
            assert(part < part_count) by (nonlinear_arith)
                requires
                    block_left > 0,
                    block_left + part * part_len == self.block_count@,
                    self.block_count@ <= part_len * part_count,
                    part_len > 0,
            ;
            assert((part + 1) * part_len == part * part_len + part_len) by (nonlinear_arith);
        }
        let width = widths[part] as u32;
        if width > 25 {
            return Err(create_error("a price takes more bits than this function reads"));
        }
        let count = if block_left < part_len {
            block_left
        } else {
            part_len
        };
        proof {
            assert(count * width <= u32::MAX * 25) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 25,
            ;
        }
        if (count * width as usize + 7) / 8 > bytes.len() {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost len = (part_len * width / 8) as nat;
        let ghost here = unpack(bytes@, width as nat, count as nat).map_values(|number: nat| smallest + number);
        proof {
            assert(widths@.skip(part as int)[0] == widths@[part as int]);
            assert(smaller_of(part_len as nat, block_left as nat) == count);
            part_leads_to_page(
                bytes@,
                widths@.skip(part as int),
                smallest,
                block_left as nat,
                (self.left - block_left) as nat,
                part_count as nat,
                part_len as nat,
                all,
                page_differences,
            );
            assert(widths@.skip(part as int).drop_first() =~= widths@.skip(part + 1));
            if count < part_len {
                if self.block_count@ == part_len * part_count {
                    assert(block_left >= part_len) by (nonlinear_arith)
                        requires
                            block_left + part * part_len == part_len * part_count,
                            part < part_count,
                            part_len > 0,
                    ;
                }
                assert(self.left == block_left);
            } else {
                let quotient = part_len / 32;
                assert(part_len * width == 8 * (4 * (quotient * width))) by (nonlinear_arith)
                    requires
                        part_len == 32 * quotient,
                ;
                assert(8 * len == count * width);
            }
        }
        self.next = Ghost(after(bytes@, len));
        self.part_left = count;
        self.width = width;
        self.block_left = block_left - count;
        self.part = part + 1;
        self.rest_len = Ghost(len);
        proof {
            assert(self.pending() =~= here);
            assert(self.differences() + self.pending() =~= all + here);
            assert(self.is_in_block());
        }
        Ok(())
    }

    /// Reads the prices of the part that were not read yet into the window after its first price.
    pub fn read_chunk(&mut self, window: &mut [u32], plans: &GatherPlans, all_before: Ghost<Seq<int>>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_valid(old(window)@),
            old(self).count@ > 0,
            old(self).part_left > 0,
            old(self).reader.written == 1,
            old(self).differences() == all_before@,
            plans.is_valid(),
        ensures
            final(window).len() == old(window).len(),
            result is Ok ==> {
                &&& final(self).is_valid(final(window)@)
                &&& final(self).has_same_page(*old(self))
                &&& final(self).window_start == old(self).window_start
                &&& final(self).reader.written == old(self).part_left + 1
                &&& final(self).left == old(self).left - old(self).part_left
                &&& final(self).differences().len() >= all_before@.len()
                &&& forall|row: int|
                    0 <= row <= all_before@.len() ==> #[trigger] final(self).number_of_row(row) == old(self).first_number@
                        + sum_of_first(all_before@, row as nat)
            },
    {
        let smallest = self.smallest;
        let smallest_lanes = self.smallest_lanes;
        let width = self.width;
        let part_left = self.part_left;
        let ghost bytes_before = self.reader.bytes@;
        let ghost pending_before = self.pending();
        let ghost left_before = self.left;
        let ghost rest_before = self.rest_len@;
        let ghost len = (part_left * width / 8) as nat;
        let (count, _) = self.reader.read_part(window, plans, smallest, smallest_lanes, width, part_left, part_left)?;
        self.part_left = 0;
        self.left = self.left - count;
        self.rest_len = Ghost(0);
        let most_price = vmaxvq_u32(self.reader.largest);
        if most_price >= 0x100_0000 {
            return Err(create_error("a price is larger than this function adds up"));
        }
        proof {
            reveal(are_prices_covered);
            let here = self.reader.differences@;
            assert(count == part_left);
            assert(here =~= self.reader.differences@.skip(0));
            assert(self.differences() =~= all_before@ + here);
            assert(self.reader.bytes@ == after(bytes_before, len));
            assert(self.pending() =~= Seq::<int>::empty());
            assert(pending_before =~= here);
            assert(self.differences() + self.pending() =~= all_before@ + pending_before);
            assert(largest_lane(self.reader.largest) <= most_price);
            if left_before != part_left {
                assert(rest_before == len) by (nonlinear_arith)
                    requires
                        8 * rest_before == part_left * width,
                        len == part_left * width / 8,
                ;
            }
            assert forall|row: int| 0 <= row <= all_before@.len() implies #[trigger] self.number_of_row(row)
                == self.first_number@ + sum_of_first(all_before@, row as nat) by {
                sums_depend_on_first(all_before@, here, row as nat);
            }
            assert(self.is_in_block());
        }
        Ok(())
    }

    /// With one price in the window, the last price that was read is the number that the reader
    /// starts from, which is below 2^24, whatever differences come after it.
    pub proof fn carry_is_first(&self, window: Seq<u32>, differences: Seq<int>)
        requires
            self.is_valid(window),
            self.count@ > 0,
            self.reader.written == 1,
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(self.reader.last)[lane] == short_after(
                    self.reader.first_number@,
                    differences,
                    0,
                ),
            short_after(self.reader.first_number@, differences, 0) < 0x100_0000,
            self.differences().len() == self.window_start,
    {
        assert(self.reader.differences@ =~= Seq::<int>::empty());
        assert(sum_of_first(differences, 0) == 0);
        assert(sum_of_first(self.reader.differences@, 0) == 0);
        lemma_small_mod(self.reader.first_number@ as nat, 0x1_0000_0000);
    }

    /// Takes the next `count` prices of the part as read, which the window never had: `decoded`
    /// has the differences that lead to them, each price is below 2^24 in its lowest 32 bits, and
    /// `carry` has the last one in every lane. That one is the only price of the window then.
    pub fn skip_decoded(&mut self, window: &mut [u32], count: usize, carry: uint32x4_t, decoded: Ghost<Seq<int>>)
        requires
            old(self).is_valid(old(window)@),
            old(self).count@ > 0,
            old(self).reader.written == 1,
            0 < count <= old(self).part_left,
            count % 8 == 0,
            count * old(self).width <= 8 * old(self).reader.bytes@.len(),
            decoded@.len() == count,
            forall|k: int|
                0 <= k < count ==> decoded@[k] == #[trigger] part_difference(
                    old(self).reader.bytes@,
                    old(self).width as nat,
                    old(self).smallest as int,
                    k,
                ),
            forall|j: int|
                0 <= j <= count ==> #[trigger] short_after(old(self).reader.first_number@, decoded@, j as nat) < 0x100_0000,
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(carry)[lane] == short_after(
                    old(self).reader.first_number@,
                    decoded@,
                    count as nat,
                ),
        ensures
            final(window).len() == old(window).len(),
            final(self).is_valid(final(window)@),
            final(self).has_same_page(*old(self)),
            final(self).reader.written == 1,
            final(self).window_start == old(self).window_start + count,
            final(self).left == old(self).left - count,
            final(self).part_left == old(self).part_left - count,
            final(self).differences() == old(self).differences() + decoded@,
            forall|row: int|
                0 <= row <= old(self).differences().len() ==> #[trigger] final(self).number_of_row(row) == old(
                    self,
                ).number_of_row(row),
            forall|j: int|
                0 <= j <= count ==> #[trigger] final(self).number_of_row(old(self).window_start + j) == short_after(
                    old(self).reader.first_number@,
                    decoded@,
                    j as nat,
                ),
    {
        let width = self.width as usize;
        let bytes = self.reader.bytes;
        let ghost first = self.reader.first_number@;
        let ghost earlier = self.earlier@;
        let ghost all_before = self.differences();
        let ghost pending_before = self.pending();
        let ghost rest_before = self.rest_len@;
        let ghost part_left_before = self.part_left;
        let ghost left_before = self.left;
        let ghost smallest = self.smallest as int;
        let ghost page_first = self.first_number@;
        let ghost window_start = self.window_start;
        proof {
            assert(count / 8 * width <= u32::MAX * 25) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 25,
            ;
        }
        let skipped = count / 8 * width;
        proof {
            assert(self.reader.differences@ =~= Seq::<int>::empty());
            assert(all_before =~= earlier);
            assert(8 * skipped == count * width) by (nonlinear_arith)
                requires
                    skipped == count / 8 * width,
                    count % 8 == 0,
            ;
            part_has_small_differences(Seq::<int>::empty(), bytes@, width as nat, smallest, count as nat);
            let unpacked = unpack(bytes@, width as nat, count as nat).map_values(|number: nat| smallest + number);
            assert forall|k: int| 0 <= k < count implies decoded@[k] == #[trigger] unpacked[k] by {
                assert(decoded@[k] == part_difference(bytes@, width as nat, smallest, k));
            }
            assert(decoded@ =~= Seq::<int>::empty() + unpacked);
            small_shorts_are_the_numbers(first, decoded@, count as nat);
            sum_of_joined(earlier, decoded@, count as nat);
            assert(sum_of_first(Seq::<int>::empty(), 0) == 0);
        }
        vst1q_u32(window, 0, carry);
        self.reader.bytes = skip_bytes(bytes, skipped);
        self.reader.last = carry;
        self.reader.largest = carry;
        self.reader.first_number = Ghost(first + sum_of_first(decoded@, count as nat));
        self.earlier = Ghost(earlier + decoded@);
        self.window_start = self.window_start + count;
        self.part_left = self.part_left - count;
        self.left = self.left - count;
        self.rest_len = Ghost((rest_before - skipped) as nat);
        proof {
            reveal(are_shorts_of);
            reveal(are_prices_covered);
            assert(window@[0] == u32x4(carry)[0]);
            assert(self.differences() =~= all_before + decoded@);
            assert forall|row: int| 0 <= row <= all_before.len() implies #[trigger] self.number_of_row(row) == page_first
                + sum_of_first(all_before, row as nat) by {
                sums_depend_on_first(all_before, decoded@, row as nat);
            }
            assert forall|j: int| 0 <= j <= count implies #[trigger] self.number_of_row(window_start + j) == short_after(
                first,
                decoded@,
                j as nat,
            ) by {
                assert forall|n: int| 0 <= n <= j implies #[trigger] short_after(first, decoded@, n as nat) < 0x100_0000 by {}
                small_shorts_are_the_numbers(first, decoded@, j as nat);
                sum_of_joined(earlier, decoded@, j as nat);
            }
            self.pending_follows_decoded(bytes@, pending_before, decoded@, part_left_before as nat, count as nat, skipped as nat);
            assert(self.differences() + self.pending() =~= all_before + pending_before);
            if left_before != part_left_before {
                assert(8 * (rest_before - skipped) == (part_left_before - count) * width) by (nonlinear_arith)
                    requires
                        8 * rest_before == part_left_before * width,
                        8 * skipped == count * width,
                ;
                assert(rest_before >= skipped) by (nonlinear_arith)
                    requires
                        8 * rest_before == part_left_before * width,
                        8 * skipped == count * width,
                        count <= part_left_before,
                        width >= 0,
                ;
                assert(after(self.reader.bytes@, self.rest_len@) =~= after(bytes@, rest_before));
            }
            assert(self.reader.is_valid(window@));
            assert(self.is_in_block());
        }
    }

    /// The differences of a part that were not read yet, after the first `count` of them were
    /// decoded from `skipped` bytes, are the ones that came after those.
    pub proof fn pending_follows_decoded(
        &self,
        bytes: Seq<u8>,
        pending_before: Seq<int>,
        decoded: Seq<int>,
        part_left: nat,
        count: nat,
        skipped: nat,
    )
        requires
            count <= part_left,
            skipped <= bytes.len(),
            8 * skipped == count * self.width,
            self.reader.bytes@ == after(bytes, skipped),
            self.part_left == part_left - count,
            decoded.len() == count,
            pending_before == unpack(bytes, self.width as nat, part_left).map_values(
                |number: nat| self.smallest as int + number,
            ),
            forall|k: int|
                0 <= k < count ==> decoded[k] == #[trigger] part_difference(bytes, self.width as nat, self.smallest as int, k),
        ensures
            decoded + self.pending() == pending_before,
    {
        let joined = decoded + self.pending();
        assert forall|n: int| 0 <= n < joined.len() implies #[trigger] joined[n] == pending_before[n] by {
            if n >= count {
                packed_number_after(bytes, self.width as nat, skipped, count, (n - count) as nat);
            } else {
                assert(decoded[n] == part_difference(bytes, self.width as nat, self.smallest as int, n));
            }
        }
        assert(joined =~= pending_before);
    }

    /// Whether the first `count` of `prices` are the numbers of their rows, which were all read.
    pub open spec fn has_read(&self, prices: Seq<u32>, count: int) -> bool {
        &&& 0 <= count <= prices.len()
        &&& count <= self.differences().len() + 1
        &&& forall|row: int|
            0 <= row < count ==> (#[trigger] prices[row]) < 0x100_0000 && prices[row] as int == self.number_of_row(row)
    }

    /// Prices that were read before more of the page was read are still read.
    pub proof fn read_prices_are_kept(&self, before: Self, prices: Seq<u32>, count: int)
        requires
            before.has_read(prices, count),
            self.differences().len() >= before.differences().len(),
            forall|row: int|
                0 <= row <= before.differences().len() ==> #[trigger] self.number_of_row(row) == before.number_of_row(row),
        ensures
            self.has_read(prices, count),
    {
        assert forall|row: int| 0 <= row < count implies (#[trigger] prices[row]) < 0x100_0000 && prices[row] as int
            == self.number_of_row(row) by {
            assert(self.number_of_row(row) == before.number_of_row(row));
        }
    }

    /// The next `more` prices of the window from `offset` on are read, as those of the rows after
    /// the ones that `prices` has.
    pub proof fn window_prices_are_read(&self, window: Seq<u32>, prices: Seq<u32>, offset: int, more: int)
        requires
            self.is_valid(window),
            self.count@ > 0,
            self.has_read(prices, prices.len() as int),
            self.window_start + offset == prices.len(),
            0 <= offset,
            0 <= more,
            offset + more <= self.reader.written,
        ensures
            self.has_read(prices + window.subrange(offset, offset + more), prices.len() + more),
    {
        let longer = prices + window.subrange(offset, offset + more);
        assert forall|row: int| 0 <= row < prices.len() + more implies (#[trigger] longer[row]) < 0x100_0000
            && longer[row] as int == self.number_of_row(row) by {
            if row >= prices.len() {
                let i = offset + (row - prices.len());
                self.window_has_number(window, i);
                assert(longer[row] == window[i]);
            } else {
                assert(longer[row] == prices[row]);
            }
        }
        if more > 0 {
            self.window_has_number(window, offset + more - 1);
        }
    }

    /// With all prices read, the page has the numbers that the differences lead to.
    pub proof fn page_has_numbers(&self, window: Seq<u32>)
        requires
            self.is_valid(window),
            self.count@ > 0,
            self.left == 0,
        ensures
            self.differences().len() + 1 == self.count@,
            numbers_from_differences(self.page@) matches Some((numbers, _)) && numbers == add_differences(
                self.first_number@,
                self.differences(),
            ),
    {
        assert(self.pending() =~= Seq::<int>::empty());
        assert(self.differences() + self.pending() =~= self.differences());
        all_parts_are_the_page(
            self.next@,
            self.widths@.skip(self.part as int),
            self.smallest as int,
            self.reader.part_count as nat,
            self.part_len as nat,
            self.differences(),
            self.page_differences(),
        );
    }
}

} // verus!
